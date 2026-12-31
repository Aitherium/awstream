"""Persistent producer state for a dual-stream (YouTube Live + Discord)."""
from __future__ import annotations

import json
import math
import os
import secrets
import threading
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional


def default_state_path() -> Path:
    env = (os.getenv("AWSTREAM_STATE_PATH") or "").strip()
    if env:
        return Path(env)
    state_dir = (os.getenv("AWDISCORD_STATE_DIR") or "").strip()
    if state_dir:
        return Path(state_dir) / "awstream" / "state.json"
    return Path.home() / ".aither" / "awstream" / "state.json"


def format_hms(seconds: float) -> str:
    s = int(max(0.0, float(seconds or 0.0)))
    h, rem = divmod(s, 3600)
    m, sec = divmod(rem, 60)
    return f"{h}:{m:02d}:{sec:02d}" if h else f"{m:02d}:{sec:02d}"


@dataclass
class ClipMark:
    at_s: float
    label: str
    by: str = ""
    wall: float = 0.0

    def to_dict(self) -> Dict[str, Any]:
        return {
            "at_s": round(self.at_s, 1),
            "timestamp": format_hms(self.at_s),
            "label": self.label,
            "by": self.by,
            "wall": self.wall,
        }


@dataclass
class StreamSession:
    id: str = ""
    title: str = "Working Live with Aither"
    topic: str = ""
    youtube_url: str = ""
    discord_guild_id: str = ""
    discord_channel_id: str = ""
    discord_voice_id: str = ""
    announce_message_id: str = ""
    live: bool = False
    privacy_shield: bool = False
    privacy_message: str = "Be Right Back — Privacy Shield Active"
    scene: str = "Aither Live - Main"
    prev_scene: str = "Aither Live - Main"
    started_at: float = 0.0
    ended_at: float = 0.0
    timer_label: str = ""
    timer_ends_at: float = 0.0
    tasks: List[str] = field(default_factory=list)
    clips: List[Dict[str, Any]] = field(default_factory=list)
    chat_feed: List[Dict[str, Any]] = field(default_factory=list)
    now_playing: Dict[str, Any] = field(default_factory=dict)
    host_name: str = "David"
    updated_at: float = 0.0

    def uptime_s(self, now: Optional[float] = None) -> float:
        if not self.started_at:
            return 0.0
        ref = (self.ended_at if (not self.live and self.ended_at) else (time.time() if now is None else now))
        return max(0.0, ref - self.started_at)

    def timer_remaining_s(self, now: Optional[float] = None) -> float:
        if self.timer_ends_at <= 0:
            return 0.0
        cur = time.time() if now is None else now
        return max(0.0, self.timer_ends_at - cur)

    def to_dict(self, now: Optional[float] = None) -> Dict[str, Any]:
        d = asdict(self)
        d["uptime_s"] = round(self.uptime_s(now=now), 1)
        d["uptime_text"] = format_hms(d["uptime_s"])
        rem = self.timer_remaining_s(now=now)
        d["timer_remaining_s"] = round(rem, 1)
        d["timer_remaining_text"] = format_hms(rem) if rem > 0 else ""
        return d

    def recap_markdown(self) -> str:
        lines = [
            f"**Stream Recap: {self.title}**",
            f"- Duration: **{format_hms(self.uptime_s())}**",
        ]
        if self.youtube_url:
            lines.append(f"- YouTube VOD / Live: {self.youtube_url}")
        if self.tasks:
            lines.append("- Worked on: " + " → ".join(f"`{t}`" for t in self.tasks[-8:]))
        if self.clips:
            lines.append("**Highlights / Clips:**")
            for c in self.clips[-10:]:
                ts = c.get("timestamp") or format_hms(float(c.get("at_s") or 0))
                who = f" *(by {c['by']})*" if c.get("by") else ""
                lines.append(f"- `{ts}` — {c.get('label') or 'Highlight'}{who}")
        return "\n".join(lines)


class StreamStore:
    """Thread-safe JSON-backed producer state store."""

    def __init__(self, path: Optional[Path] = None) -> None:
        self.path = Path(path) if path is not None else default_state_path()
        self._lock = threading.RLock()
        self._session = self._load()

    def _load(self) -> StreamSession:
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                fields = {k: v for k, v in raw.items() if k in StreamSession.__dataclass_fields__}
                return StreamSession(**fields)
        except (OSError, ValueError, TypeError):
            pass
        return StreamSession()

    def _save(self) -> None:
        self._session.updated_at = time.time()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_name(f".{self.path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
        try:
            tmp.write_text(json.dumps(asdict(self._session), indent=2), encoding="utf-8")
            os.replace(tmp, self.path)
        except BaseException:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass
            raise

    def get(self) -> StreamSession:
        with self._lock:
            return self._session

    def reload(self) -> StreamSession:
        with self._lock:
            self._session = self._load()
            return self._session

    def start(
        self,
        title: str,
        *,
        topic: str = "",
        youtube_url: str = "",
        guild_id: str = "",
        channel_id: str = "",
        voice_id: str = "",
        host_name: str = "David",
        scene: str = "Aither Live - Main",
    ) -> StreamSession:
        with self._lock:
            now = time.time()
            s = StreamSession(
                id="str_" + secrets.token_hex(4),
                title=(title or "Working Live with Aither").strip()[:120],
                topic=(topic or "").strip()[:140],
                youtube_url=(youtube_url or "").strip(),
                discord_guild_id=str(guild_id or ""),
                discord_channel_id=str(channel_id or ""),
                discord_voice_id=str(voice_id or ""),
                live=True,
                privacy_shield=False,
                scene=scene,
                prev_scene=scene,
                started_at=now,
                host_name=(host_name or "David").strip(),
                tasks=[topic.strip()[:140]] if (topic or "").strip() else [],
                now_playing=dict(self._session.now_playing or {}),
            )
            self._session = s
            self._save()
            return s

    def stop(self) -> StreamSession:
        with self._lock:
            s = self._session
            s.live = False
            s.privacy_shield = False
            s.ended_at = time.time()
            s.timer_ends_at = 0.0
            self._save()
            return s

    def set_focus(self, topic: str) -> StreamSession:
        with self._lock:
            s = self._session
            clean = (topic or "").strip()[:140]
            s.topic = clean
            if clean and (not s.tasks or s.tasks[-1] != clean):
                s.tasks.append(clean)
                s.tasks = s.tasks[-20:]
            self._save()
            return s

    def start_sprint(self, minutes: float, label: str = "Focus Sprint") -> StreamSession:
        with self._lock:
            s = self._session
            raw = float(minutes or 25.0)
            if not math.isfinite(raw):
                raw = 25.0
            mins = max(1.0, min(180.0, raw))
            s.timer_label = (label or "Focus Sprint").strip()[:48]
            s.timer_ends_at = time.time() + mins * 60.0
            self._save()
            return s

    def stop_sprint(self) -> StreamSession:
        with self._lock:
            s = self._session
            s.timer_ends_at = 0.0
            s.timer_label = ""
            self._save()
            return s

    def add_clip(self, label: str = "Highlight", by: str = "") -> Dict[str, Any]:
        with self._lock:
            s = self._session
            mark = ClipMark(
                at_s=s.uptime_s(),
                label=(label or "Highlight").strip()[:120],
                by=(by or "").strip()[:48],
                wall=time.time(),
            ).to_dict()
            s.clips.append(mark)
            s.clips = s.clips[-50:]
            self._save()
            return mark

    def set_privacy(self, enabled: bool, message: str = "") -> StreamSession:
        with self._lock:
            s = self._session
            s.privacy_shield = bool(enabled)
            if message:
                s.privacy_message = message.strip()[:120]
            self._save()
            return s

    def set_scene(self, scene: str) -> StreamSession:
        with self._lock:
            s = self._session
            name = (scene or "").strip()
            if name:
                if not s.privacy_shield and s.scene != name:
                    s.prev_scene = s.scene
                s.scene = name
                self._save()
            return s

    def set_announce_message(self, message_id: str) -> None:
        with self._lock:
            self._session.announce_message_id = str(message_id or "")
            self._save()

    def push_chat(self, author: str, text: str, platform: str = "discord") -> Dict[str, Any]:
        with self._lock:
            s = self._session
            item = {
                "author": (author or "viewer").strip()[:40],
                "text": (text or "").strip()[:180],
                "platform": (platform or "discord").strip().lower(),
                "ts": time.time(),
            }
            s.chat_feed.append(item)
            s.chat_feed = s.chat_feed[-12:]
            self._save()
            return item

    def set_now_playing(self, info: Dict[str, Any]) -> None:
        with self._lock:
            self._session.now_playing = dict(info or {})
            self._save()
