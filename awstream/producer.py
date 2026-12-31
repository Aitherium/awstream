"""Unified dual-stream producer (YouTube Live via OBS + Discord + Stream HUD)."""
from __future__ import annotations

import json
import os
import urllib.request
from typing import Any

from awstream.obs import OBSClient, OBSError, discover_obs_config
from awstream.state import StreamSession, StreamStore
from awstream.youtube import YOUTUBE_RTMPS_PRIMARY, normalize_youtube_url


class StreamProducer:
    """Orchestrates state, OBS WebSocket v5, and the optional remote HUD server."""

    def __init__(
        self,
        store: StreamStore | None = None,
        *,
        obs_factory=None,
        hud_url: str = "",
        brb_scene: str = "Aither Live - BRB",
        main_scene: str = "Aither Live - Main",
    ) -> None:
        self.store = store or StreamStore()
        self._obs_factory = obs_factory or OBSClient
        self.hud_url = (hud_url or os.getenv("AWSTREAM_HUD_URL") or "").strip().rstrip("/")
        self.brb_scene = (os.getenv("AWSTREAM_BRB_SCENE") or brb_scene).strip()
        self.main_scene = (os.getenv("AWSTREAM_MAIN_SCENE") or main_scene).strip()

    def _obs_try(self, fn) -> tuple[bool, Any]:
        try:
            with self._obs_factory() as obs:
                return True, fn(obs)
        except Exception as exc:  # noqa: BLE001 - OBS may be closed; HUD/Discord still work
            return False, str(exc)[:180]

    def _sync_hud(self, action: str, payload: dict[str, Any]) -> None:
        """Mirror state changes to the local HUD server if running on another host/process."""
        if not self.hud_url:
            return
        try:
            req = urllib.request.Request(
                self.hud_url + "/api/action",
                data=json.dumps({"action": action, **payload}).encode("utf-8"),
                method="POST",
                headers={"Content-Type": "application/json"},
            )
            with urllib.request.urlopen(req, timeout=2.5) as r:
                r.read(512)
        except Exception:  # noqa: BLE001 - HUD sync is best-effort
            pass

    def doctor(self) -> dict[str, Any]:
        """Run end-to-end readiness checks for dual-streaming to YouTube + Discord."""
        obs_cfg = discover_obs_config()

        def _probe_obs(obs: OBSClient) -> dict[str, Any]:
            ver = obs.version()
            current_scene, scenes = obs.scenes()
            return {
                "obs_version": ver.get("obsVersion", ""),
                "ws_version": ver.get("obsWebSocketVersion", ""),
                "current_scene": current_scene,
                "scenes": scenes,
                "stream_service": obs.get_stream_service(),
                "streaming": bool(obs.stream_status().get("outputActive")),
            }

        obs_ok, obs_info = self._obs_try(_probe_obs)
        hud_target = self.hud_url or "http://127.0.0.1:47960"
        hud_ok = False
        try:
            with urllib.request.urlopen(hud_target + "/api/state", timeout=2.0) as r:
                hud_ok = (r.status == 200)
        except Exception:  # noqa: BLE001
            hud_ok = False

        checks: list[dict[str, Any]] = [
            {
                "name": "OBS WebSocket",
                "ok": obs_ok,
                "detail": (
                    f"OBS {obs_info['obs_version']} on {obs_cfg['host']}:{obs_cfg['port']} "
                    f"(scene: {obs_info['current_scene']})"
                    if obs_ok else f"unreachable at {obs_cfg['host']}:{obs_cfg['port']} — open OBS Studio ({obs_info})"
                ),
            },
            {
                "name": "YouTube Live RTMPS",
                "ok": bool(obs_ok and (obs_info.get("stream_service") or {}).get("key_configured")),
                "detail": (
                    f"{(obs_info.get('stream_service') or {}).get('service') or 'configured'} "
                    f"({(obs_info.get('stream_service') or {}).get('server') or YOUTUBE_RTMPS_PRIMARY})"
                    if obs_ok and (obs_info.get("stream_service") or {}).get("key_configured")
                    else "stream key not configured in OBS yet (run `awstream setup --youtube-key <key>` or set in OBS -> Settings -> Stream -> YouTube - RTMPS)"
                ),
            },
            {
                "name": "Aither Stream HUD",
                "ok": hud_ok,
                "detail": (
                    f"live at {hud_target}/overlay"
                    if hud_ok else f"not running at {hud_target}/overlay (start with `awstream hud`)"
                ),
            },
        ]
        return {
            "ready": all(c["ok"] for c in checks),
            "checks": checks,
            "obs": obs_info if obs_ok else {"error": obs_info},
            "state": self.store.get().to_dict(),
        }

    def setup(
        self,
        *,
        hud_port: int = 47960,
        youtube_key: str = "",
        server: str = YOUTUBE_RTMPS_PRIMARY,
    ) -> dict[str, Any]:
        """Configure OBS work-stream scenes, HUD browser source, and optional YouTube RTMPS."""
        hud_url = f"http://127.0.0.1:{int(hud_port)}/overlay"

        def _do(obs: OBSClient) -> dict[str, Any]:
            kit = obs.ensure_work_kit(hud_url=hud_url)
            yt_set = False
            if youtube_key:
                obs.configure_youtube_rtmp(youtube_key, server=server)
                yt_set = True
            return {**kit, "youtube_configured": yt_set, "service": obs.get_stream_service()}

        ok, res = self._obs_try(_do)
        if not ok:
            raise OBSError(str(res))
        return res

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
        start_obs: bool = False,
        record_local: bool = False,
    ) -> dict[str, Any]:
        yt = normalize_youtube_url(youtube_url)
        session = self.store.start(
            title,
            topic=topic,
            youtube_url=yt,
            guild_id=guild_id,
            channel_id=channel_id,
            voice_id=voice_id,
            host_name=host_name,
            scene=self.main_scene,
        )
        obs_result: dict[str, Any] = {"attempted": bool(start_obs or record_local)}
        if start_obs or record_local:
            def _obs_go(obs: OBSClient) -> dict[str, Any]:
                _, scenes = obs.scenes()
                if self.main_scene in scenes:
                    obs.set_scene(self.main_scene)
                if start_obs:
                    obs.start_stream()
                if record_local:
                    obs.start_record()
                return {"streaming": start_obs, "recording": record_local, "scene": self.main_scene}

            ok, info = self._obs_try(_obs_go)
            obs_result["ok"] = ok
            obs_result["detail"] = info
        self._sync_hud("start", {
            "title": session.title, "topic": session.topic,
            "youtube_url": session.youtube_url, "host_name": session.host_name,
        })
        return {"session": session.to_dict(), "obs": obs_result}

    def stop(self, *, stop_obs: bool = True) -> dict[str, Any]:
        session = self.store.stop()
        obs_result: dict[str, Any] = {}
        if stop_obs:
            ok, info = self._obs_try(lambda obs: (obs.stop_stream(), True)[1])
            obs_result = {"ok": ok, "detail": info}
        self._sync_hud("stop", {})
        return {
            "session": session.to_dict(),
            "recap": session.recap_markdown(),
            "obs": obs_result,
        }

    def set_focus(self, topic: str) -> StreamSession:
        s = self.store.set_focus(topic)
        self._sync_hud("focus", {"topic": s.topic})
        return s

    def start_sprint(self, minutes: float = 25.0, label: str = "Focus Sprint") -> StreamSession:
        s = self.store.start_sprint(minutes, label=label)
        self._sync_hud("sprint", {"minutes": minutes, "label": label})
        return s

    def clip(self, label: str = "Highlight", by: str = "") -> dict[str, Any]:
        mark = self.store.add_clip(label=label, by=by)
        self._sync_hud("clip", {"label": mark["label"], "by": mark["by"]})
        return mark

    def set_privacy(self, enabled: bool, message: str = "") -> dict[str, Any]:
        s = self.store.set_privacy(enabled, message=message)
        target_scene = self.brb_scene if enabled else (s.prev_scene or self.main_scene)

        def _flip(obs: OBSClient) -> str:
            _, scenes = obs.scenes()
            if target_scene in scenes:
                obs.set_scene(target_scene)
                return target_scene
            return ""

        ok, obs_scene = self._obs_try(_flip)
        if ok and obs_scene:
            self.store.set_scene(obs_scene)
        self._sync_hud("privacy", {"enabled": enabled, "message": s.privacy_message})
        return {"session": self.store.get().to_dict(), "obs_ok": ok, "obs_scene": obs_scene}

    def set_scene(self, scene: str) -> dict[str, Any]:
        ok, detail = self._obs_try(lambda obs: (obs.set_scene(scene), scene)[1])
        if ok:
            self.store.set_scene(scene)
        self._sync_hud("scene", {"scene": scene})
        return {"ok": ok, "scene": scene, "detail": detail}

    def status(self) -> dict[str, Any]:
        return self.store.get().to_dict()
