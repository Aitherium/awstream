"""YouTube Live helpers: URL normalization, RTMPS defaults, and optional Live Chat polling."""
from __future__ import annotations

import json
import os
import re
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Tuple

YOUTUBE_RTMPS_PRIMARY = "rtmps://a.rtmps.youtube.com/live2"
YOUTUBE_RTMPS_BACKUP = "rtmps://b.rtmps.youtube.com/live2?backup=1"

_YT_ID_RE = re.compile(r"^[A-Za-z0-9_-]{11}$")
_YT_PATH_RE = re.compile(r"^/(?:live|shorts|embed|v)/([A-Za-z0-9_-]{11})(?:/|$)")
_KEY_PARAM_RE = re.compile(r"([?&]key=)[^&\s]+")


def extract_video_id(url_or_id: str) -> str:
    raw = (url_or_id or "").strip()
    if not raw:
        return ""
    if _YT_ID_RE.fullmatch(raw):
        return raw
    candidate = raw if "://" in raw else f"https://{raw}"
    parsed = urllib.parse.urlparse(candidate)
    host = (parsed.hostname or "").lower().removeprefix("www.").removeprefix("m.")
    if host == "youtu.be":
        seg = parsed.path.lstrip("/").split("/", 1)[0]
        return seg if _YT_ID_RE.fullmatch(seg) else ""
    if host in ("youtube.com", "youtube-nocookie.com"):
        if parsed.path.rstrip("/") == "/watch":
            vals = urllib.parse.parse_qs(parsed.query).get("v") or []
            if vals and _YT_ID_RE.fullmatch(vals[0]):
                return vals[0]
        m = _YT_PATH_RE.match(parsed.path)
        if m:
            return m.group(1)
    return ""


def normalize_youtube_url(url_or_id: str) -> str:
    vid = extract_video_id(url_or_id)
    if vid:
        return f"https://youtube.com/live/{vid}"
    return (url_or_id or "").strip()


class YouTubeChatPoller:
    """Lightweight YouTube Live Chat reader using YouTube Data API v3 (optional)."""

    def __init__(self, video_id: str, api_key: str = "") -> None:
        self.video_id = extract_video_id(video_id)
        self.api_key = (api_key or os.getenv("AWSTREAM_YOUTUBE_API_KEY") or "").strip()
        self.live_chat_id = ""
        self.page_token = ""

    @property
    def configured(self) -> bool:
        return bool(self.video_id and self.api_key)

    def _get(self, path: str, params: dict[str, str]) -> dict[str, Any]:
        q = urllib.parse.urlencode({**params, "key": self.api_key})
        url = f"https://www.googleapis.com/youtube/v3/{path}?{q}"
        try:
            with urllib.request.urlopen(url, timeout=10) as resp:
                return json.loads(resp.read().decode("utf-8") or "{}")
        except urllib.error.HTTPError as exc:
            raise RuntimeError(f"YouTube API {path} returned HTTP {exc.code}") from None
        except (urllib.error.URLError, OSError) as exc:
            reason = _KEY_PARAM_RE.sub(r"\1<redacted>", str(getattr(exc, "reason", exc)))
            raise RuntimeError(f"YouTube API {path} unreachable: {reason}") from None

    def resolve_chat_id(self) -> str:
        if not self.configured:
            return ""
        doc = self._get("videos", {"part": "liveStreamingDetails", "id": self.video_id})
        items = doc.get("items") or []
        if not items:
            return ""
        self.live_chat_id = str(
            ((items[0].get("liveStreamingDetails") or {}).get("activeLiveChatId")) or ""
        )
        return self.live_chat_id

    def poll(self) -> Tuple[List[Dict[str, str]], float]:
        """Return ``(messages, recommended_wait_s)``."""
        if not self.live_chat_id and not self.resolve_chat_id():
            return [], 10.0
        params = {"liveChatId": self.live_chat_id, "part": "snippet,authorDetails"}
        if self.page_token:
            params["pageToken"] = self.page_token
        doc = self._get("liveChat/messages", params)
        self.page_token = str(doc.get("nextPageToken") or self.page_token)
        wait_s = max(3.0, float(doc.get("pollingIntervalMillis") or 5000) / 1000.0)
        out: List[Dict[str, str]] = []
        for item in doc.get("items") or []:
            sn = item.get("snippet") or {}
            au = item.get("authorDetails") or {}
            text = str(sn.get("displayMessage") or "").strip()
            author = str(au.get("displayName") or "viewer").strip()
            if text:
                out.append({"author": author, "text": text, "platform": "youtube"})
        return out, wait_s
