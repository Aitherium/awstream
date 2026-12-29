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

_YT_ID = re.compile(
    r"(?:youtube\.com/(?:watch\?v=|live/|shorts/)|youtu\.be/)([A-Za-z0-9_-]{11})"
)


def extract_video_id(url_or_id: str) -> str:
    raw = (url_or_id or "").strip()
    if re.fullmatch(r"[A-Za-z0-9_-]{11}", raw):
        return raw
    m = _YT_ID.search(raw)
    return m.group(1) if m else ""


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

    def _get(self, path: str, params: Dict[str, str]) -> Dict[str, Any]:
        q = urllib.parse.urlencode({**params, "key": self.api_key})
        url = f"https://www.googleapis.com/youtube/v3/{path}?{q}"
        with urllib.request.urlopen(url, timeout=10) as resp:
            return json.loads(resp.read().decode("utf-8") or "{}")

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
