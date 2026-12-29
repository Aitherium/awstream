"""awstream: dual-stream producer for YouTube Live (OBS) + Discord."""
from __future__ import annotations

from awstream.obs import OBSClient, OBSError, discover_obs_config
from awstream.state import ClipMark, StreamSession, StreamStore
from awstream.youtube import extract_video_id, normalize_youtube_url

__version__ = "0.1.0"

__all__ = [
    "ClipMark",
    "OBSClient",
    "OBSError",
    "StreamSession",
    "StreamStore",
    "__version__",
    "discover_obs_config",
    "extract_video_id",
    "normalize_youtube_url",
]
