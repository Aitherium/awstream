"""Unit and integration tests for awstream (state, OBS auth, YouTube URLs, HUD, producer)."""
from __future__ import annotations

import json
import threading
import urllib.request

from awstream import hud, obs, state, youtube
from awstream.producer import StreamProducer


class _FakeOBS:
    def __init__(self, scenes=None, streaming=False):
        self._scenes = list(scenes or ["Aither Live - Main", "Aither Live - BRB"])
        self._current = self._scenes[0]
        self._streaming = streaming
        self.calls = []
        self.service = {"service": "YouTube - RTMPS", "server": youtube.YOUTUBE_RTMPS_PRIMARY, "key_configured": True}

    def __enter__(self):
        return self

    def __exit__(self, *a):
        pass

    def version(self):
        return {"obsVersion": "31.0.0", "obsWebSocketVersion": "5.5.0"}

    def scenes(self):
        return self._current, list(self._scenes)

    def set_scene(self, name):
        self.calls.append(("set_scene", name))
        self._current = name

    def ensure_scene(self, name):
        if name in self._scenes:
            return False
        self._scenes.append(name)
        return True

    def stream_status(self):
        return {"outputActive": self._streaming}

    def start_stream(self):
        self.calls.append(("start_stream",))
        self._streaming = True

    def stop_stream(self):
        self.calls.append(("stop_stream",))
        self._streaming = False

    def start_record(self):
        self.calls.append(("start_record",))

    def get_stream_service(self):
        return dict(self.service)

    def ensure_work_kit(self, hud_url="http://127.0.0.1:47960/overlay"):
        return {"current_scene": self._current, "scenes": self._scenes,
                "created_scenes": [], "overlay_updated": True, "hud_url": hud_url}

    def configure_youtube_rtmp(self, key, server=youtube.YOUTUBE_RTMPS_PRIMARY):
        self.calls.append(("configure_youtube_rtmp", bool(key), server))
        self.service["key_configured"] = True


def test_youtube_url_normalization():
    assert youtube.extract_video_id("https://www.youtube.com/watch?v=dQw4w9WgXcQ") == "dQw4w9WgXcQ"
    assert youtube.extract_video_id("https://youtu.be/dQw4w9WgXcQ") == "dQw4w9WgXcQ"
    assert youtube.normalize_youtube_url("https://youtube.com/live/dQw4w9WgXcQ?feature=share") == "https://youtube.com/live/dQw4w9WgXcQ"


def test_obs_v5_auth_hash_deterministic():
    auth = obs.obs_auth_response("supersecret", "salt123", "challenge456")
    assert isinstance(auth, str) and len(auth) == 44


def test_producer_lifecycle_privacy_clips_and_recap(tmp_path):
    fake = _FakeOBS()
    store = state.StreamStore(tmp_path / "state.json")
    prod = StreamProducer(store=store, obs_factory=lambda: fake)

    started = prod.start(
        "Shipping awstream live",
        topic="OBS + HUD",
        youtube_url="https://youtu.be/dQw4w9WgXcQ",
        start_obs=True,
    )
    assert started["session"]["live"] is True
    assert started["session"]["youtube_url"] == "https://youtube.com/live/dQw4w9WgXcQ"
    assert ("start_stream",) in fake.calls

    prod.set_focus("Dual-stream Discord card")
    prod.start_sprint(25, label="Deep Work")
    mark = prod.clip("Nailed auto-ducking!", by="David")
    assert mark["label"] == "Nailed auto-ducking!"

    priv = prod.set_privacy(True)
    assert priv["session"]["privacy_shield"] is True
    assert priv["obs_scene"] == "Aither Live - BRB"

    back = prod.set_privacy(False)
    assert back["session"]["privacy_shield"] is False
    assert back["obs_scene"] == "Aither Live - Main"

    stopped = prod.stop(stop_obs=True)
    assert stopped["session"]["live"] is False
    assert "Shipping awstream live" in stopped["recap"]
    assert "Nailed auto-ducking!" in stopped["recap"]
    assert ("stop_stream",) in fake.calls


def test_hud_http_server_overlay_and_actions(tmp_path):
    store = state.StreamStore(tmp_path / "hud.json")
    fake = _FakeOBS()
    prod = StreamProducer(store=store, obs_factory=lambda: fake)
    srv = hud.create_hud_server(host="127.0.0.1", port=0, store=store, producer=prod, poll_dj=False)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/overlay", timeout=3) as r:
            html = r.read().decode("utf-8")
            assert "Aither Stream HUD" in html
            assert "Aither Privacy Shield" in html

        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/action",
            data=json.dumps({"action": "start", "title": "HUD Test", "topic": "Coding"}).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=3) as r:
            assert r.status == 200

        with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/state", timeout=3) as r:
            doc = json.loads(r.read().decode("utf-8"))
            assert doc["live"] is True
            assert doc["topic"] == "Coding"
    finally:
        srv.shutdown()
        srv.server_close()
