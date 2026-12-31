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


def test_hud_shares_producer_store_when_store_arg_omitted(tmp_path):
    """Regression: create_hud_server(producer=prod) without store= must read prod.store."""
    store = state.StreamStore(tmp_path / "shared.json")
    prod = StreamProducer(store=store, obs_factory=lambda: _FakeOBS())
    srv = hud.create_hud_server(host="127.0.0.1", port=0, producer=prod, poll_dj=False)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/action",
            data=json.dumps({"action": "focus", "topic": "Fixed split store"}).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=3) as r:
            assert r.status == 200
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/state", timeout=3) as r:
            doc = json.loads(r.read().decode("utf-8"))
            assert doc["topic"] == "Fixed split store"
    finally:
        srv.shutdown()
        srv.server_close()


def test_hud_bearer_token_and_validation(tmp_path):
    import urllib.error

    store = state.StreamStore(tmp_path / "auth.json")
    prod = StreamProducer(store=store, obs_factory=lambda: _FakeOBS())
    srv = hud.create_hud_server(
        host="127.0.0.1", port=0, producer=prod, poll_dj=False, token="secret-hud-tok"
    )
    port = srv.server_address[1]
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        unauth = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/action",
            data=json.dumps({"action": "focus", "topic": "nope"}).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            urllib.request.urlopen(unauth, timeout=3)
            raise AssertionError("expected 401")
        except urllib.error.HTTPError as exc:
            assert exc.code == 401

        bad_shape = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/action",
            data=b"[1, 2, 3]",
            headers={
                "Content-Type": "application/json",
                "Authorization": "Bearer secret-hud-tok",
            },
            method="POST",
        )
        try:
            urllib.request.urlopen(bad_shape, timeout=3)
            raise AssertionError("expected 400")
        except urllib.error.HTTPError as exc:
            assert exc.code == 400

        ok_req = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/action",
            data=json.dumps({"action": "focus", "topic": "Authed"}).encode(),
            headers={
                "Content-Type": "application/json",
                "Authorization": "Bearer secret-hud-tok",
            },
            method="POST",
        )
        with urllib.request.urlopen(ok_req, timeout=3) as r:
            assert r.status == 200
            assert json.loads(r.read().decode())["topic"] == "Authed"
    finally:
        srv.shutdown()
        srv.server_close()


def test_youtube_url_variants_and_key_redaction(monkeypatch):
    import urllib.error

    assert (
        youtube.extract_video_id("https://www.youtube.com/watch?list=PL123&v=dQw4w9WgXcQ&t=42")
        == "dQw4w9WgXcQ"
    )
    assert youtube.extract_video_id("https://m.youtube.com/watch?v=dQw4w9WgXcQ") == "dQw4w9WgXcQ"
    assert youtube.extract_video_id("https://www.youtube.com/embed/dQw4w9WgXcQ") == "dQw4w9WgXcQ"

    poller = youtube.YouTubeChatPoller("dQw4w9WgXcQ", api_key="SUPER_SECRET_KEY_123")

    def boom(url, timeout=10):
        raise urllib.error.URLError(f"boom for {url}")

    monkeypatch.setattr(urllib.request, "urlopen", boom)
    try:
        poller.resolve_chat_id()
        raise AssertionError("expected RuntimeError")
    except RuntimeError as exc:
        assert "SUPER_SECRET_KEY_123" not in str(exc)
        assert "<redacted>" in str(exc)


def test_obs_ws_fragmented_frames_and_ping_pong():
    import base64
    import hashlib
    import socket
    import struct

    def _ws_frame(opcode: int, data: bytes, *, fin: bool = True) -> bytes:
        b1 = (0x80 if fin else 0x00) | opcode
        n = len(data)
        if n < 126:
            return bytes([b1, n]) + data
        return bytes([b1, 126]) + struct.pack("!H", n) + data

    def _recv_client_frame(conn: socket.socket) -> str:
        head = conn.recv(2)
        b2 = head[1]
        masked = bool(b2 & 0x80)
        n = b2 & 0x7F
        if n == 126:
            n = struct.unpack("!H", conn.recv(2))[0]
        mask = conn.recv(4) if masked else b""
        data = b""
        while len(data) < n:
            data += conn.recv(n - len(data))
        if masked:
            data = bytes(b ^ mask[i & 3] for i, b in enumerate(data))
        return data.decode("utf-8")

    srv_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv_sock.bind(("127.0.0.1", 0))
    srv_sock.listen(1)
    port = srv_sock.getsockname()[1]

    def _serve():
        conn, _ = srv_sock.accept()
        try:
            raw = conn.recv(4096).decode("latin1")
            key = ""
            for line in raw.splitlines():
                if line.lower().startswith("sec-websocket-key:"):
                    key = line.split(":", 1)[1].strip()
            accept = base64.b64encode(
                hashlib.sha1((key + obs._WS_GUID).encode("ascii")).digest()
            ).decode("ascii")
            conn.sendall(
                f"HTTP/1.1 101 Switching Protocols\r\n"
                f"Upgrade: websocket\r\nConnection: Upgrade\r\n"
                f"Sec-WebSocket-Accept: {accept}\r\n\r\n".encode("ascii")
            )
            conn.sendall(_ws_frame(0x1, json.dumps({
                "op": 0,
                "d": {"rpcVersion": 1, "authentication": {"salt": "s1", "challenge": "c1"}},
            }).encode()))
            ident = json.loads(_recv_client_frame(conn))
            assert ident["d"]["authentication"] == obs.obs_auth_response("pw", "s1", "c1")
            conn.sendall(
                _ws_frame(0x1, json.dumps({"op": 2, "d": {"negotiatedRpcVersion": 1}}).encode())
            )

            req = json.loads(_recv_client_frame(conn))
            rid = req["d"]["requestId"]
            reply = json.dumps({
                "op": 7,
                "d": {
                    "requestType": "GetVersion",
                    "requestId": rid,
                    "requestStatus": {"result": True, "code": 100},
                    "responseData": {"obsVersion": "31.1.0"},
                },
            }).encode("utf-8")
            # Send fragmented across two frames with an interleaved Ping frame
            mid = len(reply) // 2
            conn.sendall(_ws_frame(0x1, reply[:mid], fin=False))
            conn.sendall(_ws_frame(0x9, b"hi", fin=True))
            _recv_client_frame(conn)  # consume client pong
            conn.sendall(_ws_frame(0x0, reply[mid:], fin=True))
        finally:
            conn.close()
            srv_sock.close()

    t = threading.Thread(target=_serve, daemon=True)
    t.start()
    with obs.OBSClient(host="127.0.0.1", port=port, password="pw", timeout=3.0) as client:
        ver = client.version()
        assert ver["obsVersion"] == "31.1.0"
    t.join(timeout=3)

