"""Pure-stdlib OBS WebSocket v5 client and scene setup helper.

Zero third-party dependencies: implements minimal RFC 6455 client framing plus
OBS WebSocket v5 SHA-256 authentication so ``awstream`` runs inside ``awdiscord``
or any ``awdk`` agent with no extra packages.
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
import secrets
import socket
import struct
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple


class OBSError(RuntimeError):
    """Raised when OBS WebSocket is unreachable or rejects a request."""


def _default_windows_host() -> str:
    """Resolve the Windows host IP from inside WSL2 or a Podman container."""
    env = (os.getenv("AWSTREAM_OBS_HOST") or "").strip()
    if env:
        return env
    # Inside Podman container: host.docker.internal / host.containers.internal
    for name in ("host.docker.internal", "host.containers.internal"):
        try:
            socket.getaddrinfo(name, 4455)
            return name
        except OSError:
            pass
    # Inside WSL2: default route gateway is the Windows host (mirrored mode uses 127.0.0.1)
    try:
        for line in Path("/proc/net/route").read_text(encoding="utf-8").splitlines()[1:]:
            parts = line.split()
            if len(parts) >= 3 and parts[1] == "00000000":
                gw_hex = parts[2]
                octets = [str(int(gw_hex[i:i + 2], 16)) for i in (6, 4, 2, 0)]
                return ".".join(octets)
    except OSError:
        pass
    return "127.0.0.1"


def _find_obs_config_path() -> Optional[Path]:
    explicit = (os.getenv("AWSTREAM_OBS_CONFIG") or "").strip()
    if explicit and Path(explicit).exists():
        return Path(explicit)
    candidates: List[Path] = []
    # Windows path via WSL2 mount
    users_dir = Path("/mnt/c/Users")
    if users_dir.exists():
        for child in users_dir.iterdir():
            p = child / "AppData/Roaming/obs-studio/plugin_config/obs-websocket/config.json"
            if p.exists():
                candidates.append(p)
    # Native Linux / macOS paths
    candidates += [
        Path.home() / ".config/obs-studio/plugin_config/obs-websocket/config.json",
        Path.home() / "Library/Application Support/obs-studio/plugin_config/obs-websocket/config.json",
    ]
    for p in candidates:
        if p.exists():
            return p
    return None


def discover_obs_config() -> Dict[str, Any]:
    """Discover OBS WebSocket connection settings without printing secrets."""
    host = _default_windows_host()
    port = int(os.getenv("AWSTREAM_OBS_PORT", "0") or "0")
    password = os.getenv("AWSTREAM_OBS_PASSWORD", "")
    enabled = True
    source = "env"

    cfg_path = _find_obs_config_path()
    if cfg_path is not None:
        try:
            data = json.loads(cfg_path.read_text(encoding="utf-8-sig"))
            enabled = bool(data.get("server_enabled", False))
            if not port:
                port = int(data.get("server_port") or 4455)
            if not password and data.get("auth_required", True):
                password = str(data.get("server_password") or "")
            source = str(cfg_path)
        except (OSError, ValueError):
            pass

    return {
        "host": host,
        "port": port or 4455,
        "password": password,
        "enabled": enabled,
        "source": source,
    }


def obs_auth_response(password: str, salt: str, challenge: str) -> str:
    """Compute OBS WebSocket v5 authentication string."""
    secret = base64.b64encode(
        hashlib.sha256((password + salt).encode("utf-8")).digest()
    ).decode("ascii")
    return base64.b64encode(
        hashlib.sha256((secret + challenge).encode("utf-8")).digest()
    ).decode("ascii")


_WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
_MAX_HANDSHAKE_BYTES = 65536
_MAX_WS_MESSAGE_BYTES = 16 * 1024 * 1024


class _SimpleWS:
    """Minimal RFC 6455 text-frame client over blocking TCP socket."""

    def __init__(self, host: str, port: int, timeout: float = 4.0) -> None:
        if "\r" in host or "\n" in host:
            raise OBSError(f"invalid OBS host: {host!r}")
        self._sock = socket.create_connection((host, port), timeout=timeout)
        self._sock.settimeout(timeout)
        self._buf = bytearray()
        try:
            self._handshake(host, port)
        except Exception:
            self.close()
            raise

    def _handshake(self, host: str, port: int) -> None:
        key = base64.b64encode(secrets.token_bytes(16)).decode("ascii")
        expected_accept = base64.b64encode(
            hashlib.sha1((key + _WS_GUID).encode("ascii")).digest()
        ).decode("ascii")
        req = (
            f"GET / HTTP/1.1\r\n"
            f"Host: {host}:{port}\r\n"
            f"Upgrade: websocket\r\n"
            f"Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            f"Sec-WebSocket-Version: 13\r\n\r\n"
        )
        self._sock.sendall(req.encode("ascii"))
        while b"\r\n\r\n" not in self._buf:
            chunk = self._sock.recv(4096)
            if not chunk:
                raise OBSError("OBS WebSocket closed during handshake")
            self._buf.extend(chunk)
            if len(self._buf) > _MAX_HANDSHAKE_BYTES:
                raise OBSError("OBS WebSocket handshake header too large")
        idx = self._buf.index(b"\r\n\r\n")
        header = bytes(self._buf[:idx]).decode("latin1")
        del self._buf[:idx + 4]
        lines = header.splitlines()
        status_line = lines[0] if lines else ""
        parts = status_line.split(" ", 2)
        if len(parts) < 2 or not parts[0].upper().startswith("HTTP/1.") or parts[1] != "101":
            raise OBSError("OBS WebSocket handshake rejected: " + status_line[:80])
        hdrs: dict[str, str] = {}
        for line in lines[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                hdrs[k.strip().lower()] = v.strip()
        accept = hdrs.get("sec-websocket-accept")
        if accept is not None and accept != expected_accept:
            raise OBSError("OBS WebSocket handshake failed Sec-WebSocket-Accept verification")

    def _recv_exact(self, n: int) -> bytes:
        while len(self._buf) < n:
            chunk = self._sock.recv(max(4096, n - len(self._buf)))
            if not chunk:
                raise OBSError("OBS WebSocket connection closed")
            self._buf.extend(chunk)
        out = bytes(self._buf[:n])
        del self._buf[:n]
        return out

    def send_text(self, text: str) -> None:
        payload = text.encode("utf-8")
        mask = secrets.token_bytes(4)
        n = len(payload)
        head = bytearray([0x81])
        if n < 126:
            head.append(0x80 | n)
        elif n < 65536:
            head.append(0x80 | 126)
            head.extend(struct.pack("!H", n))
        else:
            head.append(0x80 | 127)
            head.extend(struct.pack("!Q", n))
        masked = bytes(b ^ mask[i & 3] for i, b in enumerate(payload))
        self._sock.sendall(bytes(head) + mask + masked)

    def recv_text(self) -> str:
        fragments: list[bytes] = []
        total_len = 0
        while True:
            b1, b2 = self._recv_exact(2)
            fin = bool(b1 & 0x80)
            opcode = b1 & 0x0F
            masked = bool(b2 & 0x80)
            length = b2 & 0x7F
            if length == 126:
                length = struct.unpack("!H", self._recv_exact(2))[0]
            elif length == 127:
                length = struct.unpack("!Q", self._recv_exact(8))[0]
            if length > _MAX_WS_MESSAGE_BYTES or total_len + length > _MAX_WS_MESSAGE_BYTES:
                raise OBSError("OBS WebSocket message exceeds maximum allowed size")
            mask = self._recv_exact(4) if masked else b""
            data = self._recv_exact(length)
            if masked:
                data = bytes(b ^ mask[i & 3] for i, b in enumerate(data))
            if opcode == 0x8:
                raise OBSError("OBS WebSocket closed by server")
            if opcode == 0x9:  # ping -> pong (may arrive interleaved between fragments)
                self._send_pong(data)
                continue
            if opcode == 0xA:  # unsolicited pong
                continue
            if opcode in (0x1, 0x2):
                fragments = [data]
                total_len = len(data)
                if fin:
                    return data.decode("utf-8", "replace")
            elif opcode == 0x0 and fragments:
                fragments.append(data)
                total_len += len(data)
                if fin:
                    return b"".join(fragments).decode("utf-8", "replace")

    def _send_pong(self, payload: bytes) -> None:
        body = payload[:125]
        mask = secrets.token_bytes(4)
        masked = bytes(b ^ mask[i & 3] for i, b in enumerate(body))
        self._sock.sendall(bytes([0x8A, 0x80 | len(body)]) + mask + masked)

    def close(self) -> None:
        try:
            self._sock.close()
        except OSError:
            pass


class OBSClient:
    """Context-managed OBS WebSocket v5 client."""

    def __init__(
        self,
        host: str = "",
        port: int = 0,
        password: str | None = None,
        timeout: float = 4.0,
    ) -> None:
        cfg = discover_obs_config()
        self.host = host or cfg["host"]
        self.port = int(port or cfg["port"])
        self.password = cfg["password"] if password is None else password
        self.timeout = timeout
        self._ws: _SimpleWS | None = None

    def connect(self) -> OBSClient:
        try:
            ws = _SimpleWS(self.host, self.port, timeout=self.timeout)
        except OSError as exc:
            raise OBSError(f"cannot reach OBS WebSocket at {self.host}:{self.port} ({exc})") from exc
        self._ws = ws
        try:
            hello = json.loads(ws.recv_text())
            if not isinstance(hello, dict) or hello.get("op") != 0:
                raise OBSError("unexpected OBS hello opcode")
            d = hello.get("d") or {}
            ident: dict[str, Any] = {
                "rpcVersion": int(d.get("rpcVersion") or 1),
                "eventSubscriptions": 0,
            }
            auth = d.get("authentication")
            if auth:
                if not self.password:
                    raise OBSError("OBS WebSocket requires a password (set AWSTREAM_OBS_PASSWORD)")
                ident["authentication"] = obs_auth_response(
                    self.password, str(auth.get("salt") or ""), str(auth.get("challenge") or ""),
                )
            ws.send_text(json.dumps({"op": 1, "d": ident}))
            reply = json.loads(ws.recv_text())
            if not isinstance(reply, dict) or reply.get("op") != 2:
                raise OBSError("OBS WebSocket authentication failed")
        except OBSError:
            self.close()
            raise
        except (OSError, ValueError, TypeError) as exc:
            self.close()
            raise OBSError(f"OBS WebSocket handshake error: {exc}") from exc
        return self

    def close(self) -> None:
        if self._ws is not None:
            self._ws.close()
            self._ws = None

    def __enter__(self) -> OBSClient:
        return self.connect()

    def __exit__(self, *a) -> None:
        self.close()

    def call(self, request_type: str, data: dict[str, Any] | None = None) -> dict[str, Any]:
        if self._ws is None:
            self.connect()
        assert self._ws is not None
        req_id = "aw_" + secrets.token_hex(6)
        payload: dict[str, Any] = {"requestType": request_type, "requestId": req_id}
        if data:
            payload["requestData"] = data
        try:
            self._ws.send_text(json.dumps({"op": 6, "d": payload}))
            while True:
                msg = json.loads(self._ws.recv_text())
                if not isinstance(msg, dict) or msg.get("op") != 7:
                    continue
                d = msg.get("d") or {}
                if d.get("requestId") != req_id:
                    continue
                status = d.get("requestStatus") or {}
                if not status.get("result", False):
                    code = status.get("code")
                    comment = status.get("comment") or "OBS request failed"
                    raise OBSError(f"{request_type} failed (code {code}): {comment}")
                return d.get("responseData") or {}
        except OBSError:
            raise
        except (OSError, ValueError, TypeError) as exc:
            self.close()
            raise OBSError(f"{request_type} transport failed: {exc}") from exc

    # -- High-level producer controls ----------------------------------------
    def version(self) -> Dict[str, Any]:
        return self.call("GetVersion")

    def scenes(self) -> Tuple[str, List[str]]:
        res = self.call("GetSceneList")
        current = str(res.get("currentProgramSceneName") or "")
        names = [str(s.get("sceneName") or "") for s in (res.get("scenes") or []) if s.get("sceneName")]
        return current, names

    def set_scene(self, scene_name: str) -> None:
        self.call("SetCurrentProgramScene", {"sceneName": scene_name})

    def ensure_scene(self, scene_name: str) -> bool:
        _, existing = self.scenes()
        if scene_name in existing:
            return False
        self.call("CreateScene", {"sceneName": scene_name})
        return True

    def stream_status(self) -> Dict[str, Any]:
        return self.call("GetStreamStatus")

    def start_stream(self) -> None:
        st = self.stream_status()
        if not st.get("outputActive"):
            self.call("StartStream")

    def stop_stream(self) -> None:
        st = self.stream_status()
        if st.get("outputActive"):
            self.call("StopStream")

    def start_record(self) -> None:
        self.call("StartRecord")

    def stop_record(self) -> Dict[str, Any]:
        return self.call("StopRecord")

    def set_mute(self, input_name: str, muted: bool) -> None:
        self.call("SetInputMute", {"inputName": input_name, "inputMuted": bool(muted)})

    def set_browser_url(self, source_name: str, url: str, width: int = 1920, height: int = 1080) -> None:
        self.call("SetInputSettings", {
            "inputName": source_name,
            "inputSettings": {"url": url, "width": width, "height": height},
            "overlay": True,
        })

    def configure_youtube_rtmp(
        self,
        stream_key: str,
        server: str = "rtmps://a.rtmps.youtube.com/live2",
    ) -> None:
        """Configure OBS to stream to YouTube Live RTMPS without echoing the key."""
        if not (stream_key or "").strip():
            raise ValueError("YouTube stream key is required")
        self.call("SetStreamServiceSettings", {
            "streamServiceType": "rtmp_common",
            "streamServiceSettings": {
                "service": "YouTube - RTMPS",
                "server": server,
                "key": stream_key.strip(),
            },
        })

    def get_stream_service(self) -> Dict[str, Any]:
        """Return stream service type/server (key always redacted)."""
        res = self.call("GetStreamServiceSettings")
        settings = dict(res.get("streamServiceSettings") or {})
        has_key = bool(settings.get("key"))
        settings.pop("key", None)
        return {
            "type": res.get("streamServiceType") or "",
            "service": settings.get("service") or "",
            "server": settings.get("server") or "",
            "key_configured": has_key,
        }

    def ensure_work_kit(
        self,
        hud_url: str = "http://127.0.0.1:47960/overlay",
        overlay_name: str = "Aither Overlay",
    ) -> Dict[str, Any]:
        """Ensure BRB / Starting Soon scenes exist and Aither Overlay points at the HUD."""
        created: List[str] = []
        for scene in ("Aither Live - Main", "Aither Live - BRB", "Aither Live - Starting Soon"):
            if self.ensure_scene(scene):
                created.append(scene)
        overlay_updated = False
        try:
            self.set_browser_url(overlay_name, hud_url)
            overlay_updated = True
        except OBSError:
            # Create the Browser Source in Main + BRB if absent
            try:
                self.call("CreateInput", {
                    "sceneName": "Aither Live - Main",
                    "inputName": overlay_name,
                    "inputKind": "browser_source",
                    "inputSettings": {"url": hud_url, "width": 1920, "height": 1080, "fps": 30},
                    "sceneItemEnabled": True,
                })
                overlay_updated = True
            except OBSError:
                overlay_updated = False
        current, all_scenes = self.scenes()
        return {
            "current_scene": current,
            "scenes": all_scenes,
            "created_scenes": created,
            "overlay_updated": overlay_updated,
            "hud_url": hud_url,
        }
