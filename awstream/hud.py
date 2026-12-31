"""Transparent 1920x1080 OBS Browser Source Stream HUD + Producer Control Panel.

Default port ``47960`` matches ``Aither_Live.json``'s existing ``Aither Overlay``
Browser Source (``http://127.0.0.1:47960/overlay``) so it drops right into OBS
with zero manual reconfiguration.
"""
from __future__ import annotations

import hmac
import json
import os
import re
import subprocess
import threading
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from awstream.producer import StreamProducer
from awstream.state import StreamStore

DEFAULT_HUD_PORT = 47960

_OVERLAY_HTML = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<title>Aither Stream HUD</title>
<style>
  :root {
    --bg: rgba(12, 14, 24, 0.78);
    --border: rgba(139, 92, 246, 0.42);
    --accent: #a78bfa;
    --live: #ef4444;
    --mint: #34d399;
    --text: #f8fafc;
    --muted: #94a3b8;
  }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  html, body {
    width: 1920px; height: 1080px; overflow: hidden;
    background: transparent; color: var(--text);
    font-family: "Inter", "Segoe UI", system-ui, sans-serif;
  }
  .glass {
    background: var(--bg);
    backdrop-filter: blur(14px);
    border: 1px solid var(--border);
    border-radius: 16px;
    box-shadow: 0 12px 36px rgba(0, 0, 0, 0.45);
  }
  /* Top-Right Live + Sprint Pill */
  .top-bar {
    position: absolute; top: 28px; right: 32px;
    display: flex; align-items: center; gap: 12px;
  }
  .pill {
    display: inline-flex; align-items: center; gap: 10px;
    padding: 10px 18px; font-weight: 600; font-size: 16px;
  }
  .dot {
    width: 10px; height: 10px; border-radius: 50%;
    background: var(--live); box-shadow: 0 0 12px var(--live);
    animation: pulse 1.6s infinite;
  }
  .dot.idle { background: var(--muted); box-shadow: none; animation: none; }
  @keyframes pulse { 0%,100% { opacity: 1; } 50% { opacity: 0.35; } }
  .badge {
    font-size: 12px; font-weight: 700; letter-spacing: 0.06em;
    padding: 3px 8px; border-radius: 999px;
    background: rgba(167, 139, 250, 0.2); color: #ddd6fe;
  }
  .badge.yt { background: rgba(239, 68, 68, 0.25); color: #fecaca; }
  .badge.dc { background: rgba(99, 102, 241, 0.28); color: #c7d2fe; }
  .sprint { color: var(--mint); font-variant-numeric: tabular-nums; }

  /* Bottom-Left Focus + DJ Now Playing */
  .bottom-left {
    position: absolute; left: 32px; bottom: 28px;
    display: flex; flex-direction: column; gap: 12px; max-width: 560px;
  }
  .focus-card { padding: 14px 20px; }
  .eyebrow {
    font-size: 11px; text-transform: uppercase; letter-spacing: 0.12em;
    color: var(--accent); font-weight: 700; margin-bottom: 4px;
  }
  .focus-text { font-size: 20px; font-weight: 700; line-height: 1.25; }
  .stream-sub { font-size: 13px; color: var(--muted); margin-top: 4px; }

  .dj-card {
    display: flex; align-items: center; gap: 14px; padding: 12px 18px;
  }
  .eq { display: flex; align-items: flex-end; gap: 3px; height: 22px; }
  .eq span {
    width: 4px; background: var(--accent); border-radius: 2px;
    animation: eq 0.9s infinite ease-in-out;
  }
  .eq span:nth-child(2) { animation-delay: 0.2s; }
  .eq span:nth-child(3) { animation-delay: 0.45s; }
  .eq.paused span { animation: none; height: 5px !important; opacity: 0.4; }
  @keyframes eq { 0%,100% { height: 6px; } 50% { height: 22px; } }
  .dj-meta { flex: 1; min-width: 0; }
  .dj-title {
    font-size: 16px; font-weight: 700; white-space: nowrap;
    overflow: hidden; text-overflow: ellipsis;
  }
  .dj-sub { font-size: 12px; color: var(--muted); margin-top: 2px; }
  .bar-wrap {
    height: 4px; width: 100%; background: rgba(255,255,255,0.12);
    border-radius: 99px; margin-top: 7px; overflow: hidden;
  }
  .bar-fill { height: 100%; background: linear-gradient(90deg, #8b5cf6, #34d399); width: 0%; transition: width 0.8s linear; }

  /* Bottom-Right Chat & Clip Toast */
  .bottom-right {
    position: absolute; right: 32px; bottom: 28px;
    width: 420px; display: flex; flex-direction: column; gap: 10px;
  }
  .clip-toast {
    padding: 12px 16px; border-color: rgba(52, 211, 153, 0.55);
    display: none;
  }
  .chat-box { padding: 12px 16px; display: none; }
  .chat-msg { font-size: 14px; line-height: 1.35; margin-top: 6px; }
  .chat-author { font-weight: 700; color: #c4b5fd; }

  /* Full-Screen Privacy Shield */
  .shield {
    position: absolute; inset: 0; display: none;
    align-items: center; justify-content: center; flex-direction: column; gap: 18px;
    background: radial-gradient(circle at 30% 20%, #1e1b4b, #090b14 70%);
    z-index: 999; text-align: center;
  }
  .shield.active { display: flex; }
  .shield h1 { font-size: 54px; font-weight: 800; letter-spacing: -0.02em; }
  .shield p { font-size: 24px; color: #cbd5e1; max-width: 780px; }
  .shield .pill { font-size: 20px; padding: 14px 26px; }
</style>
</head>
<body>
  <div class="top-bar">
    <div id="sprintPill" class="glass pill" style="display:none;">
      <span>🍅</span><span id="sprintLabel">Focus</span>
      <span id="sprintTime" class="sprint">25:00</span>
    </div>
    <div class="glass pill">
      <span id="liveDot" class="dot idle"></span>
      <span id="liveText">STANDBY</span>
      <span id="uptime" style="color:var(--muted);font-variant-numeric:tabular-nums;"></span>
      <span class="badge yt">YouTube</span>
      <span class="badge dc">Discord</span>
    </div>
  </div>

  <div class="bottom-left">
    <div id="focusCard" class="glass focus-card">
      <div class="eyebrow">Working On</div>
      <div id="focusText" class="focus-text">Building with Aither</div>
      <div id="streamTitle" class="stream-sub"></div>
    </div>
    <div id="djCard" class="glass dj-card" style="display:none;">
      <div id="eq" class="eq"><span></span><span></span><span></span></div>
      <div class="dj-meta">
        <div id="djTitle" class="dj-title"></div>
        <div id="djSub" class="dj-sub"></div>
        <div class="bar-wrap"><div id="djBar" class="bar-fill"></div></div>
      </div>
    </div>
  </div>

  <div class="bottom-right">
    <div id="clipToast" class="glass clip-toast">
      <div class="eyebrow" style="color:var(--mint);">✂️ Clip Marked</div>
      <div id="clipText" style="font-size:15px;font-weight:600;"></div>
    </div>
    <div id="chatBox" class="glass chat-box">
      <div class="eyebrow">Live Chat</div>
      <div id="chatLines"></div>
    </div>
  </div>

  <div id="shield" class="shield">
    <div class="glass pill"><span>🛡️</span><span>Aither Privacy Shield</span></div>
    <h1 id="shieldMsg">Be Right Back</h1>
    <p id="shieldSub">Screen hidden while checking private tabs or credentials.</p>
    <div id="shieldMusic" class="glass pill" style="display:none;"></div>
  </div>

<script>
async function tick() {
  try {
    const r = await fetch('/api/state', { cache: 'no-store' });
    const s = await r.json();

    const dot = document.getElementById('liveDot');
    const liveText = document.getElementById('liveText');
    const uptime = document.getElementById('uptime');
    if (s.live) {
      dot.className = 'dot';
      liveText.textContent = 'LIVE';
      uptime.textContent = s.uptime_text || '';
    } else {
      dot.className = 'dot idle';
      liveText.textContent = 'STANDBY';
      uptime.textContent = '';
    }

    document.getElementById('focusText').textContent = s.topic || s.title || 'Working Live with Aither';
    document.getElementById('streamTitle').textContent = s.topic && s.title ? s.title : '';

    const sp = document.getElementById('sprintPill');
    if (s.timer_remaining_s > 0) {
      sp.style.display = 'inline-flex';
      document.getElementById('sprintLabel').textContent = s.timer_label || 'Sprint';
      document.getElementById('sprintTime').textContent = s.timer_remaining_text;
    } else {
      sp.style.display = 'none';
    }

    const np = s.now_playing || {};
    const djCard = document.getElementById('djCard');
    const shieldMusic = document.getElementById('shieldMusic');
    if (np.display || np.title) {
      const label = np.display || (np.artist ? `${np.artist} — ${np.title}` : np.title);
      djCard.style.display = 'flex';
      document.getElementById('djTitle').textContent = label;
      document.getElementById('djSub').textContent = np.requested_by ? `Aither DJ • ${np.requested_by}` : 'Aither DJ';
      document.getElementById('eq').className = np.paused ? 'eq paused' : 'eq';
      const pct = (np.duration_s > 0) ? Math.min(100, (np.elapsed_s / np.duration_s) * 100) : 100;
      document.getElementById('djBar').style.width = pct.toFixed(1) + '%';
      shieldMusic.style.display = 'inline-flex';
      shieldMusic.textContent = '🎧 ' + label;
    } else {
      djCard.style.display = 'none';
      shieldMusic.style.display = 'none';
    }

    const clips = s.clips || [];
    const lastClip = clips[clips.length - 1];
    const toast = document.getElementById('clipToast');
    if (lastClip && (Date.now()/1000 - (lastClip.wall || 0)) < 15) {
      toast.style.display = 'block';
      document.getElementById('clipText').textContent = `[${lastClip.timestamp}] ${lastClip.label}`;
    } else {
      toast.style.display = 'none';
    }

    const chat = (s.chat_feed || []).slice(-4);
    const chatBox = document.getElementById('chatBox');
    if (chat.length > 0) {
      chatBox.style.display = 'block';
      const box = document.getElementById('chatLines');
      box.innerHTML = '';
      for (const m of chat) {
        const div = document.createElement('div');
        div.className = 'chat-msg';
        const tag = m.platform === 'youtube' ? '🔴 ' : '🟣 ';
        const au = document.createElement('span');
        au.className = 'chat-author';
        au.textContent = tag + m.author + ': ';
        div.appendChild(au);
        div.appendChild(document.createTextNode(m.text));
        box.appendChild(div);
      }
    } else {
      chatBox.style.display = 'none';
    }

    const shield = document.getElementById('shield');
    if (s.privacy_shield) {
      shield.className = 'shield active';
      document.getElementById('shieldMsg').textContent = s.privacy_message || 'Be Right Back';
    } else {
      shield.className = 'shield';
    }
  } catch (e) {}
}
tick();
setInterval(tick, 1200);
</script>
</body>
</html>
"""

_CONTROL_HTML = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<title>Aither Stream Producer</title>
<style>
  body { background:#0b0e18; color:#f8fafc; font-family:system-ui,sans-serif; max-width:760px; margin:32px auto; padding:0 20px; }
  h1 { font-size:24px; margin-bottom:16px; }
  .card { background:#14192a; border:1px solid #2a3252; border-radius:12px; padding:18px; margin-bottom:16px; }
  .row { display:flex; gap:10px; flex-wrap:wrap; margin-top:10px; }
  input { flex:1; min-width:200px; padding:10px 12px; border-radius:8px; border:1px solid #334155; background:#0f172a; color:#fff; }
  button { padding:10px 16px; border-radius:8px; border:0; cursor:pointer; font-weight:600; background:#7c3aed; color:#fff; }
  button.sec { background:#334155; }
  button.red { background:#dc2626; }
  button.green { background:#059669; }
  pre { background:#090b12; padding:12px; border-radius:8px; overflow:auto; font-size:12px; color:#cbd5e1; }
</style>
</head>
<body>
  <h1>🎬 Aither Dual-Stream Producer (YouTube + Discord)</h1>
  <div class="card">
    <div class="row">
      <input id="title" placeholder="Stream title (e.g. Building AitherOS live)" />
      <input id="yt" placeholder="YouTube Live URL (optional)" />
    </div>
    <div class="row">
      <button class="green" onclick="act('start', {title: v('title'), topic: v('focus'), youtube_url: v('yt'), start_obs: true})">🔴 Go Live (+OBS)</button>
      <button class="sec" onclick="act('start', {title: v('title'), topic: v('focus'), youtube_url: v('yt'), start_obs: false})">▶️ Start HUD Only</button>
      <button class="red" onclick="act('stop', {stop_obs: true})">⏹ End Stream</button>
    </div>
  </div>
  <div class="card">
    <div class="row">
      <input id="focus" placeholder="Current focus / working on..." />
      <button onclick="act('focus', {topic: v('focus')})">Update Focus</button>
    </div>
    <div class="row">
      <button class="sec" onclick="act('privacy', {enabled: true})">🛡️ Privacy Shield ON</button>
      <button class="sec" onclick="act('privacy', {enabled: false})">✅ Privacy Shield OFF</button>
      <button class="sec" onclick="act('sprint', {minutes: 25, label: 'Focus Sprint'})">🍅 25m Sprint</button>
      <button class="sec" onclick="act('sprint', {minutes: 45, label: 'Deep Work'})">⏱️ 45m Deep Work</button>
      <button onclick="act('clip', {label: v('focus') || 'Highlight', by: 'Host'})">✂️ Clip That!</button>
    </div>
  </div>
  <div class="card">
    <div>OBS Browser Source URL: <code>http://127.0.0.1:47960/overlay</code></div>
    <pre id="out">Loading...</pre>
  </div>
<script>
const v = id => document.getElementById(id).value;
async function act(action, extra={}) {
  await fetch('/api/action', { method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({action, ...extra}) });
  refresh();
}
async function refresh() {
  const r = await fetch('/api/state');
  document.getElementById('out').textContent = JSON.stringify(await r.json(), null, 2);
}
refresh(); setInterval(refresh, 2000);
</script>
</body>
</html>
"""


def _poll_awdiscord_dj(container: str = "") -> dict[str, Any] | None:
    """Best-effort read of Aither's live Voice DJ Now Playing state."""
    container = (container or os.getenv("AWSTREAM_DISCORD_CONTAINER") or "awdiscord").strip()
    url = (os.getenv("AWDISCORD_INBOX_URL") or "").strip().rstrip("/")
    token = (os.getenv("AWDISCORD_INBOX_TOKEN") or "").strip()
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", container):
        return None
    try:
        if not url:
            ip = subprocess.check_output(
                ["podman", "inspect", container, "--format",
                 "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}"],
                timeout=3, stderr=subprocess.DEVNULL,
            ).decode().strip()
            if ip:
                url = f"http://{ip}:8371"
        if url and not token:
            token = subprocess.check_output(
                ["podman", "exec", container, "printenv", "AWDISCORD_INBOX_TOKEN"],
                timeout=3, stderr=subprocess.DEVNULL,
            ).decode().strip()
        if not (url and token) or not url.startswith(("http://", "https://")):
            return None
        req = urllib.request.Request(
            url + "/voice/dj/status",
            headers={"Authorization": "Bearer " + token},
        )
        with urllib.request.urlopen(req, timeout=3) as resp:
            doc = json.loads(resp.read().decode("utf-8") or "{}")
        for g in (doc.get("guilds") or {}).values():
            cur = g.get("current")
            if cur:
                return {**cur, "paused": bool(g.get("paused"))}
        return {}
    except Exception:  # noqa: BLE001
        return None


class _HudServer(ThreadingHTTPServer):
    def __init__(self, server_address, handler_cls, stop_event: threading.Event) -> None:
        self._stop_event = stop_event
        super().__init__(server_address, handler_cls)

    def server_close(self) -> None:
        self._stop_event.set()
        super().server_close()


def create_hud_server(
    host: str = "127.0.0.1",
    port: int = DEFAULT_HUD_PORT,
    store: StreamStore | None = None,
    producer: StreamProducer | None = None,
    poll_dj: bool = True,
    token: str = "",
) -> ThreadingHTTPServer:
    """Create the Stream HUD HTTP server (serves ``/overlay``, ``/control``, ``/api/*``)."""
    st = store or (producer.store if producer is not None else StreamStore())
    prod = producer or StreamProducer(store=st)
    auth_token = (token or os.getenv("AWSTREAM_HUD_TOKEN") or "").strip()
    stop_event = threading.Event()

    if poll_dj:
        def _dj_loop() -> None:
            while not stop_event.is_set():
                info = _poll_awdiscord_dj()
                if info is not None:
                    st.set_now_playing(info)
                stop_event.wait(3.0)

        threading.Thread(target=_dj_loop, name="awstream-dj-poll", daemon=True).start()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _send(self, code: int, body: bytes, ctype: str) -> None:
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _authorized(self) -> bool:
            if not auth_token:
                return True
            hdr = (self.headers.get("Authorization") or "").strip()
            candidate = hdr[7:].strip() if hdr.lower().startswith("bearer ") else ""
            if not candidate:
                candidate = (self.headers.get("X-AWStream-Token") or "").strip()
            return bool(candidate) and hmac.compare_digest(candidate, auth_token)

        def do_GET(self):
            path = self.path.split("?", 1)[0]
            if path in ("/", "/overlay"):
                self._send(200, _OVERLAY_HTML.encode("utf-8"), "text/html; charset=utf-8")
            elif path == "/control":
                self._send(200, _CONTROL_HTML.encode("utf-8"), "text/html; charset=utf-8")
            elif path == "/api/state":
                data = json.dumps(st.get().to_dict()).encode("utf-8")
                self._send(200, data, "application/json")
            elif path == "/health":
                self._send(200, b'{"ok":true}', "application/json")
            else:
                self._send(404, b'{"error":"not found"}', "application/json")

        def do_POST(self):
            path = self.path.split("?", 1)[0]
            if path != "/api/action":
                self._send(404, b'{"error":"not found"}', "application/json")
                return
            if not self._authorized():
                self._send(401, b'{"error":"unauthorized"}', "application/json")
                return
            try:
                n = int(self.headers.get("Content-Length", "0"))
            except ValueError:
                self._send(400, b'{"error":"invalid Content-Length"}', "application/json")
                return
            if n < 0:
                self._send(400, b'{"error":"invalid Content-Length"}', "application/json")
                return
            if n > 65536:
                self._send(413, b'{"error":"payload too large"}', "application/json")
                return
            raw = self.rfile.read(n) if n else b""
            try:
                body = json.loads(raw or b"{}")
                if not isinstance(body, dict):
                    raise ValueError("JSON body must be an object")
                action = str(body.get("action") or "").strip().lower()
                if action == "start":
                    out = prod.start(
                        str(body.get("title") or "Working Live with Aither"),
                        topic=str(body.get("topic") or ""),
                        youtube_url=str(body.get("youtube_url") or ""),
                        host_name=str(body.get("host_name") or "David"),
                        start_obs=bool(body.get("start_obs", False)),
                        record_local=bool(body.get("record_local", False)),
                    )
                elif action == "stop":
                    out = prod.stop(stop_obs=bool(body.get("stop_obs", False)))
                elif action == "focus":
                    out = prod.set_focus(str(body.get("topic") or "")).to_dict()
                elif action == "sprint":
                    out = prod.start_sprint(
                        float(body.get("minutes") or 25),
                        label=str(body.get("label") or "Focus Sprint"),
                    ).to_dict()
                elif action == "clip":
                    out = prod.clip(
                        label=str(body.get("label") or "Highlight"),
                        by=str(body.get("by") or ""),
                    )
                elif action == "privacy":
                    out = prod.set_privacy(
                        bool(body.get("enabled", True)),
                        message=str(body.get("message") or ""),
                    )
                elif action == "scene":
                    out = prod.set_scene(str(body.get("scene") or ""))
                elif action == "chat":
                    out = st.push_chat(
                        str(body.get("author") or "viewer"),
                        str(body.get("text") or ""),
                        platform=str(body.get("platform") or "discord"),
                    )
                else:
                    raise ValueError("unknown action: " + action)
                self._send(200, json.dumps(out).encode("utf-8"), "application/json")
            except Exception as exc:  # noqa: BLE001
                err = json.dumps({"error": str(exc)[:200]}).encode("utf-8")
                self._send(400, err, "application/json")

    return _HudServer((host, int(port)), Handler, stop_event)
