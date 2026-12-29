# awstream — Dual-Stream Producer for YouTube Live + Discord

Stdlib-only Aither World brick (`awstream`) that lets Aither and `awdk` agents set up, produce, and co-host live working/coding streams simultaneously on **YouTube Live (via OBS Studio)** and **Discord Voice**.

## What it does
- **OBS WebSocket v5 client** (`awstream.obs`) — zero external dependencies; auto-discovers OBS config on Windows, switches scenes, starts/stops YouTube RTMP streams, configures YouTube stream key safely, and triggers instant **Privacy Shield / BRB**.
- **Transparent 1920x1080 Browser Source HUD** (`awstream.hud`) — serves `http://127.0.0.1:47960/overlay` (matching `Aither_Live.json`'s `Aither Overlay` source) showing live status, current focus task, Pomodoro sprint timer, Aither DJ Now Playing + progress bar, highlight clip toasts, and full-screen Privacy Shield.
- **Producer state & recap** (`awstream.state`) — tracks focus changes, `"clip that!"` highlight timestamps, sprints, and renders a clean post-stream recap for Discord.
- **YouTube Live helper** (`awstream.youtube`) — validates YouTube Live URLs, polls optional YouTube Live Chat when an API key is configured, and guides RTMP setup.

## Quick start
```bash
awstream doctor
awstream setup
awstream hud --port 47960
awstream start "Building AitherOS live" --topic "Voice DJ + awstream" --youtube "https://youtube.com/live/..."
```
