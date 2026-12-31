"""CLI entrypoint for ``awstream`` (setup, doctor, hud, dual-stream controls)."""
from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
import threading
import urllib.request
from pathlib import Path

from awstream.hud import DEFAULT_HUD_PORT, create_hud_server
from awstream.obs import OBSError
from awstream.producer import StreamProducer
from awstream.state import StreamStore


def _self_test() -> int:
    with tempfile.TemporaryDirectory(prefix="awstream-selftest-") as td:
        prod = StreamProducer(store=StreamStore(Path(td) / "state.json"))
        prod.set_focus("Self-test stream")
        prod.clip("test highlight", by="selftest")
        srv = create_hud_server(host="127.0.0.1", port=0, producer=prod, poll_dj=False)
        port = srv.server_address[1]
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=3) as r:
                assert json.loads(r.read().decode())["ok"] is True
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/overlay", timeout=3) as r:
                html = r.read().decode()
                assert "<!doctype html>" in html.lower() or "<html" in html.lower()
        finally:
            srv.shutdown()
            srv.server_close()
    print(json.dumps({"self_test": "PASS", "hud": "ok", "state": "ok"}, indent=2))
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(
        prog="awstream",
        description="Dual-stream producer for YouTube Live (OBS) + Discord",
    )
    ap.add_argument("--self-test", action="store_true", help="Run offline HUD + state self-test")
    sub = ap.add_subparsers(dest="cmd", required=False)

    sub.add_parser("doctor", help="Check OBS WebSocket, YouTube RTMPS, and Stream HUD readiness")

    p_setup = sub.add_parser("setup", help="Configure OBS work scenes, HUD browser source, and YouTube RTMPS")
    p_setup.add_argument("--hud-port", type=int, default=DEFAULT_HUD_PORT)
    p_setup.add_argument("--youtube-key", default="", help="YouTube Live stream key (never printed)")

    p_hud = sub.add_parser("hud", help="Run the 1920x1080 transparent Stream HUD + Producer Control server")
    p_hud.add_argument("--host", default=os.getenv("AWSTREAM_HUD_HOST", "127.0.0.1"))
    p_hud.add_argument("--port", type=int, default=DEFAULT_HUD_PORT)
    p_hud.add_argument("--no-dj-poll", action="store_true")

    p_start = sub.add_parser("start", help="Start a dual-stream session")
    p_start.add_argument("title", nargs="?", default="Working Live with Aither")
    p_start.add_argument("--topic", default="")
    p_start.add_argument("--youtube", default="")
    p_start.add_argument("--obs", action="store_true", help="Also trigger OBS StartStream")
    p_start.add_argument("--record", action="store_true", help="Also start local OBS recording")

    p_stop = sub.add_parser("stop", help="Stop the stream and print the recap")
    p_stop.add_argument("--keep-obs", action="store_true")

    p_focus = sub.add_parser("focus", help="Update the 'Working On' task on the stream HUD")
    p_focus.add_argument("topic")

    p_sprint = sub.add_parser("sprint", help="Start a Pomodoro/focus sprint countdown on the HUD")
    p_sprint.add_argument("minutes", type=float, nargs="?", default=25.0)
    p_sprint.add_argument("--label", default="Focus Sprint")

    p_clip = sub.add_parser("clip", help="Mark a highlight timestamp")
    p_clip.add_argument("label", nargs="?", default="Highlight")
    p_clip.add_argument("--by", default="Host")

    p_priv = sub.add_parser("privacy", help="Toggle Privacy Shield / BRB screen")
    p_priv.add_argument("state", choices=["on", "off"])
    p_priv.add_argument("--message", default="")

    p_scene = sub.add_parser("scene", help="Switch OBS program scene")
    p_scene.add_argument("name")

    sub.add_parser("status", help="Show current stream session JSON")

    args = ap.parse_args(argv)
    if args.self_test:
        return _self_test()
    if not args.cmd:
        ap.print_help()
        return 0
    prod = StreamProducer()

    if args.cmd == "doctor":
        doc = prod.doctor()
        for c in doc["checks"]:
            mark = "OK  " if c["ok"] else "WARN"
            print(f"[{mark}] {c['name']}: {c['detail']}")
        return 0 if doc["ready"] else 1

    if args.cmd == "setup":
        try:
            res = prod.setup(hud_port=args.hud_port, youtube_key=args.youtube_key)
        except OBSError as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 1
        print(json.dumps(res, indent=2))
        return 0

    if args.cmd == "hud":
        srv = create_hud_server(
            host=args.host, port=args.port, producer=prod, poll_dj=not args.no_dj_poll,
        )
        print(
            f"Aither Stream HUD live:\n"
            f"  OBS Overlay: http://127.0.0.1:{args.port}/overlay\n"
            f"  Control UI : http://127.0.0.1:{args.port}/control",
            flush=True,
        )
        try:
            srv.serve_forever()
        except KeyboardInterrupt:
            pass
        return 0

    if args.cmd == "start":
        res = prod.start(
            args.title, topic=args.topic, youtube_url=args.youtube,
            start_obs=args.obs, record_local=args.record,
        )
        print(json.dumps(res, indent=2))
        return 0

    if args.cmd == "stop":
        res = prod.stop(stop_obs=not args.keep_obs)
        print(res["recap"])
        return 0

    if args.cmd == "focus":
        print(json.dumps(prod.set_focus(args.topic).to_dict(), indent=2))
        return 0

    if args.cmd == "sprint":
        print(json.dumps(prod.start_sprint(args.minutes, label=args.label).to_dict(), indent=2))
        return 0

    if args.cmd == "clip":
        print(json.dumps(prod.clip(args.label, by=args.by), indent=2))
        return 0

    if args.cmd == "privacy":
        print(json.dumps(prod.set_privacy(args.state == "on", message=args.message), indent=2))
        return 0

    if args.cmd == "scene":
        res = prod.set_scene(args.name)
        print(json.dumps(res, indent=2))
        return 0 if res["ok"] else 1

    if args.cmd == "status":
        print(json.dumps(prod.status(), indent=2))
        return 0

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
