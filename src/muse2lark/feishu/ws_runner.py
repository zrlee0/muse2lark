"""Standalone Feishu WS long-connection runner (one process per bot).

lark-oapi's ws client captures a module-global event loop at import time,
so it cannot share a process with the main asyncio server. This runner
imports the SDK in its own process, connects, and forwards events to the
main service over loopback HTTP:

  POST /internal/ws-event {"bot_id", "kind": "message"|"card", "event"}

Card callbacks wait for the service's toast response (Feishu requires a
synchronous answer). Credentials are read from the service DB by bot id;
the API key comes from <data_dir>/api_key.txt. Nothing secret is printed.
"""
from __future__ import annotations

import argparse
import http.client
import json
import logging
import sqlite3
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from .bots import _ws_domain

log = logging.getLogger("muse2lark.ws_runner")


def _enable_env_proxy_for_ws() -> None:
    """Route the WS connection through HTTPS_PROXY when one is configured.

    lark-oapi forces proxy=None (direct connect). In sandboxed networks
    where direct TCP is intercepted, direct wss fails with SSL errors;
    honoring the standard proxy env vars fixes that and is a no-op in
    normal networks without a proxy.
    """
    import os

    # Env proxy first: sandbox proxy credentials are per-session, and
    # this process inherits the service session's (valid) credentials.
    proxy = os.environ.get("HTTPS_PROXY") or os.environ.get("https_proxy") or ""
    if not proxy:
        proxy_file = os.environ.get("MUSE2LARK_PROXY_FILE", "")
        if proxy_file:
            try:
                proxy = Path(proxy_file).read_text(encoding="utf-8").strip()
            except OSError:
                proxy = ""
    if not proxy:
        return
    try:
        import lark_oapi.ws.client as ws_client_mod

        original = ws_client_mod._ws_connect_kwargs

        def patched(connection_headers=None):
            kwargs = original(connection_headers)
            kwargs["proxy"] = proxy
            return kwargs

        ws_client_mod._ws_connect_kwargs = patched
        log.info("ws proxy enabled from environment")
    except Exception:
        log.exception("failed to enable ws proxy; continuing direct")


def _load_bot(data_dir: Path, bot_id: str) -> dict:
    conn = sqlite3.connect(f"file:{data_dir / 'muse2lark.sqlite3'}?mode=ro",
                           uri=True, timeout=5)
    conn.row_factory = sqlite3.Row
    row = conn.execute("SELECT * FROM bots WHERE id=?", (bot_id,)).fetchone()
    conn.close()
    if row is None:
        raise SystemExit(f"bot {bot_id} not found")
    return dict(row)


def _post(base: str, api_key: str, payload: dict, timeout: float) -> dict:
    host_port = base.replace("http://", "").replace("https://", "")
    host, _, port = host_port.partition(":")
    conn = http.client.HTTPConnection(host, int(port or "80"), timeout=timeout)
    conn.request("POST", "/internal/ws-event", body=json.dumps(payload),
                 headers={"Content-Type": "application/json",
                          "Authorization": f"Bearer {api_key}"})
    resp = conn.getresponse()
    data = resp.read().decode("utf-8", "replace")
    conn.close()
    if resp.status != 200:
        log.warning("ws-event forward failed: HTTP %s", resp.status)
        return {}
    try:
        return json.loads(data) if data else {}
    except json.JSONDecodeError:
        return {}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bot-id", required=True)
    ap.add_argument("--data-dir", required=True)
    ap.add_argument("--base-url", default="http://127.0.0.1:18610")
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    data_dir = Path(args.data_dir)
    bot = _load_bot(data_dir, args.bot_id)
    api_key = (data_dir / "api_key.txt").read_text(encoding="utf-8").strip()
    if not bot.get("app_id") or not bot.get("app_secret"):
        log.error("bot %s missing credentials", args.bot_id)
        return 2

    import lark_oapi as lark
    from lark_oapi.api.im.v1 import P2ImMessageReceiveV1
    from lark_oapi.event.callback.model.p2_card_action_trigger import (
        CallBackToast, P2CardActionTrigger, P2CardActionTriggerResponse)
    from lark_oapi.ws import Client as WSClient

    pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix="ws-fwd")

    def on_message(data: P2ImMessageReceiveV1):
        event = json.loads(lark.JSON.marshal(data.event))
        pool.submit(_post, args.base_url, api_key,
                    {"bot_id": args.bot_id, "kind": "message", "event": event}, 30)

    def on_card(data: P2CardActionTrigger) -> P2CardActionTriggerResponse:
        payload = json.loads(lark.JSON.marshal(data.event))
        result = _post(args.base_url, api_key,
                       {"bot_id": args.bot_id, "kind": "card", "event": payload}, 2.5)
        toast = (result or {}).get("toast") or {"type": "info", "content": "处理中…"}
        resp = P2CardActionTriggerResponse()
        cb_toast = CallBackToast()
        cb_toast.type = toast.get("type", "info")
        cb_toast.content = toast.get("content", "")
        resp.toast = cb_toast
        return resp

    _enable_env_proxy_for_ws()

    handler = (lark.EventDispatcherHandler.builder("", "")
               .register_p2_im_message_receive_v1(on_message)
               .register_p2_card_action_trigger(on_card)
               .build())
    ws = WSClient(bot["app_id"], bot["app_secret"], event_handler=handler,
                  domain=_ws_domain(lark, bot.get("brand", "feishu")),
                  log_level=lark.LogLevel.INFO)
    log.info("ws runner starting for bot %s (app %s)", args.bot_id, bot["app_id"])
    ws.start()
    return 0


if __name__ == "__main__":
    sys.exit(main())
