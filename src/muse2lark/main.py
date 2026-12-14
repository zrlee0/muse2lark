"""CLI: serve / doctor / init. Single process: main asyncio loop +
HTTP server thread + optional per-bot Feishu WS threads."""
from __future__ import annotations

import argparse
import asyncio
import logging
import sys
import threading
import time

from .config import load_config
from .engine.mail_bridge import MailBridgeEngine
from .engine.mock_engine import MockEngine
from .engine.official_api import OfficialAPIEngine
from .feishu.bots import BotRegistry
from .security import redact_secrets
from .server.app import AppState, serve
from .session.db import DB
from .session.orchestrator import Orchestrator

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("muse2lark")


def build_engine(cfg, db):
    if cfg.engine_mode == "mail_bridge":
        return MailBridgeEngine(db, cfg.outbox_dir, cfg.muse_mail_address,
                                timeout=cfg.mail_bridge_timeout)
    if cfg.engine_mode == "official":
        return OfficialAPIEngine(cfg.engine_base_url, cfg.engine_api_key,
                                 cfg.engine_model, timeout=cfg.chat_timeout)
    return MockEngine(cfg.media_dir)


def bootstrap_bot(cfg, db) -> None:
    if cfg.feishu_app_id and cfg.feishu_app_secret:
        existing = [b for b in db.list_bots(masked=False) if b.get("app_id") == cfg.feishu_app_id]
        db.upsert_bot({
            "id": existing[0]["id"] if existing else "bot_main",
            "name": "main", "brand": cfg.feishu_brand,
            "app_id": cfg.feishu_app_id, "app_secret": cfg.feishu_app_secret,
            "allowed_users": list(cfg.feishu_allowed_users),
            "admin_users": list(cfg.feishu_admin_users),
            "allow_all": cfg.feishu_allow_all,
        })


async def _serve(cfg) -> None:
    cfg.ensure_dirs()
    db = DB(cfg.db_path)
    bootstrap_bot(cfg, db)
    engine = build_engine(cfg, db)
    orchestrator = Orchestrator(db, engine, queue_limit=cfg.queue_limit,
                                max_history_turns=cfg.max_history_turns,
                                concurrency=cfg.concurrency)
    loop = asyncio.get_running_loop()
    registry = BotRegistry(db, orchestrator, loop, media_dir=cfg.media_dir)
    state = AppState(cfg, db, orchestrator, registry)
    state.loop = loop
    server = serve(state)
    thread = threading.Thread(target=server.serve_forever, daemon=True, name="http")
    thread.start()
    info = registry.refresh()
    boot_ts = time.time()
    db.clear_stale_active_turns()
    db.fail_stale_workflow_runs()
    saved_concurrency = (db.get_botconfig(
        (db.list_bots(masked=True) or [{}])[0].get("id", ""))
        if db.list_bots(masked=True) else {}).get("concurrency")
    if saved_concurrency:
        try:
            orchestrator.set_concurrency(int(saved_concurrency))
        except (TypeError, ValueError):
            pass

    async def _card_sweeper() -> None:
        # Startup: every non-final card predates this process -> orphaned.
        for rt in list(registry.runtimes.values()):
            try:
                n = await rt.sweep_stale_cards(boot_ts)
                if n:
                    log.info("startup sweep finalized %d stale cards", n)
            except Exception:
                log.exception("startup card sweep failed")
        while True:
            await asyncio.sleep(300)
            for rt in list(registry.runtimes.values()):
                try:
                    await rt.sweep_stale_cards(time.time() - 900)
                except Exception:
                    log.exception("card sweep failed")
                try:
                    await rt.sweep_topic_summaries()
                except Exception:
                    log.exception("topic summary sweep failed")
                try:
                    await rt.sweep_doc_watches()
                except Exception:
                    log.exception("doc watch sweep failed")
            # v14 retention: idle-archive (7d, locked/attention exempt),
            # prune verbatim turns of long-archived sessions (30d),
            # media TTL cleanup.
            try:
                n = await asyncio.to_thread(db.archive_idle_sessions, 7 * 86400)
                if n:
                    log.info("archived %d idle sessions", n)
                await asyncio.to_thread(db.prune_archived_turns, 30 * 86400)
                ttl_hours = db.get_setting("media_ttl_hours", None)
                try:
                    ttl_hours = int(ttl_hours) if ttl_hours else cfg.media_ttl_hours
                except (TypeError, ValueError):
                    ttl_hours = cfg.media_ttl_hours
                cutoff = time.time() - ttl_hours * 3600
                removed = 0
                for f in cfg.media_dir.iterdir():
                    try:
                        if f.is_file() and f.stat().st_mtime < cutoff:
                            f.unlink()
                            removed += 1
                    except OSError:
                        pass
                if removed:
                    log.info("media TTL removed %d files", removed)
            except Exception:
                log.exception("retention sweep failed")

    async def _schedule_runner() -> None:
        from .session.schedules import compute_next_run
        while True:
            await asyncio.sleep(20)
            try:
                due = await asyncio.to_thread(db.due_schedules, time.time())
            except Exception:
                log.exception("schedule due check failed")
                continue
            for sched in due:
                rt = registry.runtimes.get(sched.get("bot_id", ""))
                if rt is None and registry.runtimes:
                    rt = next(iter(registry.runtimes.values()))
                if rt is None:
                    continue
                now = time.time()
                # Workday calendar: skip Sat/Sun, advance to next slot.
                if sched.get("calendar") == "workday":
                    from datetime import datetime
                    from zoneinfo import ZoneInfo
                    if datetime.fromtimestamp(now, ZoneInfo("Asia/Shanghai")).weekday() >= 5:
                        await asyncio.to_thread(
                            db.update_schedule, sched["id"],
                            next_run_at=compute_next_run(sched, now + 86400))
                        continue
                # Advance next_run first so a crash cannot double-fire.
                if sched.get("kind") == "once" and not sched.get("until_done"):
                    await asyncio.to_thread(db.update_schedule, sched["id"],
                                            enabled=0, last_run_at=now)
                else:
                    await asyncio.to_thread(
                        db.update_schedule, sched["id"],
                        next_run_at=compute_next_run(sched), last_run_at=now)
                log.info("firing schedule %s", sched["id"])
                asyncio.ensure_future(_run_and_track(rt, sched))

    async def _run_and_track(rt, sched: dict) -> None:
        """Run a schedule and apply until-done / fail-streak bookkeeping."""
        try:
            outcome = await rt.run_scheduled(sched)
        except Exception:
            log.exception("schedule %s run failed", sched["id"])
            outcome = {"status": "failed"}
        now = time.time()
        failed = outcome.get("status") == "failed"
        streak = (int(sched.get("fail_streak") or 0) + 1) if failed else 0
        await asyncio.to_thread(db.update_schedule, sched["id"], fail_streak=streak)
        if streak >= 3:
            await asyncio.to_thread(db.set_attention, sched["session_key"],
                                    f"blocked: 定时任务 {sched['id']} 连续失败 {streak} 次")
            try:
                await rt.client.send_text(
                    sched["chat_id"],
                    f"⚠️ 定时任务 {sched['id']} 已连续失败 {streak} 次，"
                    "请检查（/schedule list 查看，pause 可暂停）。",
                    reply_in_thread=sched.get("chat_type") == "group")
            except Exception:
                pass
        if sched.get("until_done"):
            deadline = float(sched.get("deadline_at") or 0)
            if outcome.get("done"):
                await asyncio.to_thread(db.update_schedule, sched["id"], enabled=0)
                try:
                    await rt.client.send_text(
                        sched["chat_id"],
                        f"✅ 定时任务 {sched['id']} 已完成目标，自动关闭。",
                        reply_in_thread=sched.get("chat_type") == "group")
                except Exception:
                    pass
            elif deadline and now >= deadline:
                await asyncio.to_thread(db.update_schedule, sched["id"], enabled=0)
                try:
                    await rt.client.send_text(
                        sched["chat_id"],
                        f"⏰ 定时任务 {sched['id']} 已到截止时间，本轮为最后一次收尾执行，现已关闭。",
                        reply_in_thread=sched.get("chat_type") == "group")
                except Exception:
                    pass
            else:
                await asyncio.to_thread(
                    db.update_schedule, sched["id"], enabled=1,
                    next_run_at=now + int(sched.get("retry_every_s") or 86400))

    asyncio.ensure_future(_card_sweeper())
    asyncio.ensure_future(_schedule_runner())
    log.info("muse2lark listening on http://%s:%s engine=%s bots=%s ws=%s",
             cfg.host, cfg.port, engine.engine_id, info["bots"], info["ws_started"])
    log.info("API key stored at %s (0600); open the web console and log in with it.",
             cfg.data_dir / "api_key.txt")
    try:
        while True:
            await asyncio.sleep(3600)
    except (KeyboardInterrupt, asyncio.CancelledError):
        server.shutdown()


def cmd_doctor(cfg) -> int:
    cfg.ensure_dirs()
    db = DB(cfg.db_path)
    checks = []
    checks.append(("python", sys.version.split()[0]))
    try:
        import lark_oapi  # noqa
        checks.append(("lark-oapi", "installed (live WS available)"))
    except ImportError:
        checks.append(("lark-oapi", "NOT installed -> offline/simulated mode; pip install 'muse2lark[feishu]'"))
    checks.append(("engine_mode", cfg.engine_mode))
    checks.append(("db", str(cfg.db_path)))
    checks.append(("bots", str(len(db.list_bots()))))
    checks.append(("feishu_bootstrap", "set" if cfg.feishu_app_id else "not set (add via web console or FEISHU_APP_ID)"))
    checks.append(("bind", f"{cfg.host}:{cfg.port}"))
    for name, value in checks:
        print(f"{name}: {redact_secrets(str(value))}")
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="muse2lark")
    parser.add_argument("command", nargs="?", default="serve", choices=["serve", "doctor", "init"])
    parser.add_argument("--env", default=None)
    parser.add_argument("--host", default=None)
    parser.add_argument("--port", type=int, default=None)
    parser.add_argument("--data-dir", default=None)
    args = parser.parse_args(argv)
    cfg = load_config(args.env)
    if args.host:
        cfg.host = args.host
    if args.port:
        cfg.port = args.port
    if args.data_dir:
        from pathlib import Path
        cfg.data_dir = Path(args.data_dir)
    if args.command == "doctor":
        return cmd_doctor(cfg)
    if args.command == "init":
        cfg.ensure_dirs()
        DB(cfg.db_path)
        print(f"initialized data dir {cfg.data_dir}; api key file {cfg.data_dir / 'api_key.txt'}")
        return 0
    asyncio.run(_serve(cfg))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
