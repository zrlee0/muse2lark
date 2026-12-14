#!/usr/bin/env python3
"""muse2lark hot-standby watcher.

Polls the muse2lark SQLite DB for the oldest pending mail-bridge task.
Exit codes:
  0 - task found (task_id printed on stdout)
  2 - idle timeout (no task within --idle-timeout seconds)
  3 - service health check failed (caller should restart the service)

Writes a heartbeat epoch to the heartbeat file every 5 seconds so the
main agent / cron can tell the standby is alive.
"""
import argparse
import os
import sqlite3
import sys
import time
import urllib.request
from pathlib import Path

BASE = Path(os.environ.get("MUSE2LARK_WATCH_BASE", "./data"))
DB = BASE / "muse2lark-data" / "muse2lark.sqlite3"
HEARTBEAT = BASE / "standby-heartbeat.txt"


def health_ok() -> bool:
    try:
        with urllib.request.urlopen("http://127.0.0.1:18610/healthz", timeout=3) as r:
            return r.status == 200
    except Exception:
        return False


def health_ok_retry(attempts: int = 4, gap: float = 10.0) -> bool:
    """Transient blips (warm-up, brief loop stalls) must not trigger a
    service restart; only a sustained outage counts as down."""
    for i in range(attempts):
        if health_ok():
            return True
        if i < attempts - 1:
            time.sleep(gap)
    return False


def pending_task() -> str:
    try:
        conn = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=5)
        row = conn.execute(
            "SELECT id FROM tasks WHERE kind='mail_bridge' AND status='running'"
            " ORDER BY created_at LIMIT 1"
        ).fetchone()
        conn.close()
        return row[0] if row else ""
    except Exception:
        return ""


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--idle-timeout", type=float, default=1200)
    ap.add_argument("--poll", type=float, default=0.3)
    args = ap.parse_args()

    if not health_ok_retry():
        print("service_down")
        return 3

    deadline = time.monotonic() + args.idle_timeout
    last_beat = 0.0
    health_counter = 0
    while time.monotonic() < deadline:
        tid = pending_task()
        if tid:
            print(tid)
            return 0
        now = time.monotonic()
        if now - last_beat >= 5:
            try:
                HEARTBEAT.write_text(f"{time.time():.3f}\n", encoding="utf-8")
            except Exception:
                pass
            last_beat = now
            health_counter += 1
            if health_counter % 6 == 0 and not health_ok_retry():
                print("service_down")
                return 3
        time.sleep(args.poll)
    print("idle_timeout")
    return 2


if __name__ == "__main__":
    sys.exit(main())
