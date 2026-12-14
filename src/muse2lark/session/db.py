"""SQLite storage: bots, sessions, turns, dedupe, tasks, settings.

WAL mode, busy_timeout, 0o600 file. All sync access from async code must go
through asyncio.to_thread (the orchestrator/server do this).
"""
from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
import uuid
from pathlib import Path

from ..security import mask_secret, redact_secrets

SCHEMA = """
CREATE TABLE IF NOT EXISTS bots (
  id TEXT PRIMARY KEY, name TEXT, brand TEXT DEFAULT 'feishu',
  app_id TEXT, app_secret TEXT, bot_open_id TEXT DEFAULT '',
  enabled INTEGER DEFAULT 1, default_mode TEXT DEFAULT 'auto',
  reply_in_thread INTEGER DEFAULT 1, topic_follow_without_at INTEGER DEFAULT 1,
  cardkit_enabled INTEGER DEFAULT 1,
  allowed_users_json TEXT DEFAULT '[]', admin_users_json TEXT DEFAULT '[]',
  allow_all INTEGER DEFAULT 0,
  created_at REAL, updated_at REAL
);
CREATE TABLE IF NOT EXISTS sessions (
  session_key TEXT PRIMARY KEY, bot_id TEXT, chat_id TEXT, chat_type TEXT,
  anchor_id TEXT, mode TEXT DEFAULT 'auto', aspect_ratio TEXT DEFAULT '1:1',
  video_duration INTEGER DEFAULT 6, engine_id TEXT DEFAULT '',
  active_turn_id TEXT DEFAULT '', title TEXT DEFAULT '',
  created_at REAL, updated_at REAL
);
CREATE TABLE IF NOT EXISTS turns (
  id TEXT PRIMARY KEY, session_key TEXT, turn_index INTEGER,
  user_open_id TEXT, role TEXT, content TEXT,
  attachments_json TEXT DEFAULT '[]', media_outputs_json TEXT DEFAULT '[]',
  mode TEXT, engine_id TEXT DEFAULT '', status TEXT, created_at REAL
);
CREATE TABLE IF NOT EXISTS seen_messages (
  bot_id TEXT, message_id TEXT, created_at REAL,
  PRIMARY KEY (bot_id, message_id)
);
CREATE TABLE IF NOT EXISTS tasks (
  id TEXT PRIMARY KEY, source TEXT, kind TEXT, status TEXT, progress TEXT DEFAULT '',
  prompt TEXT, engine_id TEXT DEFAULT '', session_key TEXT DEFAULT '',
  result_json TEXT DEFAULT '', error TEXT DEFAULT '',
  queue_elapsed REAL DEFAULT 0, elapsed REAL DEFAULT 0,
  steps_json TEXT DEFAULT '', ask_json TEXT DEFAULT '',
  created_at REAL, updated_at REAL
);
CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value_json TEXT);
CREATE TABLE IF NOT EXISTS cards (
  turn_id TEXT PRIMARY KEY, bot_id TEXT, session_key TEXT, chat_id TEXT,
  chat_type TEXT DEFAULT 'p2p', anchor_id TEXT DEFAULT '',
  user_open_id TEXT DEFAULT '', question TEXT DEFAULT '',
  message_id TEXT DEFAULT '', card_id TEXT DEFAULT '', mode TEXT DEFAULT '',
  sequence INTEGER DEFAULT 0, state TEXT DEFAULT 'connecting',
  created_at REAL, updated_at REAL
);
CREATE TABLE IF NOT EXISTS feedback (
  id INTEGER PRIMARY KEY AUTOINCREMENT, session_key TEXT, turn_id TEXT,
  user_open_id TEXT, value TEXT, created_at REAL
);
CREATE TABLE IF NOT EXISTS steers (
  id TEXT PRIMARY KEY, session_key TEXT, text TEXT, created_at REAL,
  consumed_task_id TEXT DEFAULT ''
);
CREATE TABLE IF NOT EXISTS schedules (
  id TEXT PRIMARY KEY, bot_id TEXT, session_key TEXT, chat_id TEXT,
  chat_type TEXT DEFAULT 'p2p', anchor_id TEXT DEFAULT '',
  user_open_id TEXT DEFAULT '', kind TEXT, time_hhmm TEXT DEFAULT '',
  weekday INTEGER DEFAULT -1, interval_sec INTEGER DEFAULT 0,
  prompt TEXT, enabled INTEGER DEFAULT 1,
  next_run_at REAL, last_run_at REAL DEFAULT 0, created_at REAL
);
CREATE TABLE IF NOT EXISTS chat_settings (
  bot_id TEXT, chat_id TEXT, mention_mode TEXT DEFAULT '',
  reply_mode TEXT DEFAULT '', role_prompt TEXT DEFAULT '',
  updated_at REAL, PRIMARY KEY (bot_id, chat_id)
);
CREATE TABLE IF NOT EXISTS webhooks (
  id TEXT PRIMARY KEY, token TEXT UNIQUE, bot_id TEXT, session_key TEXT,
  chat_id TEXT, chat_type TEXT DEFAULT 'p2p', anchor_id TEXT DEFAULT '',
  user_open_id TEXT DEFAULT '', label TEXT DEFAULT '',
  created_at REAL, last_used_at REAL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS presets (
  id TEXT PRIMARY KEY, bot_id TEXT, chat_id TEXT, name TEXT,
  mention_mode TEXT DEFAULT '', reply_mode TEXT DEFAULT '',
  role_prompt TEXT DEFAULT '', created_at REAL, updated_at REAL,
  UNIQUE (bot_id, chat_id, name)
);
-- v16 (botmux remainder): decision board, grants, role profiles, memory,
-- tags, background context, workflows, doc watches, user OAuth tokens.
CREATE TABLE IF NOT EXISTS board_entries (
  id TEXT PRIMARY KEY, bot_id TEXT, chat_id TEXT, title TEXT,
  detail TEXT DEFAULT '', status TEXT DEFAULT 'pending',
  attachment TEXT DEFAULT '', created_by TEXT DEFAULT '',
  created_at REAL, updated_at REAL
);
CREATE TABLE IF NOT EXISTS board_history (
  id INTEGER PRIMARY KEY AUTOINCREMENT, entry_id TEXT, action TEXT,
  detail TEXT DEFAULT '', actor TEXT DEFAULT '', created_at REAL
);
CREATE TABLE IF NOT EXISTS grants (
  id TEXT PRIMARY KEY, bot_id TEXT, user_open_id TEXT,
  quota INTEGER DEFAULT -1, used INTEGER DEFAULT 0,
  expires_at REAL DEFAULT 0, granted_by TEXT DEFAULT '',
  revoked INTEGER DEFAULT 0, created_at REAL
);
CREATE TABLE IF NOT EXISTS role_profiles (
  id TEXT PRIMARY KEY, bot_id TEXT, name TEXT, role_prompt TEXT DEFAULT '',
  caps TEXT DEFAULT '', created_at REAL, UNIQUE (bot_id, name)
);
CREATE TABLE IF NOT EXISTS memory_notes (
  id INTEGER PRIMARY KEY AUTOINCREMENT, session_key TEXT, chat_id TEXT,
  text TEXT, source TEXT DEFAULT '', created_at REAL
);
CREATE TABLE IF NOT EXISTS session_tags (
  session_key TEXT, tag TEXT, PRIMARY KEY (session_key, tag)
);
CREATE TABLE IF NOT EXISTS background_msgs (
  id INTEGER PRIMARY KEY AUTOINCREMENT, bot_id TEXT, chat_id TEXT,
  sender_open_id TEXT, text TEXT, created_at REAL
);
CREATE TABLE IF NOT EXISTS workflows (
  id TEXT PRIMARY KEY, bot_id TEXT, chat_id TEXT, name TEXT,
  spec_json TEXT, created_at REAL, UNIQUE (bot_id, chat_id, name)
);
CREATE TABLE IF NOT EXISTS workflow_runs (
  id TEXT PRIMARY KEY, workflow_id TEXT, session_key TEXT, chat_id TEXT,
  status TEXT DEFAULT 'running', created_at REAL, updated_at REAL
);
CREATE TABLE IF NOT EXISTS workflow_steps (
  id TEXT PRIMARY KEY, run_id TEXT, step_key TEXT, prompt TEXT,
  needs_json TEXT DEFAULT '[]', status TEXT DEFAULT 'pending',
  task_id TEXT DEFAULT '', output TEXT DEFAULT '',
  created_at REAL, updated_at REAL
);
CREATE TABLE IF NOT EXISTS doc_watches (
  id TEXT PRIMARY KEY, bot_id TEXT, chat_id TEXT, session_key TEXT,
  doc_token TEXT, doc_type TEXT DEFAULT 'docx', title TEXT DEFAULT '',
  last_comment_id TEXT DEFAULT '', enabled INTEGER DEFAULT 1,
  created_at REAL
);
CREATE TABLE IF NOT EXISTS user_tokens (
  user_open_id TEXT PRIMARY KEY, access_token TEXT DEFAULT '',
  refresh_token TEXT DEFAULT '', expires_at REAL DEFAULT 0,
  scope TEXT DEFAULT '', updated_at REAL
);
"""


def _now() -> float:
    return time.time()


def _jsonable(items):
    """Strip raw payloads (downloaded bytes) before JSON persistence.

    Attachment dicts carry a "data" bytes field for the engine; dumping
    them raw raised TypeError and killed the whole turn (2026-12-07).
    """
    out = []
    for it in items:
        if isinstance(it, dict):
            out.append({k: v for k, v in it.items()
                        if k != "data" and isinstance(v, (str, int, float, bool))})
        else:
            out.append(str(it))
    return out


class DB:
    def __init__(self, path: Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(str(self.path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA busy_timeout=5000")
            self._conn.executescript(SCHEMA)
            # Idempotent column migrations for pre-existing databases.
            cols = {r[1] for r in self._conn.execute("PRAGMA table_info(tasks)")}
            for col in ("steps_json", "ask_json", "steer_json"):
                if col not in cols:
                    self._conn.execute(
                        f"ALTER TABLE tasks ADD COLUMN {col} TEXT DEFAULT ''")
            card_cols = {r[1] for r in self._conn.execute("PRAGMA table_info(cards)")}
            for col in ("final_text", "timings_json"):
                if col not in card_cols:
                    self._conn.execute(
                        f"ALTER TABLE cards ADD COLUMN {col} TEXT DEFAULT ''")
            sess_cols = {r[1] for r in self._conn.execute("PRAGMA table_info(sessions)")}
            if "summary" not in sess_cols:
                self._conn.execute(
                    "ALTER TABLE sessions ADD COLUMN summary TEXT DEFAULT ''")
            if "topic_summary_at" not in sess_cols:
                self._conn.execute(
                    "ALTER TABLE sessions ADD COLUMN topic_summary_at REAL DEFAULT 0")
            # v14 (botmux parity): lifecycle, attention, quote, schedule extras
            for col, ddl in (("archived_at", "REAL DEFAULT 0"),
                             ("locked", "INTEGER DEFAULT 0"),
                             ("attention", "TEXT DEFAULT ''"),
                             ("pending_quote", "TEXT DEFAULT ''")):
                if col not in sess_cols:
                    self._conn.execute(
                        f"ALTER TABLE sessions ADD COLUMN {col} {ddl}")
            sched_cols = {r[1] for r in self._conn.execute("PRAGMA table_info(schedules)")}
            for col, ddl in (("cron_expr", "TEXT DEFAULT ''"),
                             ("calendar", "TEXT DEFAULT ''"),
                             ("silent", "INTEGER DEFAULT 0"),
                             ("until_done", "INTEGER DEFAULT 0"),
                             ("deadline_at", "REAL DEFAULT 0"),
                             ("retry_every_s", "INTEGER DEFAULT 86400"),
                             ("fail_streak", "INTEGER DEFAULT 0"),
                             ("trigger_keyword", "TEXT DEFAULT ''"),
                             # v16: landing target, completion notify,
                             # trigger-from-sender
                             ("target_mode", "TEXT DEFAULT ''"),
                             ("notify", "INTEGER DEFAULT 0"),
                             ("trigger_from", "TEXT DEFAULT ''")):
                if col not in sched_cols:
                    self._conn.execute(
                        f"ALTER TABLE schedules ADD COLUMN {col} {ddl}")
            # v16 columns: chat display/ownership, session fork/suspend/
            # pending-ask/rewind backup, turn archival, task linkage.
            chat_cols = {r[1] for r in self._conn.execute("PRAGMA table_info(chat_settings)")}
            for col, ddl in (("cot", "INTEGER DEFAULT 1"),
                             ("card_mode", "TEXT DEFAULT ''"),
                             ("lang", "TEXT DEFAULT ''"),
                             ("owner_open_id", "TEXT DEFAULT ''"),
                             ("manager_open_id", "TEXT DEFAULT ''"),
                             ("context_sharing", "INTEGER DEFAULT 0"),
                             ("role_caps", "TEXT DEFAULT ''")):
                if col not in chat_cols:
                    self._conn.execute(
                        f"ALTER TABLE chat_settings ADD COLUMN {col} {ddl}")
            for col, ddl in (("forked_from", "TEXT DEFAULT ''"),
                             ("suspended", "INTEGER DEFAULT 0"),
                             ("pending_ask_json", "TEXT DEFAULT ''"),
                             ("rewind_backup", "TEXT DEFAULT ''")):
                if col not in sess_cols:
                    self._conn.execute(
                        f"ALTER TABLE sessions ADD COLUMN {col} {ddl}")
            turn_cols = {r[1] for r in self._conn.execute("PRAGMA table_info(turns)")}
            if "archived" not in turn_cols:
                self._conn.execute(
                    "ALTER TABLE turns ADD COLUMN archived INTEGER DEFAULT 0")
            for col in ("schedule_id", "workflow_run_id", "workflow_step"):
                if col not in cols:
                    self._conn.execute(
                        f"ALTER TABLE tasks ADD COLUMN {col} TEXT DEFAULT ''")
            self._conn.commit()
        try:
            os.chmod(self.path, 0o600)
        except OSError:
            pass

    # -- bots ---------------------------------------------------------------
    def upsert_bot(self, bot: dict) -> dict:
        now = _now()
        bot_id = bot.get("id") or ("bot_" + uuid.uuid4().hex[:12])
        with self._lock:
            cur = self._conn.execute("SELECT id FROM bots WHERE id=?", (bot_id,))
            exists = cur.fetchone() is not None
            vals = dict(
                name=bot.get("name", ""), brand=bot.get("brand", "feishu"),
                app_id=bot.get("app_id", ""), app_secret=bot.get("app_secret", ""),
                bot_open_id=bot.get("bot_open_id", ""),
                enabled=1 if bot.get("enabled", True) else 0,
                default_mode=bot.get("default_mode", "auto"),
                reply_in_thread=1 if bot.get("reply_in_thread", True) else 0,
                topic_follow_without_at=1 if bot.get("topic_follow_without_at", True) else 0,
                cardkit_enabled=1 if bot.get("cardkit_enabled", True) else 0,
                allowed_users_json=json.dumps(bot.get("allowed_users", [])),
                admin_users_json=json.dumps(bot.get("admin_users", [])),
                allow_all=1 if bot.get("allow_all", False) else 0,
            )
            if exists:
                sets = ", ".join(f"{k}=?" for k in vals)
                self._conn.execute(
                    f"UPDATE bots SET {sets}, updated_at=? WHERE id=?",
                    (*vals.values(), now, bot_id))
            else:
                cols = ", ".join(vals)
                ph = ", ".join("?" for _ in vals)
                self._conn.execute(
                    f"INSERT INTO bots (id, {cols}, created_at, updated_at) VALUES (?, {ph}, ?, ?)",
                    (bot_id, *vals.values(), now, now))
            self._conn.commit()
        return self.get_bot(bot_id, masked=True)

    def get_bot(self, bot_id: str, *, masked: bool = False) -> dict | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM bots WHERE id=?", (bot_id,)).fetchone()
        return self._bot_row(row, masked) if row else None

    def list_bots(self, *, masked: bool = True) -> list[dict]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM bots ORDER BY created_at").fetchall()
        return [self._bot_row(r, masked) for r in rows]

    @staticmethod
    def _bot_row(row, masked: bool) -> dict:
        d = dict(row)
        d["allowed_users"] = json.loads(d.pop("allowed_users_json") or "[]")
        d["admin_users"] = json.loads(d.pop("admin_users_json") or "[]")
        for k in ("enabled", "reply_in_thread", "topic_follow_without_at", "cardkit_enabled", "allow_all"):
            d[k] = bool(d[k])
        secret = d.pop("app_secret", "") or ""
        d["has_secret"] = bool(secret)
        if masked:
            d["app_secret_masked"] = mask_secret(secret)
        else:
            d["app_secret"] = secret
        return d

    def set_bot_cardkit(self, bot_id: str, enabled: bool) -> None:
        with self._lock:
            self._conn.execute("UPDATE bots SET cardkit_enabled=?, updated_at=? WHERE id=?",
                               (1 if enabled else 0, _now(), bot_id))
            self._conn.commit()

    # -- sessions / turns -----------------------------------------------------
    def ensure_session(self, session_key: str, bot_id: str, chat_id: str,
                       chat_type: str, anchor_id: str) -> dict:
        now = _now()
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO sessions (session_key, bot_id, chat_id, chat_type,"
                " anchor_id, created_at, updated_at) VALUES (?,?,?,?,?,?,?)",
                (session_key, bot_id, chat_id, chat_type, anchor_id, now, now))
            self._conn.execute("UPDATE sessions SET updated_at=? WHERE session_key=?", (now, session_key))
            self._conn.commit()
            row = self._conn.execute("SELECT * FROM sessions WHERE session_key=?", (session_key,)).fetchone()
        return dict(row)

    def update_session(self, session_key: str, **fields) -> None:
        allowed = {"mode", "aspect_ratio", "video_duration", "engine_id",
                   "active_turn_id", "title", "summary", "forked_from",
                   "suspended", "pending_ask_json", "rewind_backup"}
        sets = {k: v for k, v in fields.items() if k in allowed}
        if not sets:
            return
        sql = ", ".join(f"{k}=?" for k in sets)
        with self._lock:
            self._conn.execute(f"UPDATE sessions SET {sql}, updated_at=? WHERE session_key=?",
                               (*sets.values(), _now(), session_key))
            self._conn.commit()

    def clear_session(self, session_key: str) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM turns WHERE session_key=?", (session_key,))
            self._conn.execute(
                "UPDATE sessions SET engine_id='', active_turn_id='', title='', updated_at=? WHERE session_key=?",
                (_now(), session_key))
            self._conn.commit()

    def add_turn(self, session_key: str, user_open_id: str, role: str, content: str,
                 *, attachments=None, media_outputs=None, mode: str = "auto",
                 engine_id: str = "", status: str = "completed") -> str:
        turn_id = "turn_" + uuid.uuid4().hex[:16]
        with self._lock:
            row = self._conn.execute(
                "SELECT COALESCE(MAX(turn_index),0)+1 AS n FROM turns WHERE session_key=?",
                (session_key,)).fetchone()
            self._conn.execute(
                "INSERT INTO turns (id, session_key, turn_index, user_open_id, role, content,"
                " attachments_json, media_outputs_json, mode, engine_id, status, created_at)"
                " VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (turn_id, session_key, row["n"], user_open_id, role, content,
                 json.dumps(_jsonable(attachments or [])),
                 json.dumps(_jsonable(media_outputs or [])),
                 mode, engine_id, status, _now()))
            if role == "user" and content.strip():
                # Auto-title from the first user question (botmux parity);
                # a new user turn also clears any attention flag.
                self._conn.execute(
                    "UPDATE sessions SET title=CASE WHEN title='' THEN ? ELSE title END,"
                    " attention='' WHERE session_key=?",
                    (content.strip().splitlines()[0][:40], session_key))
            self._conn.commit()
        return turn_id

    def user_turn_attachments(self, session_key: str, content: str,
                              card_created_at: float) -> list[dict]:
        """Stored attachment refs of the user turn matching a card, so a
        retry can re-download the original image/file instead of running
        text-only (2026-12-07: retry dropped a user screenshot).

        Voice turns store content='' while the card question is the
        display placeholder '🎤 语音消息', so an exact content match
        misses them (2026-12-08: retry dropped a user voice message). When the
        content match carries no attachments, fall back to the
        attachment-bearing user turn closest in time to the card's
        creation (the originating turn lands within ~1s of it)."""
        def _parse(row) -> list[dict]:
            if not row:
                return []
            try:
                atts = json.loads(row["attachments_json"] or "[]")
            except ValueError:
                return []
            return [a for a in atts
                    if isinstance(a, dict) and a.get("file_key")]

        with self._lock:
            row = self._conn.execute(
                "SELECT attachments_json FROM turns WHERE session_key=?"
                " AND role='user' AND content=? AND created_at<=?"
                " ORDER BY turn_index DESC LIMIT 1",
                (session_key, content, card_created_at + 120)).fetchone()
            atts = _parse(row)
            if atts:
                return atts
            row = self._conn.execute(
                "SELECT attachments_json FROM turns WHERE session_key=?"
                " AND role='user' AND attachments_json IS NOT NULL"
                " AND attachments_json NOT IN ('[]', '')"
                " AND created_at BETWEEN ? AND ?"
                " ORDER BY ABS(created_at - ?) ASC LIMIT 1",
                (session_key, card_created_at - 120,
                 card_created_at + 120, card_created_at)).fetchone()
            return _parse(row)

    def history(self, session_key: str, max_turns: int = 12) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT role, content, mode, created_at FROM turns WHERE session_key=?"
                " AND status='completed' AND COALESCE(archived,0)=0"
                " ORDER BY turn_index DESC LIMIT ?",
                (session_key, max_turns * 2)).fetchall()
        return [dict(r) for r in reversed(rows)]

    def get_session(self, session_key: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM sessions WHERE session_key=?", (session_key,)).fetchone()
            return dict(row) if row else None

    def set_session_summary(self, session_key: str, summary: str) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE sessions SET summary=?, updated_at=? WHERE session_key=?",
                (summary[:2000], _now(), session_key))
            self._conn.commit()

    def latest_card(self, session_key: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM cards WHERE session_key=? AND state='completed'"
                " ORDER BY created_at DESC LIMIT 1", (session_key,)).fetchone()
            return dict(row) if row else None

    def latest_failed_card(self, session_key: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM cards WHERE session_key=?"
                " AND state IN ('failed','stopped')"
                " ORDER BY created_at DESC LIMIT 1", (session_key,)).fetchone()
            return dict(row) if row else None

    def topic_sessions_needing_summary(self, now: float, idle_s: float = 7200,
                                       min_turns: int = 4) -> list[dict]:
        """Group topic sessions idle long enough to deserve a 小结 card."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT s.*, (SELECT MAX(created_at) FROM turns t"
                "              WHERE t.session_key=s.session_key) AS last_turn_at,"
                " (SELECT COUNT(*) FROM turns t WHERE t.session_key=s.session_key"
                "  AND t.status='completed') AS done_turns"
                " FROM sessions s WHERE s.chat_type='group' AND s.anchor_id!=''"
            ).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            last = d.get("last_turn_at") or 0
            if d.get("done_turns", 0) >= min_turns and last \
                    and now - last >= idle_s \
                    and float(d.get("topic_summary_at") or 0) < last:
                out.append(d)
        return out

    def mark_topic_summary(self, session_key: str, ts: float) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE sessions SET topic_summary_at=? WHERE session_key=?",
                (ts, session_key))
            self._conn.commit()

    def list_sessions(self) -> list[dict]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM sessions ORDER BY updated_at DESC").fetchall()
        return [dict(r) for r in rows]

    # -- dedupe ---------------------------------------------------------------
    def mark_seen(self, bot_id: str, message_id: str) -> bool:
        """Atomic dedupe: True if newly seen, False if duplicate."""
        with self._lock:
            cur = self._conn.execute(
                "INSERT OR IGNORE INTO seen_messages (bot_id, message_id, created_at) VALUES (?,?,?)",
                (bot_id, message_id, _now()))
            self._conn.commit()
            return cur.rowcount == 1

    def cleanup_seen(self, max_age_days: int = 7) -> int:
        cutoff = _now() - max_age_days * 86400
        with self._lock:
            cur = self._conn.execute("DELETE FROM seen_messages WHERE created_at<?", (cutoff,))
            self._conn.commit()
            return cur.rowcount

    # -- tasks ------------------------------------------------------------------
    def create_task(self, source: str, kind: str, prompt: str,
                    session_key: str = "", engine_id: str = "") -> str:
        task_id = "task_" + uuid.uuid4().hex[:16]
        now = _now()
        with self._lock:
            self._conn.execute(
                "INSERT INTO tasks (id, source, kind, status, prompt, engine_id, session_key,"
                " created_at, updated_at) VALUES (?,?,?,'queued',?,?,?,?,?)",
                (task_id, source, kind, prompt, engine_id, session_key, now, now))
            self._conn.commit()
        return task_id

    def update_task(self, task_id: str, **fields) -> None:
        allowed = {"status", "progress", "result_json", "error", "queue_elapsed", "elapsed", "engine_id", "steps_json", "ask_json", "schedule_id", "workflow_run_id", "workflow_step"}
        sets = {}
        for k, v in fields.items():
            if k not in allowed:
                continue
            sets[k] = redact_secrets(str(v)) if k == "error" else v
        if not sets:
            return
        sql = ", ".join(f"{k}=?" for k in sets)
        with self._lock:
            self._conn.execute(f"UPDATE tasks SET {sql}, updated_at=? WHERE id=?",
                               (*sets.values(), _now(), task_id))
            self._conn.commit()

    def get_task(self, task_id: str) -> dict | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
        return dict(row) if row else None

    def set_ask_choice(self, task_id: str, choice: str) -> bool:
        """Record an ask-card choice once; returns False if not pending."""
        task = self.get_task(task_id)
        if not task or not task.get("ask_json"):
            return False
        try:
            ask = json.loads(task["ask_json"])
        except ValueError:
            return False
        if ask.get("status") != "pending" or choice not in (ask.get("options") or []):
            return False
        ask["status"] = "answered"
        ask["choice"] = choice
        ask["answered_at"] = _now()
        self.update_task(task_id, ask_json=json.dumps(ask, ensure_ascii=False))
        return True

    def list_tasks(self, limit: int = 50) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM tasks ORDER BY created_at DESC LIMIT ?", (limit,)).fetchall()
        return [dict(r) for r in rows]

    def claim_task(self, task_id: str) -> bool:
        """Atomically claim a running mail task for processing.

        Exactly one worker (hook or cron) wins; losers get False and must
        not process the task. Prevents duplicate replies.
        """
        with self._lock:
            cur = self._conn.execute(
                "UPDATE tasks SET status='processing', updated_at=? WHERE id=? AND status='running'",
                (_now(), task_id))
            self._conn.commit()
            return cur.rowcount == 1

    # -- steers (mid-turn interjections) --------------------------------------
    def add_steer(self, session_key: str, text: str) -> str:
        steer_id = "steer_" + uuid.uuid4().hex[:12]
        with self._lock:
            self._conn.execute(
                "INSERT INTO steers (id, session_key, text, created_at) VALUES (?,?,?,?)",
                (steer_id, session_key, text, _now()))
            self._conn.commit()
        return steer_id

    def consume_steers(self, session_key: str, task_id: str) -> list[dict]:
        """Atomically claim pending steers for a task; returns [{id, text}]."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT id, text FROM steers WHERE session_key=? AND consumed_task_id='' "
                "ORDER BY created_at", (session_key,)).fetchall()
            out = [{"id": r["id"], "text": r["text"]} for r in rows]
            for r in rows:
                self._conn.execute(
                    "UPDATE steers SET consumed_task_id=? WHERE id=?", (task_id, r["id"]))
            self._conn.commit()
        return out

    def append_task_steer(self, task_id: str, steers: list[dict]) -> None:
        with self._lock:
            row = self._conn.execute(
                "SELECT steer_json FROM tasks WHERE id=?", (task_id,)).fetchone()
            if row is None:
                return
            try:
                entries = json.loads(row["steer_json"] or "[]")
            except ValueError:
                entries = []
            entries.extend({"id": s["id"], "text": s["text"], "seen": False}
                           for s in steers)
            self._conn.execute(
                "UPDATE tasks SET steer_json=?, updated_at=? WHERE id=?",
                (json.dumps(entries, ensure_ascii=False), _now(), task_id))
            self._conn.commit()

    def mark_steer_seen(self, task_id: str, steer_ids: list[str]) -> None:
        if not steer_ids:
            return
        with self._lock:
            row = self._conn.execute(
                "SELECT steer_json FROM tasks WHERE id=?", (task_id,)).fetchone()
            if row is None:
                return
            try:
                entries = json.loads(row["steer_json"] or "[]")
            except ValueError:
                return
            wanted = set(steer_ids)
            for e in entries:
                if e.get("id") in wanted:
                    e["seen"] = True
            self._conn.execute(
                "UPDATE tasks SET steer_json=?, updated_at=? WHERE id=?",
                (json.dumps(entries, ensure_ascii=False), _now(), task_id))
            self._conn.commit()

    # -- schedules --------------------------------------------------------------
    def add_schedule(self, sched: dict) -> str:
        sched_id = sched.get("id") or ("sched_" + uuid.uuid4().hex[:10])
        with self._lock:
            self._conn.execute(
                "INSERT INTO schedules (id, bot_id, session_key, chat_id, chat_type, "
                "anchor_id, user_open_id, kind, time_hhmm, weekday, interval_sec, "
                "prompt, enabled, next_run_at, created_at, cron_expr, calendar, "
                "silent, until_done, deadline_at, retry_every_s, trigger_keyword, "
                "target_mode, notify, trigger_from) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,1,?,?,?,?,?,?,?,?,?,?,?,?)",
                (sched_id, sched.get("bot_id", ""), sched.get("session_key", ""),
                 sched.get("chat_id", ""), sched.get("chat_type", "p2p"),
                 sched.get("anchor_id", ""), sched.get("user_open_id", ""),
                 sched.get("kind", "daily"), sched.get("time_hhmm", ""),
                 int(sched.get("weekday", -1)), int(sched.get("interval_sec", 0)),
                 sched.get("prompt", ""), float(sched.get("next_run_at", 0)), _now(),
                 sched.get("cron_expr", ""), sched.get("calendar", ""),
                 1 if sched.get("silent") else 0,
                 1 if sched.get("until_done") else 0,
                 float(sched.get("deadline_at", 0)),
                 int(sched.get("retry_every_s", 86400)),
                 sched.get("trigger_keyword", ""),
                 sched.get("target_mode", ""),
                 1 if sched.get("notify") else 0,
                 sched.get("trigger_from", "")))
            self._conn.commit()
        return sched_id

    def list_schedules(self, session_key: str = "") -> list[dict]:
        with self._lock:
            if session_key:
                rows = self._conn.execute(
                    "SELECT * FROM schedules WHERE session_key=? ORDER BY created_at",
                    (session_key,)).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM schedules ORDER BY created_at").fetchall()
        return [dict(r) for r in rows]

    def get_schedule(self, sched_id: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM schedules WHERE id=?", (sched_id,)).fetchone()
        return dict(row) if row else None

    def update_schedule(self, sched_id: str, **fields) -> bool:
        allowed = {"enabled", "next_run_at", "last_run_at", "prompt",
                   "cron_expr", "calendar", "silent", "until_done",
                   "deadline_at", "retry_every_s", "fail_streak",
                   "trigger_keyword", "target_mode", "notify",
                   "trigger_from", "kind", "time_hhmm", "weekday",
                   "interval_sec"}
        sets = {k: v for k, v in fields.items() if k in allowed}
        if not sets:
            return False
        with self._lock:
            cur = self._conn.execute(
                f"UPDATE schedules SET {', '.join(k + '=?' for k in sets)} WHERE id=?",
                (*sets.values(), sched_id))
            self._conn.commit()
        return cur.rowcount > 0

    def delete_schedule(self, sched_id: str) -> bool:
        with self._lock:
            cur = self._conn.execute("DELETE FROM schedules WHERE id=?", (sched_id,))
            self._conn.commit()
        return cur.rowcount > 0

    def due_schedules(self, now: float) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM schedules WHERE enabled=1 AND next_run_at>0 AND next_run_at<=? "
                "ORDER BY next_run_at", (now,)).fetchall()
        return [dict(r) for r in rows]

    def trigger_schedules(self, bot_id: str, chat_id: str) -> list[dict]:
        """Enabled keyword-trigger schedules for one chat (v15, botmux
        message triggers). Trigger rows carry next_run_at=0 so the
        time-based runner never fires them."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM schedules WHERE enabled=1 AND kind='trigger' "
                "AND bot_id=? AND chat_id=? AND (trigger_keyword<>'' OR trigger_from<>'') "
                "ORDER BY created_at", (bot_id, chat_id)).fetchall()
        return [dict(r) for r in rows]

    # -- presets (v15: named chat-setting bundles, botmux presets) -----------
    def save_preset(self, bot_id: str, chat_id: str, name: str,
                    cfg: dict) -> dict:
        now = _now()
        with self._lock:
            self._conn.execute(
                "INSERT INTO presets (id, bot_id, chat_id, name, mention_mode, "
                "reply_mode, role_prompt, created_at, updated_at) "
                "VALUES (?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(bot_id, chat_id, name) DO UPDATE SET "
                "mention_mode=excluded.mention_mode, "
                "reply_mode=excluded.reply_mode, "
                "role_prompt=excluded.role_prompt, "
                "updated_at=excluded.updated_at",
                ("preset_" + uuid.uuid4().hex[:10], bot_id, chat_id, name[:40],
                 cfg.get("mention_mode", ""), cfg.get("reply_mode", ""),
                 cfg.get("role_prompt", ""), now, now))
            self._conn.commit()
        return self.get_preset(bot_id, chat_id, name) or {}

    def get_preset(self, bot_id: str, chat_id: str, name: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM presets WHERE bot_id=? AND chat_id=? AND name=?",
                (bot_id, chat_id, name[:40])).fetchone()
        return dict(row) if row else None

    def list_presets(self, bot_id: str, chat_id: str) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM presets WHERE bot_id=? AND chat_id=? "
                "ORDER BY name", (bot_id, chat_id)).fetchall()
        return [dict(r) for r in rows]

    def delete_preset(self, bot_id: str, chat_id: str, name: str) -> bool:
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM presets WHERE bot_id=? AND chat_id=? AND name=?",
                (bot_id, chat_id, name[:40]))
            self._conn.commit()
        return cur.rowcount > 0

    def task_counts(self) -> dict:
        with self._lock:
            rows = self._conn.execute(
                "SELECT status, COUNT(*) c FROM tasks GROUP BY status").fetchall()
        return {r["status"]: r["c"] for r in rows}

    def last_turn_at(self) -> float:
        with self._lock:
            row = self._conn.execute("SELECT MAX(created_at) m FROM turns").fetchone()
        return float(row["m"] or 0.0)

    def pending_mail_tasks(self) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM tasks WHERE kind='mail_bridge' AND status='running'"
                " ORDER BY created_at").fetchall()
        return [dict(r) for r in rows]

    # -- session lifecycle / dashboard (v14) --------------------------------
    def clear_stale_active_turns(self) -> int:
        """No turn survives a service restart; clear active markers at boot
        so dashboards don't show phantom running sessions."""
        with self._lock:
            cur = self._conn.execute(
                "UPDATE sessions SET active_turn_id='' WHERE active_turn_id<>''")
            self._conn.commit()
        return cur.rowcount

    def archive_session(self, session_key: str) -> bool:
        with self._lock:
            cur = self._conn.execute(
                "UPDATE sessions SET archived_at=?, updated_at=? WHERE session_key=?",
                (_now(), _now(), session_key))
            self._conn.commit()
        return cur.rowcount > 0

    def restore_session(self, session_key: str) -> bool:
        with self._lock:
            cur = self._conn.execute(
                "UPDATE sessions SET archived_at=0, updated_at=? WHERE session_key=?",
                (_now(), session_key))
            self._conn.commit()
        return cur.rowcount > 0

    def set_session_locked(self, session_key: str, locked: bool) -> bool:
        with self._lock:
            cur = self._conn.execute(
                "UPDATE sessions SET locked=? WHERE session_key=?",
                (1 if locked else 0, session_key))
            self._conn.commit()
        return cur.rowcount > 0

    def set_session_title(self, session_key: str, title: str) -> bool:
        with self._lock:
            cur = self._conn.execute(
                "UPDATE sessions SET title=? WHERE session_key=?",
                (title[:80], session_key))
            self._conn.commit()
        return cur.rowcount > 0

    def set_attention(self, session_key: str, attention: str) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE sessions SET attention=? WHERE session_key=?",
                (attention[:200], session_key))
            self._conn.commit()

    def set_pending_quote(self, session_key: str, quote: str) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE sessions SET pending_quote=? WHERE session_key=?",
                (quote[:6000], session_key))
            self._conn.commit()

    def take_pending_quote(self, session_key: str) -> str:
        with self._lock:
            row = self._conn.execute(
                "SELECT pending_quote FROM sessions WHERE session_key=?",
                (session_key,)).fetchone()
            quote = (row[0] if row else "") or ""
            if quote:
                self._conn.execute(
                    "UPDATE sessions SET pending_quote='' WHERE session_key=?",
                    (session_key,))
                self._conn.commit()
        return quote

    def latest_archived_session(self, bot_id: str, chat_id: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM sessions WHERE bot_id=? AND chat_id=? AND archived_at>0"
                " ORDER BY archived_at DESC LIMIT 1", (bot_id, chat_id)).fetchone()
        return dict(row) if row else None

    def archive_idle_sessions(self, idle_s: float, now: float | None = None) -> int:
        """Auto-archive unlocked, inactive, non-attention sessions (botmux
        idle-close parity). Active turns and attention sessions are skipped."""
        now = now or _now()
        cutoff = now - idle_s
        with self._lock:
            cur = self._conn.execute(
                "UPDATE sessions SET archived_at=? WHERE archived_at=0 AND locked=0"
                " AND (attention='' OR attention IS NULL)"
                " AND (active_turn_id='' OR active_turn_id IS NULL)"
                " AND updated_at<?", (now, cutoff))
            self._conn.commit()
        return cur.rowcount

    def prune_archived_turns(self, keep_s: float, now: float | None = None) -> int:
        """Drop verbatim turns of long-archived sessions (summary remains)."""
        now = now or _now()
        cutoff = now - keep_s
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM turns WHERE session_key IN"
                " (SELECT session_key FROM sessions WHERE archived_at>0 AND archived_at<?)",
                (cutoff,))
            self._conn.commit()
        return cur.rowcount

    def sessions_enriched(self, limit: int = 200) -> list[dict]:
        """Sessions with dashboard state: running|queued|attention|done|idle|archived."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM sessions ORDER BY updated_at DESC LIMIT ?",
                (limit,)).fetchall()
            out = []
            for r in rows:
                d = dict(r)
                key = d["session_key"]
                turns = self._conn.execute(
                    "SELECT COUNT(*) FROM turns WHERE session_key=?", (key,)).fetchone()[0]
                queued = self._conn.execute(
                    "SELECT COUNT(*) FROM tasks WHERE session_key=? AND status='queued'",
                    (key,)).fetchone()[0]
                card = self._conn.execute(
                    "SELECT state, updated_at FROM cards WHERE session_key=?"
                    " ORDER BY updated_at DESC LIMIT 1", (key,)).fetchone()
                card_live = bool(card and card[0] in ("connecting", "streaming", "waiting")
                                 and _now() - float(card[1] or 0) < 900)
                d["turns"] = turns
                d["context_entries"] = min(turns, 24)
                d["last_active_at"] = d.get("updated_at") or 0
                d["tags"] = [t[0] for t in self._conn.execute(
                    "SELECT tag FROM session_tags WHERE session_key=? ORDER BY tag",
                    (key,)).fetchall()]
                if float(d.get("archived_at") or 0) > 0:
                    d["state"] = "archived"
                elif d.get("attention"):
                    d["state"] = "attention"
                elif card_live:
                    d["state"] = "running"
                elif queued:
                    d["state"] = "queued"
                elif float(d.get("topic_summary_at") or 0) >= float(d.get("updated_at") or 0) - 5 and float(d.get("topic_summary_at") or 0) > 0:
                    d["state"] = "done"
                else:
                    d["state"] = "idle"
                d["summary_preview"] = (d.pop("summary", "") or "")[:160]
                d.pop("pending_quote", None)
                out.append(d)
        return out

    def session_insight(self, session_key: str) -> dict:
        with self._lock:
            turns = self._conn.execute(
                "SELECT COUNT(*), SUM(role='user'), MIN(created_at), MAX(created_at)"
                " FROM turns WHERE session_key=?", (session_key,)).fetchone()
            tasks = self._conn.execute(
                "SELECT status, COUNT(*), AVG(elapsed) FROM tasks"
                " WHERE session_key=? GROUP BY status", (session_key,)).fetchall()
            fb = self._conn.execute(
                "SELECT value, COUNT(*) FROM feedback WHERE session_key=?"
                " GROUP BY value", (session_key,)).fetchall()
            recent = self._conn.execute(
                "SELECT id, status, elapsed, created_at, substr(prompt,1,120) AS p"
                " FROM tasks WHERE session_key=? ORDER BY created_at DESC LIMIT 10",
                (session_key,)).fetchall()
        by_status = {r[0]: {"count": r[1], "avg_elapsed_s": round(r[2] or 0, 1)} for r in tasks}
        total = sum(v["count"] for v in by_status.values())
        completed = by_status.get("completed", {}).get("count", 0)
        return {
            "turns": turns[0] or 0, "user_turns": turns[1] or 0,
            "first_at": turns[2] or 0, "last_at": turns[3] or 0,
            "tasks": {"total": total, "by_status": by_status,
                      "success_rate": round(completed / total, 3) if total else None},
            "feedback": {r[0]: r[1] for r in fb},
            "recent_tasks": [dict(r) for r in recent],
        }

    def stats(self, day_start: float) -> dict:
        with self._lock:
            by_status = self._conn.execute(
                "SELECT status, COUNT(*) FROM tasks GROUP BY status").fetchall()
            today = self._conn.execute(
                "SELECT COUNT(*), SUM(status='completed'), AVG(elapsed) FROM tasks"
                " WHERE created_at>=?", (day_start,)).fetchone()
            sess = self._conn.execute(
                "SELECT COUNT(*), SUM(archived_at>0), SUM(attention<>''),"
                " SUM(active_turn_id<>'') FROM sessions").fetchone()
            sched = self._conn.execute(
                "SELECT COUNT(*), MIN(next_run_at) FROM schedules WHERE enabled=1").fetchone()
            fb = self._conn.execute(
                "SELECT value, COUNT(*) FROM feedback GROUP BY value").fetchall()
            down = self._conn.execute(
                "SELECT f.session_key, f.created_at, c.question FROM feedback f"
                " LEFT JOIN cards c ON c.turn_id=f.turn_id WHERE f.value='down'"
                " ORDER BY f.created_at DESC LIMIT 10").fetchall()
            pending = self._conn.execute(
                "SELECT COUNT(*) FROM tasks WHERE status IN ('queued','running')").fetchone()[0]
        total_today = today[0] or 0
        return {
            "tasks": {"by_status": {r[0]: r[1] for r in by_status},
                      "today_count": total_today,
                      "today_success_rate": round((today[1] or 0) / total_today, 3) if total_today else None,
                      "avg_elapsed_s": round(today[2] or 0, 1),
                      "pending": pending},
            "sessions": {"total": sess[0] or 0, "archived": sess[1] or 0,
                         "attention": sess[2] or 0, "running": sess[3] or 0},
            "schedules": {"enabled": sched[0] or 0, "next_run_at": sched[1]},
            "feedback": {**{r[0]: r[1] for r in fb},
                         "recent_down": [dict(r) for r in down]},
        }

    def search_turns(self, query: str, limit: int = 20) -> list[dict]:
        q = f"%{query}%"
        with self._lock:
            rows = self._conn.execute(
                "SELECT t.session_key, t.role, t.content, t.created_at, s.title"
                " FROM turns t LEFT JOIN sessions s ON s.session_key=t.session_key"
                " WHERE t.content LIKE ? ORDER BY t.created_at DESC LIMIT ?",
                (q, limit)).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            content = d.pop("content") or ""
            idx = content.find(query)
            start = max(0, idx - 40) if idx >= 0 else 0
            d["snippet"] = content[start:start + 160]
            out.append(d)
        return out

    # -- chat settings (mention/reply mode, role, display, ownership) -----
    CHAT_SETTING_COLS = ("mention_mode", "reply_mode", "role_prompt", "cot",
                         "card_mode", "lang", "owner_open_id",
                         "manager_open_id", "context_sharing", "role_caps")

    def get_chat_settings(self, bot_id: str, chat_id: str) -> dict:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM chat_settings WHERE bot_id=? AND chat_id=?",
                (bot_id, chat_id)).fetchone()
        if row:
            d = dict(row)
            d.setdefault("cot", 1)
            return d
        return {"bot_id": bot_id, "chat_id": chat_id, "mention_mode": "",
                "reply_mode": "", "role_prompt": "", "cot": 1,
                "card_mode": "", "lang": "", "owner_open_id": "",
                "manager_open_id": "", "context_sharing": 0, "role_caps": ""}

    def set_chat_setting(self, bot_id: str, chat_id: str, **fields) -> dict:
        sets = {k: v for k, v in fields.items()
                if k in self.CHAT_SETTING_COLS}
        cur = self.get_chat_settings(bot_id, chat_id)
        cur.update(sets)
        cols = self.CHAT_SETTING_COLS
        vals = [cur.get(c, 1 if c == "cot" else 0 if c == "context_sharing" else "")
                for c in cols]
        with self._lock:
            self._conn.execute(
                f"INSERT INTO chat_settings (bot_id, chat_id, {', '.join(cols)},"
                f" updated_at) VALUES (?, ?, {', '.join('?' * len(cols))}, ?)"
                " ON CONFLICT(bot_id, chat_id) DO UPDATE SET "
                + ", ".join(f"{c}=excluded.{c}" for c in cols)
                + ", updated_at=excluded.updated_at",
                (bot_id, chat_id, *vals, _now()))
            self._conn.commit()
        return cur

    def list_chat_settings(self, bot_id: str) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM chat_settings WHERE bot_id=? ORDER BY chat_id",
                (bot_id,)).fetchall()
        return [dict(r) for r in rows]

    # -- webhooks -------------------------------------------------------------
    def create_webhook(self, bot_id: str, session_key: str, chat_id: str,
                       chat_type: str, anchor_id: str, user_open_id: str,
                       label: str = "") -> dict:
        import secrets as _secrets
        wh_id = "wh_" + uuid.uuid4().hex[:10]
        token = _secrets.token_urlsafe(24)
        with self._lock:
            self._conn.execute(
                "INSERT INTO webhooks (id, token, bot_id, session_key, chat_id,"
                " chat_type, anchor_id, user_open_id, label, created_at)"
                " VALUES (?,?,?,?,?,?,?,?,?,?)",
                (wh_id, token, bot_id, session_key, chat_id, chat_type,
                 anchor_id, user_open_id, label[:60], _now()))
            self._conn.commit()
        return {"id": wh_id, "token": token, "label": label}

    def list_webhooks(self) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT id, label, session_key, chat_id, created_at, last_used_at"
                " FROM webhooks ORDER BY created_at DESC").fetchall()
        return [dict(r) for r in rows]

    def webhook_by_token(self, token: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM webhooks WHERE token=?", (token,)).fetchone()
            if row:
                self._conn.execute(
                    "UPDATE webhooks SET last_used_at=? WHERE id=?", (_now(), row["id"]))
                self._conn.commit()
        return dict(row) if row else None

    def delete_webhook(self, wh_id: str) -> bool:
        with self._lock:
            cur = self._conn.execute("DELETE FROM webhooks WHERE id=?", (wh_id,))
            self._conn.commit()
        return cur.rowcount > 0

    # -- settings -----------------------------------------------------------------
    # -- cards -------------------------------------------------------------
    def upsert_card(self, turn_id: str, **fields) -> None:
        cols = ["bot_id", "session_key", "chat_id", "chat_type", "anchor_id",
                "user_open_id", "question", "message_id", "card_id", "mode",
                "sequence", "state", "final_text", "timings_json"]
        vals = {k: fields[k] for k in cols if k in fields}
        with self._lock:
            row = self._conn.execute("SELECT turn_id FROM cards WHERE turn_id=?",
                                     (turn_id,)).fetchone()
            if row is None:
                keys = ["turn_id", *vals.keys(), "created_at", "updated_at"]
                self._conn.execute(
                    f"INSERT INTO cards ({','.join(keys)}) VALUES ({','.join('?' * len(keys))})",
                    (turn_id, *vals.values(), _now(), _now()))
            elif vals:
                sets = ",".join(f"{k}=?" for k in vals)
                self._conn.execute(f"UPDATE cards SET {sets}, updated_at=? WHERE turn_id=?",
                                   (*vals.values(), _now(), turn_id))
            self._conn.commit()

    def card_by_turn(self, turn_id: str) -> dict | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM cards WHERE turn_id=?",
                                     (turn_id,)).fetchone()
            return dict(row) if row else None

    def card_by_message(self, message_id: str) -> dict | None:
        """Find the card (and thus session) behind a bot message id."""
        if not message_id:
            return None
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM cards WHERE message_id=? ORDER BY updated_at DESC",
                (message_id,)).fetchone()
            return dict(row) if row else None

    def stale_cards(self, older_than: float) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM cards WHERE state IN ('connecting','streaming','queued','stopping')"
                " AND updated_at < ? ORDER BY updated_at", (older_than,)).fetchall()
            return [dict(r) for r in rows]

    def add_feedback(self, session_key: str, turn_id: str, user_open_id: str,
                     value: str) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO feedback (session_key, turn_id, user_open_id, value, created_at)"
                " VALUES (?,?,?,?,?)",
                (session_key, turn_id, user_open_id, value, _now()))
            self._conn.commit()

    def get_setting(self, key: str, default=None):
        with self._lock:
            row = self._conn.execute("SELECT value_json FROM settings WHERE key=?", (key,)).fetchone()
        return json.loads(row["value_json"]) if row else default

    def record_seen_sender(self, open_id: str, union_id: str = "",
                           chat_type: str = "") -> None:
        """Remember human senders who triggered the bot (authorized or not).

        Lets the operator discover their own open_id for the allowlist by
        simply messaging the bot once, instead of hunting through the
        Feishu console. Stored in settings; capped at 50 entries.
        """
        if not open_id:
            return
        with self._lock:
            row = self._conn.execute(
                "SELECT value_json FROM settings WHERE key='seen_senders'").fetchone()
            senders = json.loads(row["value_json"]) if row else []
            now = _now()
            for entry in senders:
                if entry.get("open_id") == open_id:
                    entry["last_seen"] = now
                    entry["count"] = entry.get("count", 1) + 1
                    entry["chat_type"] = chat_type or entry.get("chat_type", "")
                    break
            else:
                senders.append({"open_id": open_id, "union_id": union_id,
                                "chat_type": chat_type, "first_seen": now,
                                "last_seen": now, "count": 1})
            senders = sorted(senders, key=lambda e: e.get("last_seen", 0),
                             reverse=True)[:50]
            self._conn.execute(
                "INSERT INTO settings (key, value_json) VALUES ('seen_senders', ?)"
                " ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json",
                (json.dumps(senders),))
            self._conn.commit()

    def seen_senders(self) -> list[dict]:
        return self.get_setting("seen_senders", []) or []

    def set_setting(self, key: str, value) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO settings (key, value_json) VALUES (?,?)"
                " ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json",
                (key, json.dumps(value)))
            self._conn.commit()

    # -- v16: decision board -------------------------------------------------
    def add_board_entry(self, bot_id: str, chat_id: str, title: str,
                        detail: str = "", created_by: str = "") -> dict:
        entry_id = "board_" + uuid.uuid4().hex[:10]
        now = _now()
        with self._lock:
            self._conn.execute(
                "INSERT INTO board_entries (id, bot_id, chat_id, title, detail,"
                " status, attachment, created_by, created_at, updated_at)"
                " VALUES (?,?,?,?,?,'pending','',?,?,?)",
                (entry_id, bot_id, chat_id, title[:120], detail[:1000],
                 created_by, now, now))
            self._conn.execute(
                "INSERT INTO board_history (entry_id, action, detail, actor,"
                " created_at) VALUES (?,?,?,?,?)",
                (entry_id, "add", title[:120], created_by, now))
            self._conn.commit()
        return self.get_board_entry(entry_id) or {}

    def get_board_entry(self, entry_id: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM board_entries WHERE id=?", (entry_id,)).fetchone()
        return dict(row) if row else None

    def list_board_entries(self, bot_id: str, chat_id: str,
                           status: str = "") -> list[dict]:
        with self._lock:
            if status:
                rows = self._conn.execute(
                    "SELECT * FROM board_entries WHERE bot_id=? AND chat_id=?"
                    " AND status=? ORDER BY created_at DESC",
                    (bot_id, chat_id, status)).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM board_entries WHERE bot_id=? AND chat_id=?"
                    " ORDER BY created_at DESC", (bot_id, chat_id)).fetchall()
        return [dict(r) for r in rows]

    def update_board_entry(self, entry_id: str, actor: str = "",
                           **fields) -> dict | None:
        allowed = {"title", "detail", "status", "attachment"}
        sets = {k: v for k, v in fields.items() if k in allowed}
        if not sets or not self.get_board_entry(entry_id):
            return None
        with self._lock:
            self._conn.execute(
                f"UPDATE board_entries SET {', '.join(k + '=?' for k in sets)},"
                " updated_at=? WHERE id=?",
                (*sets.values(), _now(), entry_id))
            self._conn.execute(
                "INSERT INTO board_history (entry_id, action, detail, actor,"
                " created_at) VALUES (?,?,?,?,?)",
                (entry_id, "update",
                 json.dumps(sets, ensure_ascii=False)[:300], actor, _now()))
            self._conn.commit()
        return self.get_board_entry(entry_id)

    def delete_board_entry(self, entry_id: str, actor: str = "") -> bool:
        if not self.get_board_entry(entry_id):
            return False
        with self._lock:
            self._conn.execute(
                "INSERT INTO board_history (entry_id, action, detail, actor,"
                " created_at) VALUES (?,?,?,?,?)",
                (entry_id, "delete", "", actor, _now()))
            cur = self._conn.execute(
                "DELETE FROM board_entries WHERE id=?", (entry_id,))
            self._conn.commit()
        return cur.rowcount > 0

    def board_history(self, entry_id: str, limit: int = 20) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM board_history WHERE entry_id=?"
                " ORDER BY id DESC LIMIT ?", (entry_id, limit)).fetchall()
        return [dict(r) for r in rows]

    # -- v16: temporary grants ------------------------------------------------
    def create_grant(self, bot_id: str, user_open_id: str, quota: int = -1,
                     expires_at: float = 0, granted_by: str = "") -> dict:
        grant_id = "grant_" + uuid.uuid4().hex[:10]
        with self._lock:
            self._conn.execute(
                "INSERT INTO grants (id, bot_id, user_open_id, quota, used,"
                " expires_at, granted_by, revoked, created_at)"
                " VALUES (?,?,?,?,0,?,?,0,?)",
                (grant_id, bot_id, user_open_id, int(quota),
                 float(expires_at or 0), granted_by, _now()))
            self._conn.commit()
        return self.active_grant(bot_id, user_open_id) or {"id": grant_id}

    def active_grant(self, bot_id: str, user_open_id: str) -> dict | None:
        now = _now()
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM grants WHERE bot_id=? AND user_open_id=?"
                " AND revoked=0 AND (expires_at=0 OR expires_at>?)"
                " AND (quota<0 OR used<quota) ORDER BY created_at DESC LIMIT 1",
                (bot_id, user_open_id, now)).fetchone()
        return dict(row) if row else None

    def consume_grant(self, bot_id: str, user_open_id: str) -> bool:
        grant = self.active_grant(bot_id, user_open_id)
        if not grant:
            return False
        with self._lock:
            self._conn.execute(
                "UPDATE grants SET used=used+1 WHERE id=?", (grant["id"],))
            self._conn.commit()
        return True

    def list_grants(self, bot_id: str) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM grants WHERE bot_id=? ORDER BY created_at DESC",
                (bot_id,)).fetchall()
        return [dict(r) for r in rows]

    def revoke_grants(self, bot_id: str, user_open_id: str) -> int:
        with self._lock:
            cur = self._conn.execute(
                "UPDATE grants SET revoked=1 WHERE bot_id=? AND user_open_id=?"
                " AND revoked=0", (bot_id, user_open_id))
            self._conn.commit()
        return cur.rowcount

    # -- v16: role profiles / memory / tags ----------------------------------
    def save_role_profile(self, bot_id: str, name: str, role_prompt: str,
                          caps: str = "") -> dict:
        with self._lock:
            self._conn.execute(
                "INSERT INTO role_profiles (id, bot_id, name, role_prompt,"
                " caps, created_at) VALUES (?,?,?,?,?,?)"
                " ON CONFLICT(bot_id, name) DO UPDATE SET"
                " role_prompt=excluded.role_prompt, caps=excluded.caps",
                ("role_" + uuid.uuid4().hex[:10], bot_id, name[:40],
                 role_prompt[:2000], caps[:300], _now()))
            self._conn.commit()
        return self.get_role_profile(bot_id, name) or {}

    def get_role_profile(self, bot_id: str, name: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM role_profiles WHERE bot_id=? AND name=?",
                (bot_id, name[:40])).fetchone()
        return dict(row) if row else None

    def list_role_profiles(self, bot_id: str) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM role_profiles WHERE bot_id=? ORDER BY name",
                (bot_id,)).fetchall()
        return [dict(r) for r in rows]

    def delete_role_profile(self, bot_id: str, name: str) -> bool:
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM role_profiles WHERE bot_id=? AND name=?",
                (bot_id, name[:40]))
            self._conn.commit()
        return cur.rowcount > 0

    def add_memory_note(self, session_key: str, chat_id: str, text: str,
                        source: str = "") -> None:
        text = (text or "").strip()
        if not text:
            return
        with self._lock:
            self._conn.execute(
                "INSERT INTO memory_notes (session_key, chat_id, text, source,"
                " created_at) VALUES (?,?,?,?,?)",
                (session_key, chat_id, text[:2000], source[:60], _now()))
            self._conn.commit()

    def list_memory_notes(self, session_key: str = "", chat_id: str = "",
                          limit: int = 10) -> list[dict]:
        with self._lock:
            if session_key:
                rows = self._conn.execute(
                    "SELECT * FROM memory_notes WHERE session_key=?"
                    " ORDER BY id DESC LIMIT ?", (session_key, limit)).fetchall()
            elif chat_id:
                rows = self._conn.execute(
                    "SELECT * FROM memory_notes WHERE chat_id=?"
                    " ORDER BY id DESC LIMIT ?", (chat_id, limit)).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM memory_notes ORDER BY id DESC LIMIT ?",
                    (limit,)).fetchall()
        return [dict(r) for r in rows]

    def clear_memory_notes(self, session_key: str) -> int:
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM memory_notes WHERE session_key=?", (session_key,))
            self._conn.commit()
        return cur.rowcount

    def add_tag(self, session_key: str, tag: str) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO session_tags (session_key, tag)"
                " VALUES (?,?)", (session_key, tag[:40]))
            self._conn.commit()

    def del_tag(self, session_key: str, tag: str) -> bool:
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM session_tags WHERE session_key=? AND tag=?",
                (session_key, tag[:40]))
            self._conn.commit()
        return cur.rowcount > 0

    def list_tags(self, session_key: str) -> list[str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT tag FROM session_tags WHERE session_key=? ORDER BY tag",
                (session_key,)).fetchall()
        return [r[0] for r in rows]

    def sessions_by_tag(self, tag: str) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT s.* FROM sessions s JOIN session_tags t"
                " ON t.session_key=s.session_key WHERE t.tag=?"
                " ORDER BY s.updated_at DESC", (tag[:40],)).fetchall()
        return [dict(r) for r in rows]

    # -- v16: background context (context-sharing) ----------------------------
    def add_background_msg(self, bot_id: str, chat_id: str,
                           sender_open_id: str, text: str,
                           cap: int = 200) -> None:
        text = (text or "").strip()
        if not text:
            return
        with self._lock:
            self._conn.execute(
                "INSERT INTO background_msgs (bot_id, chat_id, sender_open_id,"
                " text, created_at) VALUES (?,?,?,?,?)",
                (bot_id, chat_id, sender_open_id, text[:1000], _now()))
            self._conn.execute(
                "DELETE FROM background_msgs WHERE bot_id=? AND chat_id=?"
                " AND id NOT IN (SELECT id FROM background_msgs"
                " WHERE bot_id=? AND chat_id=? ORDER BY id DESC LIMIT ?)",
                (bot_id, chat_id, bot_id, chat_id, cap))
            self._conn.commit()

    def recent_background(self, bot_id: str, chat_id: str,
                          limit: int = 20) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM background_msgs WHERE bot_id=? AND chat_id=?"
                " ORDER BY id DESC LIMIT ?", (bot_id, chat_id, limit)).fetchall()
        return [dict(r) for r in reversed(rows)]

    # -- v16: workflows --------------------------------------------------------
    def save_workflow(self, bot_id: str, chat_id: str, name: str,
                      spec: dict) -> dict:
        with self._lock:
            self._conn.execute(
                "INSERT INTO workflows (id, bot_id, chat_id, name, spec_json,"
                " created_at) VALUES (?,?,?,?,?,?)"
                " ON CONFLICT(bot_id, chat_id, name) DO UPDATE SET"
                " spec_json=excluded.spec_json",
                ("wf_" + uuid.uuid4().hex[:10], bot_id, chat_id, name[:60],
                 json.dumps(spec, ensure_ascii=False), _now()))
            self._conn.commit()
        return self.get_workflow(bot_id, chat_id, name) or {}

    def get_workflow(self, bot_id: str, chat_id: str,
                     name: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM workflows WHERE bot_id=? AND chat_id=? AND name=?",
                (bot_id, chat_id, name[:60])).fetchone()
        if not row:
            return None
        d = dict(row)
        try:
            d["spec"] = json.loads(d.pop("spec_json") or "{}")
        except ValueError:
            d["spec"] = {}
        return d

    def list_workflows(self, bot_id: str, chat_id: str) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT id, name, created_at FROM workflows"
                " WHERE bot_id=? AND chat_id=? ORDER BY name",
                (bot_id, chat_id)).fetchall()
        return [dict(r) for r in rows]

    def delete_workflow(self, bot_id: str, chat_id: str, name: str) -> bool:
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM workflows WHERE bot_id=? AND chat_id=? AND name=?",
                (bot_id, chat_id, name[:60]))
            self._conn.commit()
        return cur.rowcount > 0

    def create_workflow_run(self, workflow: dict, session_key: str,
                            chat_id: str, steps: list[dict]) -> dict:
        run_id = "wfrun_" + uuid.uuid4().hex[:10]
        now = _now()
        with self._lock:
            self._conn.execute(
                "INSERT INTO workflow_runs (id, workflow_id, session_key,"
                " chat_id, status, created_at, updated_at)"
                " VALUES (?,?,?,?,'running',?,?)",
                (run_id, workflow["id"], session_key, chat_id, now, now))
            for st in steps:
                self._conn.execute(
                    "INSERT INTO workflow_steps (id, run_id, step_key, prompt,"
                    " needs_json, status, task_id, output, created_at, updated_at)"
                    " VALUES (?,?,?,?,?,'pending','','',?,?)",
                    ("wfstep_" + uuid.uuid4().hex[:10], run_id,
                     str(st.get("id", ""))[:40], str(st.get("prompt", ""))[:4000],
                     json.dumps(st.get("needs") or []), now, now))
            self._conn.commit()
        return self.get_workflow_run(run_id) or {"id": run_id}

    def get_workflow_run(self, run_id: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM workflow_runs WHERE id=?", (run_id,)).fetchone()
            if not row:
                return None
            d = dict(row)
            steps = self._conn.execute(
                "SELECT * FROM workflow_steps WHERE run_id=? ORDER BY created_at",
                (run_id,)).fetchall()
        d["steps"] = [dict(s) for s in steps]
        return d

    def update_workflow_step(self, run_id: str, step_key: str, status: str,
                             output: str = "", task_id: str = "") -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE workflow_steps SET status=?, output=?, task_id=?,"
                " updated_at=? WHERE run_id=? AND step_key=?",
                (status, output[:4000], task_id, _now(), run_id, step_key))
            self._conn.commit()

    def set_workflow_run_status(self, run_id: str, status: str) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE workflow_runs SET status=?, updated_at=? WHERE id=?",
                (status, _now(), run_id))
            self._conn.commit()

    def fail_stale_workflow_runs(self) -> int:
        with self._lock:
            cur = self._conn.execute(
                "UPDATE workflow_runs SET status='failed', updated_at=?"
                " WHERE status='running'", (_now(),))
            self._conn.commit()
        return cur.rowcount

    # -- v16: doc watches / user tokens ---------------------------------------
    def add_doc_watch(self, bot_id: str, chat_id: str, session_key: str,
                      doc_token: str, doc_type: str = "docx",
                      title: str = "") -> dict:
        watch_id = "watch_" + uuid.uuid4().hex[:10]
        with self._lock:
            self._conn.execute(
                "INSERT INTO doc_watches (id, bot_id, chat_id, session_key,"
                " doc_token, doc_type, title, last_comment_id, enabled,"
                " created_at) VALUES (?,?,?,?,?,?,?,'',1,?)",
                (watch_id, bot_id, chat_id, session_key, doc_token[:120],
                 doc_type[:20], title[:120], _now()))
            self._conn.commit()
        return {"id": watch_id, "doc_token": doc_token, "doc_type": doc_type}

    def list_doc_watches(self, bot_id: str = "",
                         enabled_only: bool = False) -> list[dict]:
        with self._lock:
            sql = "SELECT * FROM doc_watches"
            cond, args = [], []
            if bot_id:
                cond.append("bot_id=?")
                args.append(bot_id)
            if enabled_only:
                cond.append("enabled=1")
            if cond:
                sql += " WHERE " + " AND ".join(cond)
            rows = self._conn.execute(sql + " ORDER BY created_at", args).fetchall()
        return [dict(r) for r in rows]

    def delete_doc_watch(self, watch_id: str) -> bool:
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM doc_watches WHERE id=?", (watch_id,))
            self._conn.commit()
        return cur.rowcount > 0

    def update_doc_watch(self, watch_id: str, last_comment_id: str = "",
                         enabled: bool | None = None) -> None:
        with self._lock:
            if enabled is None:
                self._conn.execute(
                    "UPDATE doc_watches SET last_comment_id=? WHERE id=?",
                    (last_comment_id, watch_id))
            else:
                self._conn.execute(
                    "UPDATE doc_watches SET last_comment_id=?, enabled=?"
                    " WHERE id=?", (last_comment_id, 1 if enabled else 0, watch_id))
            self._conn.commit()

    def set_user_token(self, user_open_id: str, access_token: str,
                       refresh_token: str = "", expires_at: float = 0,
                       scope: str = "") -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO user_tokens (user_open_id, access_token,"
                " refresh_token, expires_at, scope, updated_at)"
                " VALUES (?,?,?,?,?,?) ON CONFLICT(user_open_id) DO UPDATE SET"
                " access_token=excluded.access_token,"
                " refresh_token=excluded.refresh_token,"
                " expires_at=excluded.expires_at, scope=excluded.scope,"
                " updated_at=excluded.updated_at",
                (user_open_id, access_token, refresh_token,
                 float(expires_at or 0), scope, _now()))
            self._conn.commit()

    def get_user_token(self, user_open_id: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT user_open_id, expires_at, scope, updated_at,"
                " (access_token<>'') AS has_token FROM user_tokens"
                " WHERE user_open_id=?", (user_open_id,)).fetchone()
        return dict(row) if row else None

    def delete_user_token(self, user_open_id: str) -> bool:
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM user_tokens WHERE user_open_id=?", (user_open_id,))
            self._conn.commit()
        return cur.rowcount > 0

    # -- v16: rewind / forks / chat-wide helpers ------------------------------
    def list_user_turns(self, session_key: str, limit: int = 5) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT id, turn_index, content, created_at FROM turns"
                " WHERE session_key=? AND role='user'"
                " AND COALESCE(archived,0)=0 ORDER BY turn_index DESC LIMIT ?",
                (session_key, limit)).fetchall()
        return [dict(r) for r in rows]

    def rewind_to_turn(self, session_key: str, turn_id: str) -> int:
        """Archive the chosen user turn and everything after it (soft
        delete; /rewind undo restores). Returns archived count."""
        with self._lock:
            row = self._conn.execute(
                "SELECT turn_index FROM turns WHERE id=? AND session_key=?",
                (turn_id, session_key)).fetchone()
            if not row:
                return 0
            ids = [r[0] for r in self._conn.execute(
                "SELECT id FROM turns WHERE session_key=? AND turn_index>=?"
                " AND COALESCE(archived,0)=0",
                (session_key, row[0])).fetchall()]
            if not ids:
                return 0
            self._conn.execute(
                "UPDATE turns SET archived=1 WHERE session_key=?"
                " AND turn_index>=?", (session_key, row[0]))
            self._conn.execute(
                "UPDATE sessions SET rewind_backup=?, active_turn_id='',"
                " updated_at=? WHERE session_key=?",
                (json.dumps(ids), _now(), session_key))
            self._conn.commit()
        return len(ids)

    def rewind_undo(self, session_key: str) -> int:
        sess = self.get_session(session_key) or {}
        try:
            ids = json.loads(sess.get("rewind_backup") or "[]")
        except ValueError:
            ids = []
        if not ids:
            return 0
        with self._lock:
            ph = ",".join("?" * len(ids))
            cur = self._conn.execute(
                f"UPDATE turns SET archived=0 WHERE id IN ({ph})", ids)
            self._conn.execute(
                "UPDATE sessions SET rewind_backup='', updated_at=?"
                " WHERE session_key=?", (_now(), session_key))
            self._conn.commit()
        return cur.rowcount

    def list_forks(self, session_key: str) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM sessions WHERE forked_from=?"
                " ORDER BY updated_at DESC", (session_key,)).fetchall()
        return [dict(r) for r in rows]

    def sessions_in_chat(self, bot_id: str, chat_id: str) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM sessions WHERE bot_id=? AND chat_id=?"
                " ORDER BY updated_at DESC", (bot_id, chat_id)).fetchall()
        return [dict(r) for r in rows]

    def latest_active_session(self, bot_id: str,
                              chat_id: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM sessions WHERE bot_id=? AND chat_id=?"
                " AND archived_at=0 AND COALESCE(suspended,0)=0"
                " ORDER BY updated_at DESC LIMIT 1",
                (bot_id, chat_id)).fetchone()
        return dict(row) if row else None

    def dismiss_all_chat(self, bot_id: str, chat_id: str) -> list[str]:
        keys = [s["session_key"] for s in self.sessions_in_chat(bot_id, chat_id)]
        with self._lock:
            self._conn.execute(
                "UPDATE sessions SET archived_at=?, attention='',"
                " updated_at=? WHERE bot_id=? AND chat_id=?",
                (_now(), _now(), bot_id, chat_id))
            self._conn.commit()
        return keys

    def latest_running_task(self, session_key: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM tasks WHERE session_key=?"
                " AND status IN ('running','processing','queued')"
                " ORDER BY created_at DESC LIMIT 1", (session_key,)).fetchone()
        return dict(row) if row else None

    # -- v16: multi-question ask ----------------------------------------------
    def set_task_ask(self, task_id: str, ask: dict) -> None:
        self.update_task(task_id, ask_json=json.dumps(ask, ensure_ascii=False))

    def get_task_ask(self, task_id: str) -> dict | None:
        task = self.get_task(task_id)
        if not task or not task.get("ask_json"):
            return None
        try:
            return json.loads(task["ask_json"])
        except ValueError:
            return None

    def answer_task_ask(self, task_id: str, value) -> tuple[bool, dict, bool]:
        """Answer the current ask question. Returns (accepted, ask, done).

        Single-question asks (legacy {question, options}) keep working:
        they are normalized to one choice question on first answer."""
        ask = self.get_task_ask(task_id)
        if not ask or ask.get("status") != "pending":
            return False, ask or {}, False
        questions = ask.get("questions")
        if not questions:
            questions = [{"key": "choice", "question": ask.get("question", ""),
                          "type": "choice",
                          "options": ask.get("options") or []}]
            ask["questions"] = questions
            ask.setdefault("answers", {})
            ask.setdefault("idx", 0)
        idx = int(ask.get("idx") or 0)
        if idx >= len(questions):
            return False, ask, True
        q = questions[idx]
        qtype = q.get("type") or "choice"
        if qtype == "choice":
            if str(value) not in [str(o) for o in (q.get("options") or [])]:
                return False, ask, False
            answer = str(value)
        elif qtype == "number":
            try:
                answer = float(str(value).strip())
                if answer == int(answer):
                    answer = int(answer)
            except (TypeError, ValueError):
                return False, ask, False
        else:
            answer = str(value).strip()
            if not answer:
                return False, ask, False
        answers = ask.setdefault("answers", {})
        answers[q.get("key") or f"q{idx}"] = answer
        ask["idx"] = idx + 1
        done = ask["idx"] >= len(questions)
        if done:
            ask["status"] = "answered"
            ask["answered_at"] = _now()
            ask["choice"] = answers.get("choice", "")
        self.set_task_ask(task_id, ask)
        return True, ask, done

    def set_pending_ask(self, session_key: str, task_id: str) -> None:
        self.update_session(session_key,
                            pending_ask_json=json.dumps({"task_id": task_id}))

    def get_pending_ask(self, session_key: str) -> dict | None:
        sess = self.get_session(session_key) or {}
        try:
            data = json.loads(sess.get("pending_ask_json") or "{}")
        except ValueError:
            return None
        return data if data.get("task_id") else None

    def clear_pending_ask(self, session_key: str) -> None:
        self.update_session(session_key, pending_ask_json="")

    # -- v16: botconfig / clone / observe / reindex ---------------------------
    def get_botconfig(self, bot_id: str) -> dict:
        cfg = self.get_setting(f"botconfig:{bot_id}", {}) or {}
        return cfg if isinstance(cfg, dict) else {}

    def set_botconfig(self, bot_id: str, key: str, value) -> dict:
        cfg = self.get_botconfig(bot_id)
        cfg[key] = value
        self.set_setting(f"botconfig:{bot_id}", cfg)
        return cfg

    def clone_bot(self, bot_id: str) -> dict | None:
        src = self.get_bot(bot_id, masked=False)
        if not src:
            return None
        clone = dict(src)
        clone.pop("id", None)
        clone.pop("app_secret_masked", None)
        clone.pop("has_secret", None)
        clone["name"] = (src.get("name") or "bot") + "-clone"
        clone["app_id"] = ""
        clone["app_secret"] = ""
        clone["bot_open_id"] = ""
        clone["enabled"] = False
        new_bot = self.upsert_bot(clone)
        new_id = new_bot["id"]
        for cs in self.list_chat_settings(bot_id):
            fields = {c: cs.get(c) for c in self.CHAT_SETTING_COLS}
            self.set_chat_setting(new_id, cs["chat_id"], **fields)
        for preset in self.list_presets(bot_id):
            self.save_preset(new_id, preset["chat_id"], preset["name"], preset)
        return new_bot

    def list_presets(self, bot_id: str, chat_id: str = "") -> list[dict]:
        with self._lock:
            if chat_id:
                rows = self._conn.execute(
                    "SELECT * FROM presets WHERE bot_id=? AND chat_id=?"
                    " ORDER BY name", (bot_id, chat_id)).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM presets WHERE bot_id=? ORDER BY chat_id, name",
                    (bot_id,)).fetchall()
        return [dict(r) for r in rows]

    def reindex_topics(self) -> dict:
        """Backfill missing session titles from first user turns; returns
        index counts (botmux topic-index parity, lite)."""
        fixed = 0
        with self._lock:
            rows = self._conn.execute(
                "SELECT session_key FROM sessions WHERE title=''").fetchall()
            for (key,) in rows:
                turn = self._conn.execute(
                    "SELECT content FROM turns WHERE session_key=?"
                    " AND role='user' AND content<>'' ORDER BY turn_index LIMIT 1",
                    (key,)).fetchone()
                if turn and turn[0]:
                    self._conn.execute(
                        "UPDATE sessions SET title=? WHERE session_key=?",
                        (turn[0].strip().splitlines()[0][:40], key))
                    fixed += 1
            total_sessions = self._conn.execute(
                "SELECT COUNT(*) FROM sessions").fetchone()[0]
            total_turns = self._conn.execute(
                "SELECT COUNT(*) FROM turns").fetchone()[0]
            total_tags = self._conn.execute(
                "SELECT COUNT(*) FROM session_tags").fetchone()[0]
            self._conn.commit()
        return {"titles_fixed": fixed, "sessions": total_sessions,
                "turns": total_turns, "tags": total_tags}

    def observe_snapshot(self) -> dict:
        with self._lock:
            tasks = self._conn.execute(
                "SELECT status, COUNT(*) FROM tasks GROUP BY status").fetchall()
            sessions = self._conn.execute(
                "SELECT COUNT(*), SUM(archived_at>0), SUM(attention<>''),"
                " SUM(COALESCE(suspended,0)>0) FROM sessions").fetchone()
            sched = self._conn.execute(
                "SELECT COUNT(*), MIN(next_run_at) FROM schedules"
                " WHERE enabled=1 AND next_run_at>0").fetchone()
            board = self._conn.execute(
                "SELECT status, COUNT(*) FROM board_entries GROUP BY status").fetchall()
            grants = self._conn.execute(
                "SELECT COUNT(*) FROM grants WHERE revoked=0").fetchone()[0]
            recent = self._conn.execute(
                "SELECT id, status, session_key, created_at FROM tasks"
                " ORDER BY created_at DESC LIMIT 5").fetchall()
        return {
            "tasks": {r[0]: r[1] for r in tasks},
            "sessions": {"total": sessions[0] or 0,
                         "archived": sessions[1] or 0,
                         "attention": sessions[2] or 0,
                         "suspended": sessions[3] or 0},
            "schedules": {"enabled": sched[0] or 0, "next_run_at": sched[1]},
            "board": {r[0]: r[1] for r in board},
            "grants_active_rows": grants,
            "recent_tasks": [dict(r) for r in recent],
        }
