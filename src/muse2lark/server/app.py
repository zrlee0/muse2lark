"""HTTP server (stdlib ThreadingHTTPServer bridged to the main asyncio loop).

Auth: Bearer / x-api-key (hmac compare) for APIs; HttpOnly SameSite=Strict
session cookie for the web console. API keys never travel in URL queries.
No /v1/* Muse-impersonation endpoints are exposed.
"""
from __future__ import annotations

import asyncio
import json
import logging
import secrets
import time
from http import cookies
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

from ..security import check_api_key, redact_secrets, safe_media_name

WEB_DIR = Path(__file__).resolve().parents[3] / "web"


def _notify_chunks(text: str, limit: int = 3500) -> list[str]:
    """Split long notify text on paragraph boundaries for Feishu."""
    if len(text) <= limit:
        return [text]
    chunks, cur = [], ""
    for para in text.split("\n\n"):
        piece = para if not cur else cur + "\n\n" + para
        if len(piece) <= limit:
            cur = piece
            continue
        if cur:
            chunks.append(cur)
        while len(para) > limit:
            chunks.append(para[:limit])
            para = para[limit:]
        cur = para
    if cur:
        chunks.append(cur)
    return chunks


class AppState:
    def __init__(self, cfg, db, orchestrator, registry=None):
        self.cfg = cfg
        self.db = db
        self.orchestrator = orchestrator
        self.registry = registry
        self.loop: asyncio.AbstractEventLoop | None = None
        self.web_sessions: dict[str, float] = {}

    def run_async(self, coro, timeout: float = 120):
        fut = asyncio.run_coroutine_threadsafe(coro, self.loop)
        return fut.result(timeout=timeout)


def make_handler(state: AppState):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):  # keep logs secret-free and quiet
            pass

        # -- helpers ---------------------------------------------------------
        def _send(self, code: int, body, ctype: str = "application/json", headers=None):
            if isinstance(body, (dict, list)):
                raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            elif isinstance(body, str):
                raw = body.encode("utf-8")
            else:
                raw = body or b""
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(raw)))
            for k, v in (headers or {}).items():
                self.send_header(k, v)
            self.end_headers()
            if raw:
                self.wfile.write(raw)

        def _read_json(self) -> dict:
            length = int(self.headers.get("Content-Length") or 0)
            if length <= 0:
                return {}
            raw = self.rfile.read(length)
            try:
                return json.loads(raw.decode("utf-8")) if raw else {}
            except ValueError:
                return {}

        def _authed(self) -> bool:
            auth = self.headers.get("Authorization", "")
            if auth.lower().startswith("bearer "):
                if check_api_key(auth[7:], state.cfg.api_key):
                    return True
            if check_api_key(self.headers.get("x-api-key", ""), state.cfg.api_key):
                return True
            raw_cookie = self.headers.get("Cookie", "")
            if raw_cookie:
                jar = cookies.SimpleCookie()
                try:
                    jar.load(raw_cookie)
                except cookies.CookieError:
                    return False
                morsel = jar.get("m2l_session")
                if morsel and state.web_sessions.get(morsel.value, 0) > time.time():
                    return True
            return False

        def _require_auth(self) -> bool:
            if self._authed():
                return True
            self._send(401, {"error": "unauthorized"})
            return False

        # -- routes ------------------------------------------------------------
        def do_GET(self):
            path = urlparse(self.path).path
            if path == "/oauth/callback":
                from urllib.parse import parse_qs
                qs = parse_qs(urlparse(self.path).query)
                code = (qs.get("code") or [""])[0]
                oauth_state = (qs.get("state") or [""])[0]
                user_open_id = state.db.get_setting(f"oauth_state:{oauth_state}", "")
                if not code or not user_open_id:
                    return self._send(400, "授权链接无效或已过期，请回飞书重新 /login。",
                                      "text/plain; charset=utf-8")
                bots = state.db.list_bots(masked=False)
                runtime = (state.registry.get(bots[0]["id"])
                           if bots and state.registry else None)
                if runtime is None:
                    return self._send(503, "机器人未就绪，稍后再试。",
                                      "text/plain; charset=utf-8")
                try:
                    token_data = state.run_async(
                        runtime.client.exchange_user_token(code), timeout=30)
                except Exception as exc:
                    return self._send(502, f"换取授权失败：{exc}",
                                      "text/plain; charset=utf-8")
                expires = time.time() + int(token_data.get("expires_in") or 7200)
                state.db.set_user_token(
                    user_open_id, token_data.get("access_token", ""),
                    token_data.get("refresh_token", ""), expires,
                    token_data.get("scope", ""))
                state.db.set_setting(f"oauth_state:{oauth_state}", "")
                return self._send(200, "✅ 授权成功，可以回飞书继续了。",
                                  "text/plain; charset=utf-8")
            if path == "/admin/observe":
                if not self._require_auth():
                    return
                snap = state.db.observe_snapshot()
                snap["service"] = {
                    "engine": state.orchestrator.engine.engine_id,
                    "concurrency": state.orchestrator.concurrency,
                    "active_turns": state.orchestrator.active_count(),
                    "bots_online": len(getattr(state.registry, "runtimes", {}) or {}),
                }
                return self._send(200, snap)
            if path == "/admin/botconfig":
                if not self._require_auth():
                    return
                from urllib.parse import parse_qs
                bot_id = (parse_qs(urlparse(self.path).query).get("bot_id") or [""])[0]
                bots = state.db.list_bots(masked=True)
                bot_id = bot_id or (bots[0]["id"] if bots else "")
                return self._send(200, {"bot_id": bot_id,
                                        "config": state.db.get_botconfig(bot_id),
                                        "concurrency": state.orchestrator.concurrency})
            if path == "/admin/presets/export":
                if not self._require_auth():
                    return
                from urllib.parse import parse_qs
                qs = parse_qs(urlparse(self.path).query)
                bot_id = (qs.get("bot_id") or [""])[0]
                chat_id = (qs.get("chat_id") or [""])[0]
                return self._send(200, {
                    "presets": state.db.list_presets(bot_id, chat_id),
                    "chat_settings": state.db.get_chat_settings(bot_id, chat_id),
                    "role_profiles": state.db.list_role_profiles(bot_id)})
            if path.startswith("/admin/tasks/") and path.endswith("/result"):
                if not self._require_auth():
                    return
                task = state.db.get_task(path[len("/admin/tasks/"):-len("/result")])
                if not task:
                    return self._send(404, {"error": "task not found"})
                try:
                    result = json.loads(task.get("result_json") or "null")
                except ValueError:
                    result = None
                return self._send(200, {"task_id": task["id"],
                                        "status": task.get("status"),
                                        "result": result,
                                        "error": task.get("error") or ""})
            if path.startswith("/admin/tasks/") and path.endswith("/wait"):
                if not self._require_auth():
                    return
                from urllib.parse import parse_qs
                task_id = path[len("/admin/tasks/"):-len("/wait")]
                try:
                    timeout = float((parse_qs(urlparse(self.path).query).get(
                        "timeout") or ["60"])[0])
                except ValueError:
                    timeout = 60.0
                timeout = max(0.0, min(120.0, timeout))
                deadline = time.time() + timeout
                task = state.db.get_task(task_id)
                if not task:
                    return self._send(404, {"error": "task not found"})
                while task.get("status") not in ("completed", "failed", "stopped") \
                        and time.time() < deadline:
                    time.sleep(0.5)
                    task = state.db.get_task(task_id)
                try:
                    result = json.loads(task.get("result_json") or "null")
                except ValueError:
                    result = None
                return self._send(200, {"task_id": task_id,
                                        "status": task.get("status"),
                                        "result": result,
                                        "timed_out": task.get("status") not in (
                                            "completed", "failed", "stopped")})
            if path == "/healthz":
                return self._send(200, {"ok": True, "service": "muse2lark"})
            if path == "/readyz":
                try:
                    state.db.list_sessions()
                    return self._send(200, {"ok": True, "engine": state.orchestrator.engine.engine_id})
                except Exception as exc:
                    return self._send(503, {"ok": False, "error": redact_secrets(str(exc))})
            if path in ("/", "/index.html"):
                return self._static("index.html", "text/html; charset=utf-8")
            if path == "/app.js":
                return self._static("app.js", "application/javascript; charset=utf-8")
            if path == "/styles.css":
                return self._static("styles.css", "text/css; charset=utf-8")
            if path == "/admin/bots":
                if not self._require_auth():
                    return
                return self._send(200, {"bots": state.db.list_bots(masked=True)})
            if path == "/admin/seen-senders":
                if not self._require_auth():
                    return
                return self._send(200, {"senders": state.db.seen_senders()})
            if path == "/admin/sessions":
                if not self._require_auth():
                    return
                return self._send(200, {"sessions": state.db.sessions_enriched()})
            if path == "/admin/stats":
                if not self._require_auth():
                    return
                import datetime as _dt
                day_start = _dt.datetime.now(
                    _dt.timezone(_dt.timedelta(hours=8))).replace(
                    hour=0, minute=0, second=0, microsecond=0).timestamp()
                stats = state.db.stats(day_start)
                heartbeat_age = None
                try:
                    hb = state.cfg.data_dir.parent / "standby-heartbeat.txt"
                    heartbeat_age = round(time.time() - hb.stat().st_mtime, 1)
                except OSError:
                    pass
                stats["service"] = {
                    "engine": state.orchestrator.engine.engine_id,
                    "heartbeat_age_s": heartbeat_age,
                    "bots_online": len(getattr(state.registry, "runtimes", {}) or {}),
                }
                return self._send(200, stats)
            if path.startswith("/admin/sessions/") and path.endswith("/insight"):
                if not self._require_auth():
                    return
                from urllib.parse import unquote
                key = unquote(path[len("/admin/sessions/"):-len("/insight")])
                return self._send(200, state.db.session_insight(key))
            if path == "/admin/schedules":
                if not self._require_auth():
                    return
                return self._send(200, {"schedules": state.db.list_schedules("")})
            if path == "/admin/search":
                if not self._require_auth():
                    return
                from urllib.parse import parse_qs
                q = (parse_qs(urlparse(self.path).query).get("q") or [""])[0]
                return self._send(200, {"results": state.db.search_turns(q, 30) if q else []})
            if path == "/admin/webhooks":
                if not self._require_auth():
                    return
                return self._send(200, {"webhooks": state.db.list_webhooks()})
            if path.startswith("/admin/sessions/") and path.endswith("/turns"):
                if not self._require_auth():
                    return
                key = path[len("/admin/sessions/"):-len("/turns")]
                from urllib.parse import unquote
                return self._send(200, {"turns": state.db.history(unquote(key), 50)})
            if path == "/admin/tasks":
                if not self._require_auth():
                    return
                from urllib.parse import parse_qs
                q = (parse_qs(urlparse(self.path).query).get("q") or [""])[0]
                tasks = state.db.list_tasks(100)
                if q:
                    tasks = [t for t in tasks if q in (t.get("prompt") or "")]
                for t in tasks:
                    t["prompt"] = (t.get("prompt") or "")[:300]
                return self._send(200, {"tasks": tasks})
            if path.startswith("/admin/tasks/"):
                if not self._require_auth():
                    return
                task = state.db.get_task(path[len("/admin/tasks/"):])
                if not task:
                    return self._send(404, {"error": "task not found"})
                out = dict(task)
                for k in ("steps_json", "ask_json"):
                    try:
                        out[k.replace("_json", "")] = json.loads(out.get(k) or "null")
                    except ValueError:
                        out[k.replace("_json", "")] = None
                return self._send(200, {"task": out})
            if path == "/admin/outbox":
                if not self._require_auth():
                    return
                return self._send(200, {"pending": state.db.pending_mail_tasks()})
            if path == "/admin/media":
                if not self._require_auth():
                    return
                files = []
                if state.cfg.media_dir.is_dir():
                    files = [{"name": p.name, "size": p.stat().st_size}
                             for p in sorted(state.cfg.media_dir.iterdir()) if p.is_file()]
                return self._send(200, {"media": files})
            if path.startswith("/admin/media/"):
                if not self._require_auth():
                    return
                name = path[len("/admin/media/"):]
                if not safe_media_name(name):
                    return self._send(400, {"error": "bad media name"})
                target = (state.cfg.media_dir / name).resolve()
                if state.cfg.media_dir.resolve() not in target.parents and target.parent != state.cfg.media_dir.resolve():
                    return self._send(400, {"error": "path escape rejected"})
                if not target.is_file():
                    return self._send(404, {"error": "not found"})
                ctype = "image/svg+xml" if name.endswith(".svg") else "application/octet-stream"
                return self._send(200, target.read_bytes(), ctype)
            if path == "/admin/settings":
                if not self._require_auth():
                    return
                return self._send(200, {"engine_mode": state.cfg.engine_mode,
                                        "queue_limit": state.cfg.queue_limit,
                                        "max_history_turns": state.cfg.max_history_turns})
            return self._send(404, {"error": "not found"})

        def _static(self, name: str, ctype: str):
            target = WEB_DIR / name
            if not target.is_file():
                return self._send(404, {"error": "web asset missing"})
            return self._send(200, target.read_bytes(), ctype)

        def do_POST(self):
            path = urlparse(self.path).path
            if path == "/admin/login":
                body = self._read_json()
                if check_api_key(body.get("api_key", ""), state.cfg.api_key):
                    token = secrets.token_urlsafe(32)
                    state.web_sessions[token] = time.time() + 12 * 3600
                    return self._send(200, {"ok": True}, headers={
                        "Set-Cookie": f"m2l_session={token}; HttpOnly; SameSite=Strict; Path=/"})
                return self._send(401, {"error": "bad api key"})
            if path == "/admin/logout":
                return self._send(200, {"ok": True}, headers={
                    "Set-Cookie": "m2l_session=; HttpOnly; SameSite=Strict; Path=/; Max-Age=0"})
            if path == "/admin/bots":
                if not self._require_auth():
                    return
                body = self._read_json()
                if not body.get("app_id") or not body.get("app_secret"):
                    return self._send(400, {"error": "app_id and app_secret required"})
                bot = state.db.upsert_bot(body)
                if state.registry:
                    state.registry.refresh()
                return self._send(200, {"bot": bot})
            if path.startswith("/admin/tasks/") and path.endswith("/claim"):
                if not self._require_auth():
                    return
                task_id = path[len("/admin/tasks/"):-len("/claim")]
                if not state.db.get_task(task_id):
                    return self._send(404, {"error": "task not found"})
                if state.db.claim_task(task_id):
                    state.db.update_task(task_id, progress="已接单")
                    return self._send(200, {"ok": True, "claimed": True, "task_id": task_id})
                return self._send(409, {"ok": False, "claimed": False,
                                        "error": "already claimed or not running"})
            if path.startswith("/admin/tasks/") and path.endswith("/progress"):
                if not self._require_auth():
                    return
                task_id = path[len("/admin/tasks/"):-len("/progress")]
                body = self._read_json()
                if not state.db.get_task(task_id):
                    return self._send(404, {"error": "task not found"})
                fields = {"progress": str(body.get("progress", ""))[:2000]}
                steps = body.get("steps")
                if isinstance(steps, list):
                    clean = [{"label": str(s.get("label", ""))[:80],
                              "status": s.get("status") if s.get("status") in
                              ("done", "doing", "todo", "failed") else "todo"}
                             for s in steps[:12] if isinstance(s, dict) and s.get("label")]
                    fields["steps_json"] = json.dumps(clean, ensure_ascii=False)
                state.db.update_task(task_id, **fields)
                attention = body.get("attention")
                if isinstance(attention, dict):
                    task_row = state.db.get_task(task_id)
                    if task_row and task_row.get("session_key"):
                        kind = str(attention.get("kind", "blocked"))[:20]
                        reason = str(attention.get("reason", ""))[:150]
                        state.db.set_attention(
                            task_row["session_key"], f"{kind}: {reason}" if reason else kind)
                seen = body.get("steer_seen")
                if isinstance(seen, list):
                    state.db.mark_steer_seen(task_id, [str(s) for s in seen])
                return self._send(200, {"ok": True, "task_id": task_id})
            if path.startswith("/admin/tasks/") and path.endswith("/reply"):
                if not self._require_auth():
                    return
                task_id = path[len("/admin/tasks/"):-len("/reply")]
                body = self._read_json()
                task = state.db.get_task(task_id)
                if not task:
                    return self._send(404, {"error": "task not found"})
                from ..engine.media_safety import MediaPathError, resolve_media_entries
                try:
                    media = resolve_media_entries(body.get("media", []), state.cfg.media_dir)
                except MediaPathError as exc:
                    return self._send(422, {"error": "media_path_invalid",
                                            "media_index": getattr(exc, "index", -1),
                                            "name": exc.name, "reason": exc.reason})
                suggestions = [str(s)[:500] for s in (body.get("suggestions") or [])
                               if str(s).strip()][:3]
                urgent = str(body.get("urgent") or "")
                if body.get("urgent") is True:
                    urgent = "app"
                if urgent not in ("", "app", "sms", "phone"):
                    return self._send(422, {"error": "urgent must be app|sms|phone"})
                chart = body.get("chart") if isinstance(body.get("chart"), dict) else None
                result = {"text": body.get("text", ""), "media": media,
                          "suggestions": suggestions,
                          "done": bool(body.get("done")),
                          "alert": bool(body.get("alert")),
                          "diff": str(body.get("diff") or "")[:20000],
                          "chart": chart, "urgent": urgent,
                          "layout": str(body.get("layout") or "")}
                if body.get("dry_run"):
                    from ..feishu.card_builder import status_card
                    checks = [f"media ok ({len(media)})"]
                    card, spilled = status_card(
                        "completed", result["text"] or "（空）",
                        session_key=task.get("session_key", ""),
                        suggestions=suggestions, diff=result["diff"],
                        chart=chart, layout=result["layout"])
                    size = len(json.dumps(card, ensure_ascii=False).encode("utf-8"))
                    checks.append(f"card renders ({size} bytes)")
                    checks.append("card spills to .md" if spilled else "card within budget")
                    if urgent:
                        checks.append(f"urgent={urgent} (sent after real reply)")
                    return self._send(200, {"ok": True, "dry_run": True,
                                            "task_id": task_id, "checks": checks})
                seen = body.get("steer_seen")
                if isinstance(seen, list):
                    state.db.mark_steer_seen(task_id, [str(s) for s in seen])
                summary = str(body.get("summary") or "").strip()
                if summary and task.get("session_key"):
                    state.db.set_session_summary(task["session_key"], summary)
                    sess = state.db.get_session(task["session_key"]) or {}
                    state.db.add_memory_note(task["session_key"],
                                             sess.get("chat_id", ""),
                                             summary[:800], "summary")
                    try:
                        note_file = state.cfg.data_dir / "memory-notes.md"
                        with note_file.open("a", encoding="utf-8") as fh:
                            fh.write(f"\n## {time.strftime('%Y-%m-%d %H:%M')} "
                                     f"{sess.get('title') or task['session_key']}\n"
                                     f"{summary[:800]}\n")
                    except OSError:
                        pass
                state.db.update_task(task_id, status="completed",
                                     result_json=json.dumps(result, ensure_ascii=False))
                return self._send(200, {"ok": True, "task_id": task_id})
            if path.startswith("/admin/tasks/") and path.endswith("/ask"):
                if not self._require_auth():
                    return
                task_id = path[len("/admin/tasks/"):-len("/ask")]
                body = self._read_json()
                task = state.db.get_task(task_id)
                if not task:
                    return self._send(404, {"error": "task not found"})
                questions = body.get("questions")
                if isinstance(questions, list) and questions:
                    clean = []
                    for i, q in enumerate(questions[:6]):
                        if not isinstance(q, dict) or not str(q.get("question", "")).strip():
                            return self._send(422, {"error": f"questions[{i}] needs question"})
                        qtype = q.get("type") or "choice"
                        if qtype not in ("choice", "text", "number"):
                            return self._send(422, {"error": f"questions[{i}] bad type"})
                        options = [str(o)[:60] for o in (q.get("options") or [])
                                   if str(o).strip()][:4]
                        if qtype == "choice" and len(options) < 2:
                            return self._send(422, {"error": f"questions[{i}] needs >=2 options"})
                        clean.append({"key": str(q.get("key") or f"q{i}")[:40],
                                      "question": str(q["question"])[:1000],
                                      "type": qtype, "options": options})
                    ask = {"questions": clean, "answers": {}, "idx": 0,
                           "status": "pending", "asked_at": time.time(),
                           "question": clean[0]["question"],
                           "options": clean[0]["options"]}
                else:
                    question = str(body.get("question", ""))[:1000]
                    options = [str(o)[:60] for o in (body.get("options") or [])
                               if str(o).strip()][:4]
                    if not question or len(options) < 2:
                        return self._send(422, {"error": "question and >=2 options required"})
                    ask = {"question": question, "options": options,
                           "status": "pending", "choice": "",
                           "asked_at": time.time(),
                           "questions": [{"key": "choice", "question": question,
                                          "type": "choice", "options": options}],
                           "answers": {}, "idx": 0}
                state.db.set_task_ask(task_id, ask)
                session_key = task.get("session_key", "")
                parts = session_key.split(":", 2)
                bot_id = parts[0] if parts else ""
                chat_id = parts[1] if len(parts) > 1 else ""
                runtime = state.registry.get(bot_id) if hasattr(state, "registry") else None
                if runtime is None or not chat_id:
                    return self._send(503, {"error": "bot runtime unavailable"})
                try:
                    sent = state.run_async(
                        runtime._send_ask_question(session_key, task_id, chat_id),
                        timeout=30)
                except Exception as exc:
                    return self._send(502, {"error": f"ask card send failed: {exc}"})
                if not sent:
                    return self._send(502, {"error": "ask card send failed"})
                return self._send(200, {"ok": True, "task_id": task_id,
                                        "status": "pending",
                                        "questions": len(ask["questions"])})
            if path.startswith("/admin/sessions/") and (
                    path.endswith("/archive") or path.endswith("/restore")
                    or path.endswith("/lock") or path.endswith("/locate")):
                if not self._require_auth():
                    return
                from urllib.parse import unquote
                action = path.rsplit("/", 1)[-1]
                key = unquote(path[len("/admin/sessions/"):-(len(action) + 1)])
                session = state.db.get_session(key)
                if not session:
                    return self._send(404, {"error": "session not found"})
                if action == "archive":
                    state.db.archive_session(key)
                    return self._send(200, {"ok": True})
                if action == "restore":
                    state.db.restore_session(key)
                    return self._send(200, {"ok": True})
                if action == "lock":
                    body = self._read_json()
                    state.db.set_session_locked(key, bool(body.get("locked", True)))
                    return self._send(200, {"ok": True})
                runtime = state.registry.get(session.get("bot_id", "")) \
                    if hasattr(state, "registry") and state.registry else None
                if runtime is None:
                    return self._send(503, {"error": "bot runtime unavailable"})
                owner = (runtime.bot.get("admin_users") or [""])[0]
                text = (f'<at user_id="{owner}"></at> 📍 你定位的会话在这里。'
                        if owner else "📍 你定位的会话在这里。")
                try:
                    state.run_async(runtime.client.send_text(
                        session.get("chat_id", ""), text,
                        session.get("anchor_id", ""),
                        reply_in_thread=session.get("chat_type") == "group"), timeout=30)
                except Exception as exc:
                    return self._send(502, {"error": f"locate failed: {exc}"})
                return self._send(200, {"ok": True})
            if path.startswith("/admin/schedules/"):
                if not self._require_auth():
                    return
                action = path.rsplit("/", 1)[-1]
                sched_id = path[len("/admin/schedules/"):-(len(action) + 1)]
                sched = state.db.get_schedule(sched_id)
                if not sched:
                    return self._send(404, {"error": "schedule not found"})
                if action == "pause":
                    state.db.update_schedule(sched_id, enabled=0)
                elif action == "resume":
                    from ..session.schedules import compute_next_run
                    state.db.update_schedule(sched_id, enabled=1,
                                             next_run_at=compute_next_run(sched))
                elif action == "delete":
                    state.db.delete_schedule(sched_id)
                elif action == "run":
                    runtime = state.registry.get(sched.get("bot_id", "")) \
                        if hasattr(state, "registry") and state.registry else None
                    if runtime is None:
                        return self._send(503, {"error": "bot runtime unavailable"})
                    state.run_async(runtime.run_scheduled(sched), timeout=900)
                else:
                    return self._send(404, {"error": "unknown action"})
                return self._send(200, {"ok": True})
            if path.startswith("/admin/tasks/") and path.endswith("/retry"):
                if not self._require_auth():
                    return
                task_id = path[len("/admin/tasks/"):-len("/retry")]
                task = state.db.get_task(task_id)
                if not task or not task.get("session_key"):
                    return self._send(404, {"error": "task not found"})
                record = state.db.latest_card(task["session_key"])
                if not record or not record.get("question"):
                    return self._send(422, {"error": "no card to retry"})
                runtime = state.registry.get(record.get("bot_id", "")) \
                    if hasattr(state, "registry") and state.registry else None
                if runtime is None:
                    return self._send(503, {"error": "bot runtime unavailable"})
                state.run_async(runtime._rerun(
                    record, record.get("user_open_id", "")), timeout=900)
                return self._send(200, {"ok": True})
            if path == "/admin/webhooks":
                if not self._require_auth():
                    return
                body = self._read_json()
                session = state.db.get_session(str(body.get("session_key", "")))
                if not session:
                    return self._send(422, {"error": "session_key required"})
                wh = state.db.create_webhook(
                    session.get("bot_id", ""), session["session_key"],
                    session.get("chat_id", ""), session.get("chat_type", "p2p"),
                    session.get("anchor_id", ""),
                    (state.db.get_bot(session.get("bot_id", ""), masked=False)
                     or {}).get("admin_users", [""])[0] if session.get("bot_id") else "",
                    str(body.get("label", ""))[:60])
                return self._send(200, {"ok": True, "webhook": wh})
            if path.startswith("/admin/webhooks/") and path.endswith("/delete"):
                if not self._require_auth():
                    return
                wh_id = path[len("/admin/webhooks/"):-len("/delete")]
                return self._send(200, {"ok": state.db.delete_webhook(wh_id)})
            if path.startswith("/webhook/"):
                token = path[len("/webhook/"):]
                wh = state.db.webhook_by_token(token)
                if not wh:
                    return self._send(404, {"error": "webhook not found"})
                body = self._read_json()
                text = str(body.get("text", "") or "")[:4000]
                if not text:
                    return self._send(422, {"error": "text required"})
                runtime = state.registry.get(wh.get("bot_id", "")) \
                    if hasattr(state, "registry") and state.registry else None
                if runtime is None:
                    return self._send(503, {"error": "bot runtime unavailable"})
                outcome = state.run_async(
                    self._webhook_run(runtime, wh, text), timeout=900)
                return self._send(200, {"ok": True, "status": outcome.get("status")})
            if path == "/admin/sessions":
                if not self._require_auth():
                    return
                body = self._read_json()
                bot_id = str(body.get("bot_id", ""))
                chat_id = str(body.get("chat_id", ""))
                chat_type = str(body.get("chat_type", "p2p"))
                anchor_id = str(body.get("anchor_id") or chat_id)
                if not bot_id or not chat_id:
                    return self._send(422, {"error": "bot_id and chat_id required"})
                if not state.db.get_bot(bot_id, masked=False):
                    return self._send(404, {"error": "bot not found"})
                session_key = f"{bot_id}:{chat_id}:{anchor_id}"
                session = state.db.ensure_session(session_key, bot_id, chat_id,
                                                  chat_type, anchor_id)
                if body.get("title"):
                    state.db.set_session_title(session_key, str(body["title"]))
                    session = state.db.get_session(session_key)
                return self._send(200, {"ok": True, "session": session})
            if path.startswith("/admin/sessions/") and path.endswith("/run"):
                if not self._require_auth():
                    return
                from urllib.parse import unquote
                key = unquote(path[len("/admin/sessions/"):-len("/run")])
                session = state.db.get_session(key)
                if not session:
                    return self._send(404, {"error": "session not found"})
                body = self._read_json()
                text = str(body.get("text", "") or "")[:4000]
                if not text:
                    return self._send(422, {"error": "text required"})
                runtime = state.registry.get(session.get("bot_id", "")) \
                    if hasattr(state, "registry") and state.registry else None
                if runtime is None:
                    return self._send(503, {"error": "bot runtime unavailable"})
                user_open_id = str(body.get("user_open_id") or
                                   (runtime.bot.get("admin_users") or [""])[0])

                async def _run_headless():
                    replies = []

                    async def reply(msg: str) -> None:
                        replies.append(msg)
                    outcome = await state.orchestrator.handle_message(
                        bot=runtime.bot, session_key=key,
                        chat_id=session.get("chat_id", ""),
                        chat_type=session.get("chat_type", "p2p"),
                        anchor_id=session.get("anchor_id", ""),
                        user_open_id=user_open_id, text=text,
                        card=None, reply=reply)
                    return outcome, replies
                try:
                    outcome, replies = state.run_async(_run_headless(), timeout=900)
                except Exception as exc:
                    return self._send(502, {"error": f"run failed: {exc}"})
                return self._send(200, {"ok": True,
                                        "status": outcome.get("status"),
                                        "text": outcome.get("text") or "\n".join(replies),
                                        "media": outcome.get("media", []),
                                        "turn_id": outcome.get("turn_id", "")})
            if path == "/admin/botconfig":
                if not self._require_auth():
                    return
                body = self._read_json()
                bot_id = str(body.get("bot_id", ""))
                key = str(body.get("key", ""))
                if not bot_id or not key:
                    return self._send(422, {"error": "bot_id and key required"})
                cfg = state.db.set_botconfig(bot_id, key, body.get("value"))
                if key == "concurrency":
                    try:
                        state.orchestrator.set_concurrency(int(body.get("value")))
                    except (TypeError, ValueError):
                        return self._send(422, {"error": "concurrency must be int"})
                if key == "media_ttl_hours":
                    state.db.set_setting("media_ttl_hours", body.get("value"))
                if key == "public_base":
                    state.db.set_setting("public_base", body.get("value"))
                return self._send(200, {"ok": True, "config": cfg})
            if path == "/admin/presets/import":
                if not self._require_auth():
                    return
                body = self._read_json()
                bot_id = str(body.get("bot_id", ""))
                chat_id = str(body.get("chat_id", ""))
                if not bot_id or not chat_id:
                    return self._send(422, {"error": "bot_id and chat_id required"})
                count = 0
                for preset in body.get("presets") or []:
                    state.db.save_preset(bot_id, chat_id,
                                         preset.get("name", "导入预设"), preset)
                    count += 1
                for prof in body.get("role_profiles") or []:
                    state.db.save_role_profile(bot_id, prof.get("name", "导入档案"),
                                               prof.get("role_prompt", ""),
                                               prof.get("caps", ""))
                    count += 1
                settings = body.get("chat_settings") or {}
                fields = {k: settings[k] for k in
                          ("mention_mode", "reply_mode", "role_prompt", "role_caps")
                          if settings.get(k)}
                if fields:
                    state.db.set_chat_setting(bot_id, chat_id, **fields)
                return self._send(200, {"ok": True, "imported": count})
            if path == "/admin/bots/clone":
                if not self._require_auth():
                    return
                body = self._read_json()
                clone = state.db.clone_bot(str(body.get("bot_id", "")))
                if not clone:
                    return self._send(404, {"error": "bot not found"})
                return self._send(200, {"ok": True, "bot": clone})
            if path == "/admin/upgrade":
                if not self._require_auth():
                    return
                body = self._read_json()
                outcome = self._do_upgrade(str(body.get("package", "")))
                return self._send(200 if outcome.get("ok") else 422, outcome)
            if path == "/admin/notify":
                # Proactive push to an allowlisted Feishu user (e.g. mirroring
                # Muse's proactive main-chat messages into Feishu).
                if not self._require_auth():
                    return
                body = self._read_json()
                outcome = state.run_async(self._notify(body), timeout=120)
                code = 200 if outcome.get("ok") else int(outcome.get("http", 400))
                return self._send(code, outcome)
            if path == "/api/chat":
                if not self._require_auth():
                    return
                body = self._read_json()
                outcome = state.run_async(self._playground(body), timeout=state.cfg.chat_timeout + 30)
                return self._send(200, outcome)
            if path == "/internal/ws-event":
                # Loopback ingress from the per-bot WS runner process.
                if not self._require_auth():
                    return
                body = self._read_json()
                outcome = state.run_async(self._ws_event(body), timeout=5)
                return self._send(200, outcome)
            if path == "/feishu/event":
                # Simulated/live webhook ingress for testing. Requires API key,
                # or a bot verification token header when configured.
                if not self._authed():
                    return self._send(401, {"error": "unauthorized"})
                body = self._read_json()
                outcome = state.run_async(self._simulated_event(body), timeout=state.cfg.chat_timeout + 60)
                return self._send(200, outcome)
            return self._send(404, {"error": "not found"})

        def do_DELETE(self):
            path = urlparse(self.path).path
            if not self._require_auth():
                return
            if path.startswith("/admin/sessions/"):
                from urllib.parse import unquote
                key = unquote(path[len("/admin/sessions/"):])
                state.db.clear_session(key)
                return self._send(200, {"ok": True})
            return self._send(404, {"error": "not found"})

        def _do_upgrade(self, package: str) -> dict:
            import os
            import shutil
            import subprocess
            import sys
            import threading
            import zipfile
            project_root = Path(__file__).resolve().parents[3]
            files_dir = project_root.parent
            packages = sorted(files_dir.glob("muse2lark-safe-v*.zip"))
            if not package:
                return {"ok": True, "packages": [p.name for p in packages]}
            target = next((p for p in packages if p.name == package), None)
            if target is None:
                return {"ok": False, "error": "package not found"}
            staging = Path("/tmp") / f"muse2lark-upgrade-{int(time.time())}"
            try:
                with zipfile.ZipFile(target) as zf:
                    zf.extractall(staging)
            except Exception as exc:
                return {"ok": False, "error": f"extract failed: {exc}"}
            inner = next((d for d in staging.iterdir()
                          if (d / "src" / "muse2lark").is_dir()), staging)
            env = dict(os.environ)
            env["PYTHONPATH"] = str(inner / "src")
            proc = subprocess.run(
                [sys.executable, "-m", "unittest", "discover", "-s", "tests"],
                cwd=str(inner), env=env, capture_output=True, text=True,
                timeout=600)
            if proc.returncode != 0:
                return {"ok": False, "error": "tests failed in staging",
                        "tail": (proc.stdout + proc.stderr)[-800:]}
            for sub in ("src", "web"):
                src_dir = inner / sub
                if src_dir.is_dir():
                    shutil.copytree(src_dir, project_root / sub,
                                    dirs_exist_ok=True)
            threading.Timer(2.0, lambda: os._exit(0)).start()
            return {"ok": True, "applied": target.name,
                    "note": "service restarting"}

        # -- async bridges ------------------------------------------------------
        async def _webhook_run(self, runtime, wh: dict, text: str) -> dict:
            from ..feishu.streaming_card import StreamingCard
            card = StreamingCard(
                runtime.client, bot=runtime.bot, chat_id=wh["chat_id"],
                reply_to=wh.get("anchor_id", ""),
                reply_in_thread=wh.get("chat_type") == "group",
                session_key=wh["session_key"],
                on_cardkit_disabled=lambda bid: state.db.set_bot_cardkit(bid, False))
            card.question = f"🔗 Webhook：{wh.get('label') or '外部触发'}"
            card.db = state.db
            card.chat_type = wh.get("chat_type", "p2p")
            card.anchor_id = wh.get("anchor_id", "")
            card.user_open_id = wh.get("user_open_id", "")

            async def reply(msg: str) -> None:
                await runtime.client.send_text(
                    wh["chat_id"], msg, wh.get("anchor_id", ""),
                    reply_in_thread=wh.get("chat_type") == "group")

            outcome = await state.orchestrator.handle_message(
                bot=runtime.bot, session_key=wh["session_key"],
                chat_id=wh["chat_id"], chat_type=wh.get("chat_type", "p2p"),
                anchor_id=wh.get("anchor_id", ""),
                user_open_id=wh.get("user_open_id", ""),
                text=text, attachments=[], quoted="", card=card, reply=reply)
            await runtime._deliver_media(outcome, card, wh["chat_id"],
                                         wh.get("anchor_id", ""),
                                         wh.get("chat_type") == "group")
            return outcome

        async def _notify(self, body: dict) -> dict:
            text = str(body.get("text", "") or "")
            image = str(body.get("image", "") or "")
            file_path = str(body.get("file", "") or "")
            audio_path = str(body.get("audio", "") or "")
            # Optional session-targeted delivery (e.g. re-delivering into a
            # group topic whose turn was interrupted by a service restart).
            target_chat = str(body.get("chat_id", "") or "")
            target_reply = str(body.get("reply_to", "") or "")
            target_session = str(body.get("session_key", "") or "")
            if not text and not image and not file_path and not audio_path:
                return {"ok": False, "http": 400,
                        "error": "text, image, file or audio required"}
            bot_id = str(body.get("bot_id", "") or "")
            runtime = state.registry.get(bot_id) if (state.registry and bot_id) else None
            if runtime is None and state.registry and state.registry.runtimes:
                runtime = next(iter(state.registry.runtimes.values()))
            if runtime is not None:
                bot, client = runtime.bot, runtime.client
            else:
                bot = state.db.get_bot(bot_id, masked=False) if bot_id else None
                if bot is None:
                    for cand in state.db.list_bots(masked=False):
                        if cand.get("enabled") and cand.get("app_id") and cand.get("app_secret"):
                            bot = cand
                            break
                if bot is None:
                    return {"ok": False, "http": 503,
                            "error": "no enabled bot with credentials"}
                from ..feishu.client import FeishuClient
                client = FeishuClient(
                    bot.get("app_id", ""), bot.get("app_secret", ""),
                    bot.get("brand", "feishu"),
                    proxy_file=str(state.db.path.parent / "proxy.env"))
            allow = list(bot.get("admin_users") or []) + list(bot.get("allowed_users") or [])
            open_id = str(body.get("open_id", "") or "") or (allow[0] if allow else "")
            if not open_id or (allow and open_id not in allow):
                return {"ok": False, "http": 403,
                        "error": "target open_id not allowlisted"}
            options = [str(o)[:60] for o in (body.get("options") or [])
                       if str(o).strip()][:4]
            # Resolve the p2p session first: decision buttons need it.
            session_key = ""
            for s in state.db.list_sessions():
                if (s.get("bot_id") == bot.get("id")
                        and s.get("chat_type") == "p2p"
                        and s.get("session_key", "").endswith(":" + open_id)):
                    session_key = s["session_key"]
                    break
            sent: list[str] = []
            try:
                if target_chat:
                    if text:
                        for chunk in _notify_chunks(text):
                            sent.append(await client.send_text(
                                target_chat, chunk, target_reply,
                                reply_in_thread=bool(target_reply)))
                elif options and len(options) >= 2 and session_key:
                    from ..feishu.card_builder import ask_card
                    card, _ = ask_card(text or "请选择：", options,
                                       session_key=session_key)
                    sent.append(await client.send_card(
                        open_id, card, receive_id_type="open_id"))
                elif text:
                    for chunk in _notify_chunks(text):
                        sent.append(await client.send_text(
                            open_id, chunk, receive_id_type="open_id"))
                for kind, pth in (("image", image), ("file", file_path),
                                  ("audio", audio_path)):
                    if not pth:
                        continue
                    p = Path(pth).expanduser().resolve()
                    ws = (Path.home() / "workspace").resolve()
                    if ws not in p.parents and p.parent != ws:
                        return {"ok": False, "http": 400,
                                "error": f"{kind} path outside workspace", "sent": sent}
                    if not p.is_file():
                        return {"ok": False, "http": 400,
                                "error": f"{kind} not found", "sent": sent}
                    if target_chat:
                        sent.append(await client.send_media_message(
                            target_chat, kind, p, target_reply,
                            reply_in_thread=bool(target_reply)))
                    else:
                        sent.append(await client.send_media_message(
                            open_id, kind, p, receive_id_type="open_id"))
            except Exception as exc:
                return {"ok": False, "http": 502,
                        "error": redact_secrets(str(exc)), "sent": sent}
            if body.get("record", True):
                if target_session:
                    state.db.add_turn(target_session, open_id, "assistant",
                                      (text or "（发送了媒体）")[:4000],
                                      engine_id="notify")
                elif session_key:
                    note = "[主动同步] " + (text or ("（发送了图片）" if image else "（发送了文件）"))
                    state.db.add_turn(session_key, open_id, "assistant",
                                      note[:4000], engine_id="notify")
            return {"ok": True, "message_ids": sent, "open_id": open_id,
                    "session_key": session_key}

        async def _playground(self, body: dict) -> dict:
            bot = {"id": "playground", "allow_all": True, "admin_users": ["playground"],
                   "allowed_users": [], "default_mode": "auto"}
            chunks: list[str] = []

            class _Card:
                turn_id = ""
                question = ""
                transit_ms = None
                usage = None
                steps = []
                delivered_via = "card"
                _t0 = 0.0
                async def start(self): pass
                async def update(self, text, state="streaming", force=False, steps=None): chunks.append(text)
                async def finalize(self, state, text, timings=None, **kw): chunks.append(text)

            outcome = await state.orchestrator.handle_message(
                bot=bot, session_key="playground:web:playground", chat_id="web",
                chat_type="p2p", anchor_id="playground", user_open_id="playground",
                text=body.get("text", ""), card=_Card())
            outcome["chunks"] = chunks
            return outcome

        async def _ws_event(self, body: dict) -> dict:
            bot_id = body.get("bot_id", "")
            event = body.get("event") or {}
            runtime = state.registry.get(bot_id) if state.registry else None
            if runtime is None:
                return {"ok": False, "error": "unknown bot"}
            if body.get("kind") == "card":
                clicker = ((event.get("operator") or {}).get("open_id") or "")
                return await runtime.handle_card_action(event, clicker)
            # Message turns can run for minutes; accept now, process async.
            task = asyncio.ensure_future(runtime.handle_event(event))

            def _log_done(t):
                exc = t.exception() if not t.cancelled() else None
                if exc is not None:
                    logging.getLogger("muse2lark.app").exception(
                        "ws message handling failed", exc_info=exc)

            task.add_done_callback(_log_done)
            return {"ok": True, "accepted": True}

        async def _simulated_event(self, body: dict) -> dict:
            bot_id = body.get("bot_id", "")
            event = body.get("event") or {}
            runtime = state.registry.get(bot_id) if state.registry else None
            if runtime is not None:
                return await runtime.handle_event(event)
            # No live runtime (offline bot): run parser+orchestrator with a recording card.
            from ..feishu.message_parser import parse_event, should_trigger
            from ..feishu.streaming_card import StreamingCard

            bot = state.db.get_bot(bot_id, masked=False) or {
                "id": bot_id or "sim", "allow_all": True, "admin_users": [],
                "allowed_users": [], "default_mode": "auto", "cardkit_enabled": False,
                "reply_in_thread": True, "topic_follow_without_at": True, "bot_open_id": "ou_bot"}
            p = parse_event(event, bot["id"], bot.get("bot_open_id", ""))
            if p.sender_type == "app":
                return {"status": "ignored", "reason": "app sender"}
            if not state.db.mark_seen(p.bot_id, p.message_id):
                return {"status": "ignored", "reason": "duplicate"}
            if not should_trigger(p):
                return {"status": "ignored", "reason": "no trigger"}

            class _Transport:
                def __init__(self): self.calls = []
                async def send_card(self, chat_id, card, reply_to="", **kw):
                    self.calls.append(("send_card", card)); return "om_sim"
                async def patch_message(self, message_id, card):
                    self.calls.append(("patch", card))
                async def cardkit_create(self, card): raise AssertionError("cardkit disabled in sim")
                async def send_card_id(self, *a, **kw): raise AssertionError
                async def cardkit_update_content(self, *a): raise AssertionError
                async def cardkit_finalize(self, *a): raise AssertionError

            transport = _Transport()
            card = StreamingCard(transport, bot=bot, chat_id=p.chat_id,
                                 session_key=p.session_key)
            replies: list[str] = []

            async def reply(text: str) -> None:
                replies.append(text)

            outcome = await state.orchestrator.handle_message(
                bot=bot, session_key=p.session_key, chat_id=p.chat_id,
                chat_type=p.chat_type, anchor_id=p.anchor_id,
                user_open_id=p.sender_open_id, union_id=p.sender_union_id,
                text=p.text, attachments=[], card=card, reply=reply)
            outcome["replies"] = replies
            outcome["card_calls"] = [c[0] for c in transport.calls]
            return outcome

    return Handler


def serve(state: AppState) -> ThreadingHTTPServer:
    server = ThreadingHTTPServer((state.cfg.host, state.cfg.port), make_handler(state))
    return server
