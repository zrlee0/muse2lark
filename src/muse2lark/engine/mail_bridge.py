"""Mail-bridge engine: the legitimate Muse route.

Flow: task -> tasks table + outbox/<task_id>.json (addressed to Muse's
mailbox your-muse@example.com) -> Muse-side poller (a Muse cron on the same
machine, or the user forwarding the outbox mail) does the work -> reply is
injected via POST /admin/tasks/{id}/reply -> this engine returns it.

Latency is minutes, not streaming seconds. The Feishu card says so honestly.
Only allowlisted senders reach this engine (enforced before submit).
"""
from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path

from .base import Engine, EngineError, EngineResult


class MailBridgeEngine(Engine):
    engine_id = "mail_bridge"

    def __init__(self, db, outbox_dir: Path, muse_mail: str = "your-muse@example.com",
                 timeout: int = 3600, poll_interval: float = 0.25):
        self.db = db
        self.outbox_dir = Path(outbox_dir)
        self.outbox_dir.mkdir(parents=True, exist_ok=True)
        self.muse_mail = muse_mail
        self.timeout = timeout
        self.poll_interval = poll_interval

    async def run(self, *, prompt, mode, attachments, stop_event, emit,
                  aspect_ratio="", duration=0, session_key="", user_open_id=""):
        task_id = await asyncio.to_thread(
            self.db.create_task, "feishu", "mail_bridge", prompt, session_key, self.engine_id)
        payload = {
            "task_id": task_id,
            "to": self.muse_mail,
            "subject": f"[muse2lark:{task_id}] 飞书任务",
            "from_feishu_user": user_open_id,
            "session_key": session_key,
            "mode": mode,
            "aspect_ratio": aspect_ratio,
            "duration": duration,
            "attachments": [{k: v for k, v in a.items() if k != "data"} for a in (attachments or [])],
            "body": prompt,
            "reply_via": f"POST /admin/tasks/{task_id}/reply  {{\"text\": \"...\", \"media\": []}}",
            "steer_note": "回复前 GET /admin/tasks/{id} 检查 steer_json：有 seen=false 的插话时把要求并入回复，并在 reply 里带 steer_seen:[id,...]；没带会被自动跟进一轮。",
            "created_at": time.time(),
        }
        out_path = self.outbox_dir / f"{task_id}.json"
        await asyncio.to_thread(out_path.write_text,
                                json.dumps(payload, ensure_ascii=False, indent=2), "utf-8")
        await asyncio.to_thread(self.db.update_task, task_id, status="running",
                                progress="已投递到 Muse 邮件桥 outbox，等待回复")
        await emit("已投递给 Muse，等待接单…（异步通道，通常半分钟左右）")
        deadline = time.monotonic() + self.timeout
        last_progress = ""
        last_steps_json = ""
        ask_announced = False
        claimed_announced = False
        followups = 0
        while time.monotonic() < deadline:
            if stop_event.is_set():
                await asyncio.to_thread(self.db.update_task, task_id, status="stopped")
                return EngineResult(text="已取消等待。", engine_id=self.engine_id)
            # Steer: fold mid-turn interjections into this task.
            if session_key:
                steers = await asyncio.to_thread(
                    self.db.consume_steers, session_key, task_id)
                if steers:
                    await asyncio.to_thread(self.db.append_task_steer, task_id, steers)
                    joined = "；".join(s["text"] for s in steers)
                    await emit(f"📩 收到插话：{joined}\n正在把补充带进当前任务…")
            task = await asyncio.to_thread(self.db.get_task, task_id)
            if task and task.get("status") == "processing" and not claimed_announced:
                claimed_announced = True
                await emit("Muse 已接单，正在处理…")
            progress = (task or {}).get("progress") or ""
            steps = None
            steps_json = (task or {}).get("steps_json") or ""
            if steps_json and steps_json != last_steps_json:
                last_steps_json = steps_json
                try:
                    steps = json.loads(steps_json)
                except ValueError:
                    steps = None
            ask_json = (task or {}).get("ask_json") or ""
            if ask_json and not ask_announced:
                try:
                    if json.loads(ask_json).get("status") == "pending":
                        ask_announced = True
                        await emit("⏳ 等待你在确认卡上点选…", steps=steps)
                        steps = None
                except ValueError:
                    pass
            if progress and progress != last_progress and "已投递" not in progress:
                last_progress = progress
                await emit(f"Muse 处理中：{progress}", steps=steps)
            elif steps is not None:
                await emit(last_progress and f"Muse 处理中：{last_progress}" or "Muse 已接单，正在处理…",
                           steps=steps)
            if task and task.get("status") == "completed" and task.get("result_json"):
                result = json.loads(task["result_json"])
                text = result.get("text", "")
                # Steers the processor never saw get a follow-up round so
                # an interjection is never silently dropped.
                unseen = []
                try:
                    entries = json.loads(task.get("steer_json") or "[]")
                    unseen = [e["text"] for e in entries if not e.get("seen")]
                except ValueError:
                    pass
                if session_key:
                    late = await asyncio.to_thread(
                        self.db.consume_steers, session_key, task_id)
                    unseen.extend(s["text"] for s in late)
                if unseen and followups < 3:
                    followups += 1
                    await emit("📩 插话已收到，正在按补充要求更新回复…")
                    follow_prompt = (
                        "[插话跟进]\n用户在任务进行中补充："
                        + "；".join(unseen)
                        + f"\n\n原任务：{prompt}\n\n上一轮回复：{text}"
                        + "\n\n请结合补充要求，给出更新后的完整回复（不要只回补充部分）。")
                    task_id = await asyncio.to_thread(
                        self.db.create_task, "feishu", "mail_bridge",
                        follow_prompt, session_key, self.engine_id)
                    payload2 = {**payload, "task_id": task_id, "body": follow_prompt,
                                "reply_via": f"POST /admin/tasks/{task_id}/reply  "
                                             "{\\\"text\\\": \\\"...\\\", \\\"media\\\": []}",
                                "created_at": time.time()}
                    out2 = self.outbox_dir / f"{task_id}.json"
                    await asyncio.to_thread(
                        out2.write_text,
                        json.dumps(payload2, ensure_ascii=False, indent=2), "utf-8")
                    await asyncio.to_thread(self.db.update_task, task_id,
                                            status="running", progress="插话跟进中")
                    last_progress = ""
                    last_steps_json = ""
                    ask_announced = False
                    claimed_announced = False
                    continue
                await emit(text)
                return EngineResult(text=text, media=result.get("media", []),
                                    engine_id=self.engine_id,
                                    suggestions=result.get("suggestions", []) or [],
                                    done=bool(result.get("done")),
                                    alert=bool(result.get("alert")),
                                    diff=str(result.get("diff") or ""),
                                    chart=result.get("chart") if isinstance(result.get("chart"), dict) else None,
                                    urgent=str(result.get("urgent") or ""),
                                    layout=str(result.get("layout") or ""))
            if task and task.get("status") == "failed":
                raise EngineError(task.get("error") or "mail bridge task failed")
            await asyncio.sleep(self.poll_interval)
        await asyncio.to_thread(self.db.update_task, task_id, status="failed",
                                error="mail bridge timeout")
        raise EngineError("等待 Muse 回复超时，任务仍保留在 outbox，可稍后重试。")

    async def health(self) -> dict:
        pending = await asyncio.to_thread(self.db.pending_mail_tasks)
        return {"engine_id": self.engine_id, "ok": True,
                "muse_mail": self.muse_mail, "pending": len(pending)}
