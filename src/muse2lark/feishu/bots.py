"""Multi-bot registry + optional lark-oapi WebSocket long-connection gateway.

Each enabled bot runs its WSClient in a daemon thread with a private event
loop (lark-oapi's global loop is never shared). Events are handed to the
main asyncio loop via run_coroutine_threadsafe. Card callbacks answer with
a toast synchronously (<3s) and dispatch the real action to the main loop.

If lark-oapi is not installed or credentials are missing, the gateway stays
in offline mode: the HTTP server and simulated-event endpoint still work.
Install the live gateway with: pip install 'muse2lark[feishu]'
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import subprocess
import sys
import time
from pathlib import Path

from .client import FeishuClient
from .message_parser import UNSUPPORTED_REPLY, parse_event, should_trigger
from .streaming_card import StreamingCard
from ..session.prompt_builder import TOPIC_SUMMARY_PROMPT, VOICE_PROMPT

log = logging.getLogger("muse2lark.bots")


def _ws_domain(lark, brand: str) -> str:
    """Pick the WS domain for the installed lark-oapi version.

    Newer lark-oapi exposes FEISHU_DOMAIN/LARK_DOMAIN string constants and
    ws.Client(domain: str); older versions had a lark.Domain enum. Support
    both so an SDK upgrade cannot silently kill the gateway thread.
    """
    domain_cls = getattr(lark, "Domain", None)
    if domain_cls is not None:
        return domain_cls.FEISHU if brand == "feishu" else domain_cls.LARK
    if brand == "feishu":
        return getattr(lark, "FEISHU_DOMAIN", "https://open.feishu.cn")
    return getattr(lark, "LARK_DOMAIN", "https://open.larksuite.com")


def _ws_command(bot_id: str, data_dir: str) -> list[str]:
    return [sys.executable, "-m", "muse2lark.feishu.ws_runner",
            "--bot-id", bot_id, "--data-dir", data_dir]


class BotRuntime:
    def __init__(self, bot: dict, orchestrator, db, main_loop: asyncio.AbstractEventLoop,
                 media_dir: Path | None = None):
        self.bot = bot
        self.orchestrator = orchestrator
        self.db = db
        # Single source of truth is Config.media_dir; db-relative default
        # only for tests/legacy construction.
        self.media_dir = Path(media_dir) if media_dir else db.path.parent / "media"
        self.main_loop = main_loop
        self.client = FeishuClient(bot.get("app_id", ""), bot.get("app_secret", ""),
                                   bot.get("brand", "feishu"),
                                   proxy_file=str(db.path.parent / "proxy.env"))
        self._proc: subprocess.Popen | None = None
        self._retry_cooldown: dict[str, float] = {}
        self._recent_completions: list[tuple[float, str, str]] = []

    # -- event handling (runs on main loop) -----------------------------------
    async def handle_event(self, event: dict) -> dict:
        received_ms = time.time() * 1000
        bot = self.bot
        p = parse_event(event, bot.get("id", ""), bot.get("bot_open_id", ""))
        if p.sender_type == "app":
            return {"status": "ignored", "reason": "app sender"}
        if not await asyncio.to_thread(self.db.mark_seen, p.bot_id, p.message_id):
            return {"status": "ignored", "reason": "duplicate"}
        topic_active = False
        if p.root_id:
            sessions = await asyncio.to_thread(self.db.list_sessions)
            topic_active = any(s["session_key"].endswith(":" + p.root_id) for s in sessions)
        parent_is_bot = False
        quoted = ""
        if p.parent_id:
            try:
                parent = await self.client.get_message(p.parent_id)
                parent_is_bot = (parent.get("sender") or {}).get("id") == bot.get("bot_open_id")
                body = (parent.get("body") or {}).get("content", "")
                try:
                    quoted = json.loads(body).get("text", "") if body else ""
                except ValueError:
                    quoted = ""
            except Exception:
                quoted = "（引用消息已撤回或不可见）"
        chat_cfg = await asyncio.to_thread(
            self.db.get_chat_settings, bot.get("id", ""), p.chat_id)
        botcfg = await asyncio.to_thread(self.db.get_botconfig, bot.get("id", ""))
        if not chat_cfg.get("mention_mode") and botcfg.get("mention_default"):
            chat_cfg = {**chat_cfg, "mention_mode": botcfg["mention_default"]}
        if not chat_cfg.get("reply_mode") and botcfg.get("reply_default"):
            chat_cfg = {**chat_cfg, "reply_mode": botcfg["reply_default"]}
        if not should_trigger(p, topic_is_active=topic_active,
                              topic_follow_without_at=bool(bot.get("topic_follow_without_at", True)),
                              parent_is_bot_message=parent_is_bot,
                              mention_mode=chat_cfg.get("mention_mode", "")):
            # v16 context-sharing: remember non-triggering group chatter
            # as background (only arrives at all with group_msg scope).
            if p.chat_type == "group" and chat_cfg.get("context_sharing") \
                    and (p.text or "").strip() and p.sender_type != "app":
                await asyncio.to_thread(self.db.add_background_msg,
                                        bot.get("id", ""), p.chat_id,
                                        p.sender_open_id, p.text)
                return {"status": "ignored", "reason": "background captured"}
            return {"status": "ignored", "reason": "no trigger"}
        if not p.supported:
            await self.client.send_text(p.chat_id, UNSUPPORTED_REPLY, p.message_id)
            return {"status": "completed", "text": UNSUPPORTED_REPLY}
        if p.needs_fetch:
            from .message_parser import render_merge_forward
            try:
                items = await self.client.get_message_items(p.message_id)
                p.text = render_merge_forward(items, bot.get("bot_open_id", ""))
            except Exception:
                log.exception("merge_forward fetch failed")
                p.text = ""
            if not p.text.strip():
                msg = "这条合并转发没拉取下来（飞书接口暂时不通），麻烦单独转发或截图发我。"
                await self.client.send_text(p.chat_id, msg, p.message_id)
                return {"status": "completed", "text": msg}
        if not p.text.strip() and not p.attachments:
            # Bare @ with no content: guide instead of creating an empty task.
            guide = "收到你的 @ 了。补充一句文字说明想让我做什么，我就开工。"
            await self.client.send_text(p.chat_id, guide, p.message_id)
            return {"status": "completed", "text": guide}
        if p.text.strip() == "/status":
            panel = await self._status_panel(p)
            await self.client.send_text(p.chat_id, panel, p.message_id)
            return {"status": "completed", "text": panel}
        if p.text.strip() == "/help":
            from .card_builder import menu_card
            card, _ = menu_card(p.session_key)
            in_thread = bool(bot.get("reply_in_thread", True)) and p.chat_type == "group"
            await self.client.send_card(p.chat_id, card, p.message_id,
                                        reply_in_thread=in_thread)
            return {"status": "completed", "text": "menu"}
        # ---- v14 card commands (botmux parity) ----
        intercepted = await self._intercept_card_command(p, parent_is_bot, chat_cfg)
        if intercepted is not None:
            return intercepted
        # Download attachments (bounded by media_safety at engine boundary)
        attachments = []
        failed_atts = 0
        for att in p.attachments:
            try:
                data = await self.client.download_resource(p.message_id, att["file_key"],
                                                           "image" if att["kind"] == "image" else "file")
                attachments.append({**att, "data": data, "size": len(data),
                                    "message_id": p.message_id})
            except Exception as exc:
                failed_atts += 1
                log.warning("attachment download failed: %s", exc)
        if failed_atts and not attachments and not p.text.strip():
            # Everything the user sent failed to download: say so and ask
            # for a resend instead of creating an empty task.
            msg = "你发的附件没下载下来（传输中断），麻烦重发一次，我马上处理。"
            await self.client.send_text(p.chat_id, msg, p.message_id)
            return {"status": "completed", "text": msg}
        if failed_atts:
            await self.client.send_text(
                p.chat_id, "有个附件没下载下来，我先按收到的内容处理；需要的话把附件重发一次。",
                p.message_id)
        from ..engine.media_safety import validate_attachments
        ok, reason = validate_attachments(attachments)
        if not ok:
            await self.client.send_text(p.chat_id, f"素材校验未通过：{reason}", p.message_id)
            return {"status": "rejected", "text": reason}
        # Session resolution: a quote-reply to one of the bot's cards
        # (main flow, no root_id) joins that card's session instead of
        # forking a new one keyed by the card's message id. Topic
        # roots and in-topic replies are already keyed correctly by
        # the parser (topic == session).
        session_key = p.session_key
        anchor_id = p.anchor_id
        # Per-chat reply mode (botmux parity). Default keeps topic==session.
        reply_mode = chat_cfg.get("reply_mode", "")
        if p.chat_type == "group" and reply_mode:
            if reply_mode in ("chat", "shared"):
                anchor_id = p.chat_id
            elif reply_mode == "chat-topic":
                anchor_id = p.root_id or p.chat_id
            elif reply_mode == "new-topic" and not p.root_id:
                anchor_id = p.message_id
            session_key = f"{bot.get('id', '')}:{p.chat_id}:{anchor_id}"
        if p.chat_type == "group" and not p.root_id and parent_is_bot and p.parent_id:
            card_row = await asyncio.to_thread(self.db.card_by_message, p.parent_id)
            if card_row and card_row.get("session_key"):
                session_key = card_row["session_key"]
                anchor_id = card_row.get("anchor_id") or anchor_id
        # Group replies must carry reply_in_thread=true or Feishu drops
        # them into the main chat flow instead of the topic thread.
        in_thread = bool(bot.get("reply_in_thread", True)) and p.chat_type == "group"
        # v16 multi-question ask: a plain-text reply answers the current
        # text/number question instead of starting a new turn.
        if p.text.strip() and not p.text.strip().startswith("/") and not attachments:
            consumed = await self._consume_pending_ask(p, session_key, in_thread)
            if consumed is not None:
                return consumed
        card_mode = chat_cfg.get("card_mode", "")
        card = None
        if card_mode != "off":
            card = StreamingCard(self.client, bot=bot, chat_id=p.chat_id,
                                 reply_to=p.message_id if bot.get("reply_in_thread", True) else "",
                                 reply_in_thread=in_thread,
                                 session_key=session_key,
                                 on_cardkit_disabled=lambda bid: self.db.set_bot_cardkit(bid, False))
            card.question = p.text or (
                "🎤 语音消息" if any(a.get("kind") == "audio" for a in attachments)
                else "📎 附件消息" if attachments else "")
            card.cot = bool(chat_cfg.get("cot", 1))
            card.pin_final = card_mode == "pin"

        async def _notice(msg: str) -> None:
            text = msg
            if p.chat_type == "group":
                text = f'<at user_id="{p.sender_open_id}"></at> ' + msg
            await self.client.send_text(p.chat_id, text, p.message_id,
                                        reply_in_thread=in_thread)

        if card is not None:
            card.notice_cb = _notice
            card.db = self.db
            card.chat_type = p.chat_type
            card.anchor_id = anchor_id
            card.user_open_id = p.sender_open_id
            if p.create_time_ms:
                card.transit_ms = max(0.0, received_ms - p.create_time_ms)

        async def reply(text: str) -> None:
            await self.client.send_text(p.chat_id, text, p.message_id,
                                        reply_in_thread=in_thread)

        outcome = await self.orchestrator.handle_message(
            bot=bot, session_key=session_key, chat_id=p.chat_id,
            chat_type=p.chat_type, anchor_id=anchor_id,
            user_open_id=p.sender_open_id, union_id=p.sender_union_id,
            text=p.text, attachments=attachments, quoted=quoted,
            card=card, reply=reply)
        if outcome.get("status") == "schedule_run":
            await self.run_scheduled(outcome["schedule"])
            return outcome
        if outcome.get("status") == "topic_task":
            await self._run_topic_task(p, session_key, outcome)
            return outcome
        if outcome.get("status") == "workflow_run":
            await self._run_workflow(p, session_key, anchor_id, outcome)
            return outcome
        if outcome.get("status") == "dissolve_chat":
            try:
                await self.client.delete_chat(p.chat_id)
                await reply("群已解散。")
            except Exception as exc:
                await reply("会话已归档，但解散群失败（多半缺 im:chat:delete 类权限或机器人非群主）："
                            f"{exc}。在开放平台开通后重试 /dismiss dissolve。")
            return outcome
        if card is None and outcome.get("text"):
            # /card off: deliver the result as a plain message.
            await self.client.send_text(p.chat_id, outcome["text"], p.message_id,
                                        reply_in_thread=in_thread)
        if outcome.get("urgent") and outcome.get("card_message_id"):
            try:
                await self.client.urgent_message(
                    outcome["card_message_id"], [p.sender_open_id],
                    outcome["urgent"])
            except Exception:
                log.warning("urgent_message failed (scope?)", exc_info=True)
        await self._fire_triggers(p, outcome)
        await self._deliver_media(outcome, card, p.chat_id, p.message_id, in_thread)
        await self._aggregate_check(p, outcome, card)
        # Terminal receipt (botmux-style): when the final card could not be
        # delivered as a card, a low-key text receipt closes the loop so
        # the user never wonders whether the turn is still running.
        if card is not None and card.delivered_via == "text":
            from .card_builder import format_duration
            total_ms = (time.monotonic() - card._t0) * 1000 if card._t0 else 0
            status = outcome.get("status", "")
            if status == "completed":
                receipt = f"✅ 已完成 · 总耗时 {format_duration(total_ms)}"
            elif status == "stopped":
                receipt = "⏹ 已取消"
            else:
                receipt = "❌ 执行失败，原因见上条"
            try:
                await self.client.send_text(p.chat_id, receipt, p.message_id,
                                            reply_in_thread=in_thread)
            except Exception:
                pass
        elif outcome.get("status") == "completed" and card is not None and card._t0 \
                and (time.monotonic() - card._t0) > 300:
            # Long tasks: a separate ping so the phone actually buzzes
            # (card updates alone may not notify).
            from .card_builder import format_duration
            q = " ".join((card.question or "任务").split())[:30]
            ping = (f"✅ 任务完成：{q}（耗时 "
                    f"{format_duration((time.monotonic() - card._t0) * 1000)}），"
                    "结果在上面的卡片里。")
            if p.chat_type == "group":
                ping = f'<at user_id="{p.sender_open_id}"></at> ' + ping
            try:
                await self.client.send_text(p.chat_id, ping, p.message_id,
                                            reply_in_thread=in_thread)
            except Exception:
                pass
        return outcome

    async def handle_card_action(self, payload: dict, clicker_open_id: str) -> dict:
        """Returns toast dict; dispatches the action. Idempotent via seen_messages."""
        token = payload.get("token") or payload.get("event_id") or ""
        action = (payload.get("action") or {}).get("value") or payload.get("value") or {}
        if token and not await asyncio.to_thread(
                self.db.mark_seen, self.bot.get("id", ""), f"action:{token}"):
            return {"toast": {"type": "info", "content": "已处理"}}
        session_key = action.get("session_key", "")
        act = action.get("action", "")
        from ..session.commands import can_trigger, is_admin
        if not can_trigger(self.bot, clicker_open_id) and not await asyncio.to_thread(
                self.db.active_grant, self.bot.get("id", ""), clicker_open_id):
            return {"toast": {"type": "warning", "content": "你不在可用名单内"}}
        turn = self.orchestrator.active_turn(session_key)
        owner = turn.user_open_id if turn else ""
        if act in ("stop", "retry", "new_session") and owner and \
                clicker_open_id != owner and not is_admin(self.bot, clicker_open_id):
            return {"toast": {"type": "warning", "content": "仅原发起人或管理员可操作"}}
        if act == "stop":
            msg = await self.orchestrator.request_stop(
                session_key, clicker_open_id, is_admin_user=is_admin(self.bot, clicker_open_id))
            return {"toast": {"type": "info", "content": msg}}
        if act == "new_session":
            msg = await self.orchestrator.new_session(session_key)
            return {"toast": {"type": "info", "content": msg}}
        if act in ("menu_status", "menu_schedule", "menu_mode"):
            ctx = payload.get("context") or {}
            chat_id = ctx.get("open_chat_id", "")
            msg_id = ctx.get("open_message_id", "")
            session = next((s for s in await asyncio.to_thread(self.db.list_sessions)
                            if s.get("session_key") == session_key), None)
            if act == "menu_mode":
                mode = str(action.get("mode", "chat"))
                await asyncio.to_thread(self.db.update_session, session_key, mode=mode)
                label = {"chat": "对话", "image": "生图", "video": "生视频"}.get(mode, mode)
                return {"toast": {"type": "success", "content": f"已切换到{label}模式"}}
            if not chat_id:
                return {"toast": {"type": "info", "content": "请直接发送 /status 查看"}}
            if act == "menu_status":
                from types import SimpleNamespace
                p = SimpleNamespace(
                    session_key=session_key, chat_id=chat_id,
                    chat_type=(session or {}).get("chat_type", "p2p"),
                    anchor_id=(session or {}).get("anchor_id", ""))
                text = await self._status_panel(p)
            else:
                from ..session.schedules import describe
                rows = await asyncio.to_thread(self.db.list_schedules, session_key)
                text = ("⏰ 定时任务：\n" + "\n".join(describe(r) for r in rows)
                        if rows else
                        "本会话还没有定时任务。\n例：/schedule daily 09:00 总结昨天进展")
            await self.client.send_text(chat_id, text, msg_id)
            return {"toast": {"type": "info", "content": "已发送"}}
        if act == "voice":
            record = await asyncio.to_thread(
                self.db.card_by_turn, action.get("turn_id", ""))
            if record and record.get("final_text"):
                rec_owner = record.get("user_open_id", "")
                if rec_owner and clicker_open_id != rec_owner and \
                        not is_admin(self.bot, clicker_open_id):
                    return {"toast": {"type": "warning", "content": "仅原发起人或管理员可操作"}}
                asyncio.ensure_future(self._rerun(record, clicker_open_id,
                                                  text=VOICE_PROMPT))
                return {"toast": {"type": "info", "content": "语音版生成中"}}
            return {"toast": {"type": "info", "content": "这条回复已不可用，请重新提问"}}
        if act in ("menu_voice", "menu_summary"):
            session = await asyncio.to_thread(self.db.get_session, session_key)
            if not session:
                return {"toast": {"type": "info", "content": "会话不存在，请先发一条消息"}}
            if act == "menu_voice":
                record = await asyncio.to_thread(self.db.latest_card, session_key)
                if not record:
                    return {"toast": {"type": "info", "content": "本会话还没有可播报的回复"}}
                asyncio.ensure_future(self._rerun(record, clicker_open_id,
                                                  text=VOICE_PROMPT))
                return {"toast": {"type": "info", "content": "语音版生成中"}}
            record = {"chat_id": session.get("chat_id", ""),
                      "chat_type": session.get("chat_type", "p2p"),
                      "anchor_id": session.get("anchor_id", ""),
                      "message_id": "", "session_key": session_key,
                      "question": "📌 话题小结"}
            asyncio.ensure_future(self._rerun(record, clicker_open_id,
                                              text=TOPIC_SUMMARY_PROMPT))
            return {"toast": {"type": "info", "content": "小结生成中"}}
        if act == "menu_board":
            ctx = payload.get("context") or {}
            chat_id = ctx.get("open_chat_id", "")
            msg_id = ctx.get("open_message_id", "")
            if not chat_id:
                return {"toast": {"type": "info", "content": "请直接发送 /board 查看"}}
            rows = await asyncio.to_thread(self.db.sessions_enriched, 100)
            rows = [r for r in rows if r.get("bot_id") == self.bot.get("id", "")]
            counts = await asyncio.to_thread(self.db.task_counts)
            entries = await asyncio.to_thread(self.db.list_board_entries,
                                              self.bot.get("id", ""), chat_id)
            from .card_builder import board_card
            card, _ = board_card(rows, failed_count=counts.get("failed", 0),
                                 current_key=session_key, entries=entries)
            await self.client.send_card(chat_id, card, msg_id)
            return {"toast": {"type": "info", "content": "已发送"}}
        if act == "menu_card_resend":
            ctx = payload.get("context") or {}
            chat_id = ctx.get("open_chat_id", "")
            msg_id = ctx.get("open_message_id", "")
            record = await asyncio.to_thread(self.db.latest_card, session_key)
            if not record or not (record.get("final_text") or "").strip():
                return {"toast": {"type": "info", "content": "本会话还没有已完成的结果卡"}}
            if not chat_id:
                return {"toast": {"type": "info", "content": "请直接发送 /card 查看"}}
            from .card_builder import build_card
            when = time.strftime("%m-%d %H:%M",
                                 time.localtime(record.get("created_at") or 0))
            card, _ = build_card(
                title="🔁 上一轮结果（重发）", color="blue",
                body_md=record["final_text"],
                footer_md=f"原卡片完成于 {when}；这是重发副本，原卡片按钮仍可点")
            await self.client.send_card(chat_id, card, msg_id)
            return {"toast": {"type": "info", "content": "已发送"}}
        if act in ("feedback_good", "feedback_bad"):
            await asyncio.to_thread(
                self.db.add_feedback, session_key, action.get("turn_id", ""),
                clicker_open_id, "good" if act == "feedback_good" else "bad")
            return {"toast": {"type": "success", "content": "已记录，感谢反馈"}}
        if act == "retry":
            record = await asyncio.to_thread(
                self.db.card_by_turn, action.get("turn_id", ""))
            if record and record.get("question"):
                # Guard: retrying a turn that is still running queues a
                # duplicate answer. Only rerun finished turns.
                active = self.orchestrator.active_turn(session_key)
                if active is not None and active.turn_id == record.get("turn_id") \
                        and not active.finalized:
                    return {"toast": {"type": "info",
                                      "content": "任务还在处理中，卡片稍后会自动更新"}}
                if record.get("state") in ("connecting", "streaming", "queued") \
                        and (time.time() - float(record.get("updated_at") or 0)) < 900:
                    return {"toast": {"type": "info",
                                      "content": "任务还在处理中，卡片稍后会自动更新"}}
                asyncio.ensure_future(self._rerun(record, clicker_open_id))
                return {"toast": {"type": "info", "content": "已重新提交"}}
            return {"toast": {"type": "info", "content": "请重新发送上一条消息重试"}}
        if act == "suggest":
            text = str(action.get("text", "")).strip()
            record = await asyncio.to_thread(
                self.db.card_by_turn, action.get("turn_id", ""))
            if text and record:
                rec_owner = record.get("user_open_id", "")
                if rec_owner and clicker_open_id != rec_owner and \
                        not is_admin(self.bot, clicker_open_id):
                    return {"toast": {"type": "warning", "content": "仅原发起人或管理员可操作"}}
                asyncio.ensure_future(self._rerun(record, clicker_open_id, text=text))
                return {"toast": {"type": "info", "content": "已提交"}}
            return {"toast": {"type": "info", "content": "建议已失效，请直接发送"}}
        if act == "restore_session":
            await asyncio.to_thread(self.db.restore_session, session_key)
            return {"toast": {"type": "success", "content": "会话已恢复，继续聊吧"}}
        if act == "locate_session":
            target_key = str(action.get("target_session_key", ""))
            target = await asyncio.to_thread(self.db.get_session, target_key)
            if not target:
                return {"toast": {"type": "warning", "content": "会话不存在"}}
            anchor = target.get("anchor_id") or ""
            text = f'<at user_id="{clicker_open_id}"></at> 📍 你定位的会话在这里，继续聊吧。'
            try:
                await self.client.send_text(
                    target.get("chat_id", ""), text, anchor,
                    reply_in_thread=target.get("chat_type") == "group")
                return {"toast": {"type": "success", "content": "已在原话题发定位消息"}}
            except Exception:
                return {"toast": {"type": "warning", "content": "定位消息发送失败"}}
        if act == "quote_pick":
            target_key = str(action.get("target_session_key", ""))
            directive = str(action.get("directive", "")).strip()
            hist = await asyncio.to_thread(self.db.history, target_key, 30)
            if not hist:
                return {"toast": {"type": "warning", "content": "那个话题还没有内容"}}
            target = await asyncio.to_thread(self.db.get_session, target_key)
            lines = [f"（来自话题「{(target or {}).get('title') or '未命名'}」）"]
            for h in hist:
                who = "user" if h.get("role") == "user" else "assistant"
                lines.append(f"{who}: {str(h.get('content', ''))[:300]}")
            await asyncio.to_thread(self.db.set_pending_quote,
                                    session_key, "\n".join(lines)[:4000])
            if directive:
                session = await asyncio.to_thread(self.db.get_session, session_key)
                if session:
                    record = {"chat_id": session.get("chat_id", ""),
                              "chat_type": session.get("chat_type", "p2p"),
                              "anchor_id": session.get("anchor_id", ""),
                              "message_id": "", "session_key": session_key,
                              "question": directive[:60]}
                    asyncio.ensure_future(self._rerun(record, clicker_open_id,
                                                      text=directive))
                    return {"toast": {"type": "success", "content": "已读入并开始执行"}}
            ctx = payload.get("context") or {}
            if ctx.get("open_chat_id"):
                await self.client.send_text(
                    ctx["open_chat_id"],
                    f"📖 已把话题「{(target or {}).get('title') or '未命名'}」的 {len(hist)} 条内容读进当前会话，下一条指令会带上。",
                    ctx.get("open_message_id", ""))
            return {"toast": {"type": "success", "content": "已读入，下一条指令会带上"}}
        if act == "dashboard_module":
            module = str(action.get("module", "overview"))
            body = await self._dashboard_body(
                module, (payload.get("context") or {}).get("open_chat_id", ""))
            from .card_builder import dashboard_card
            card, _ = dashboard_card(module, body, session_key)
            ctx = payload.get("context") or {}
            if ctx.get("open_chat_id"):
                await self.client.send_card(ctx["open_chat_id"], card,
                                            ctx.get("open_message_id", ""))
            return {"toast": {"type": "info", "content": "已发送"}}
        if act == "ask_choice":
            task_id = str(action.get("task_id", ""))
            choice = str(action.get("choice", ""))
            if not task_id:
                # Decision button on a proactive-sync card: run the choice
                # as a fresh turn in that session.
                session_key = str(action.get("session_key", ""))
                session = next((s for s in await asyncio.to_thread(
                    self.db.list_sessions)
                    if s.get("session_key") == session_key), None)
                if not session or not choice:
                    return {"toast": {"type": "info", "content": "该决策已失效，请直接回复"}}
                msg_id = (payload.get("context") or {}).get("open_message_id", "")
                if msg_id:
                    from .card_builder import ask_card_answered
                    card, _ = ask_card_answered("主动同步决策", choice)
                    try:
                        await self.client.patch_message(msg_id, card)
                    except Exception:
                        pass
                record = {"chat_id": session.get("chat_id", ""),
                          "chat_type": session.get("chat_type", "p2p"),
                          "anchor_id": session.get("anchor_id", ""),
                          "session_key": session_key,
                          "user_open_id": clicker_open_id, "question": choice}
                asyncio.ensure_future(self._rerun(record, clicker_open_id, text=choice))
                return {"toast": {"type": "success", "content": f"已选择：{choice}"}}
            accepted, ask, done = await asyncio.to_thread(
                self.db.answer_task_ask, task_id, choice)
            if not accepted:
                return {"toast": {"type": "info", "content": "该确认已处理或已失效"}}
            msg_id = ((payload.get("context") or {}).get("open_message_id")
                      or ask.get("message_id", ""))
            chat_id = (payload.get("context") or {}).get("open_chat_id", "")
            if done:
                await asyncio.to_thread(self.db.clear_pending_ask, session_key)
                if msg_id:
                    from .card_builder import ask_card_summary, ask_card_answered
                    answers = ask.get("answers") or {}
                    card, _ = (ask_card_summary(answers) if len(answers) > 1
                               else ask_card_answered(ask.get("question", ""), choice))
                    try:
                        await self.client.patch_message(msg_id, card)
                    except Exception:
                        pass  # toast + processor poll still carry the choice
                return {"toast": {"type": "success", "content": f"已选择：{choice}"}}
            if chat_id:
                await self._send_ask_question(session_key, task_id, chat_id,
                                              patch_message_id=msg_id)
            return {"toast": {"type": "success", "content": "已记录，下一题来了"}}
        if act in ("board_done", "board_del"):
            entry_id = str(action.get("entry_id", ""))
            if act == "board_done":
                entry = await asyncio.to_thread(self.db.update_board_entry,
                                                entry_id, clicker_open_id,
                                                status="done")
                toast = f"已完成：{entry['title'][:20]}" if entry else "条目不存在"
            else:
                ok = await asyncio.to_thread(self.db.delete_board_entry,
                                             entry_id, clicker_open_id)
                toast = "条目已删除" if ok else "条目不存在"
            ctx = payload.get("context") or {}
            if ctx.get("open_message_id") and ctx.get("open_chat_id"):
                rows = await asyncio.to_thread(self.db.sessions_enriched, 100)
                rows = [r for r in rows if r.get("bot_id") == self.bot.get("id", "")]
                counts = await asyncio.to_thread(self.db.task_counts)
                entries = await asyncio.to_thread(
                    self.db.list_board_entries, self.bot.get("id", ""),
                    ctx["open_chat_id"])
                from .card_builder import board_card
                card, _ = board_card(rows, failed_count=counts.get("failed", 0),
                                     current_key=session_key, entries=entries)
                try:
                    await self.client.patch_message(ctx["open_message_id"], card)
                except Exception:
                    pass
            return {"toast": {"type": "success", "content": toast}}
        if act == "rewind_pick":
            turn_id = str(action.get("turn_id", ""))
            n = await asyncio.to_thread(self.db.rewind_to_turn, session_key,
                                        turn_id)
            if n:
                return {"toast": {"type": "success",
                                  "content": f"已回退，归档 {n} 条（/rewind undo 可恢复）"}}
            return {"toast": {"type": "warning", "content": "回退失败，提问可能已不存在"}}
        return {"toast": {"type": "info", "content": "已收到"}}

    async def _deliver_media(self, outcome: dict, card, chat_id: str,
                             reply_to: str, in_thread: bool) -> None:
        """Deliver generated media natively (image/video/audio/file).

        Paths are normalized once by resolve_media_entry (reply ingestion
        already validates; this is defense-in-depth for other engines).
        """
        from ..engine.media_safety import MediaPathError, resolve_media_entry
        resolved_media = []
        for media in outcome.get("media", []) or []:
            kind = media.get("kind", "file")
            try:
                resolved_media.append((kind, resolve_media_entry(media, self.media_dir)))
            except MediaPathError as exc:
                log.warning("media delivery skipped (%s): %s", exc.name, exc.reason)
                await self.client.send_text(
                    chat_id, f"媒体文件未能发送（{kind}），可到管理台媒体库取。", reply_to)
        # Embed all images into the answer card in one rebuild (max 4);
        # anything that fails to embed goes out as a normal image message.
        image_paths = [Path(r["path"]) for k, r in resolved_media if k == "image"]
        embedded = (await self._embed_images_in_card(card, image_paths)
                    if image_paths and card is not None else 0)
        skipped_images = 0
        for kind, resolved in resolved_media:
            if kind == "image" and skipped_images < embedded:
                skipped_images += 1
                continue
            try:
                await self.client.send_media_message(
                    chat_id, kind, Path(resolved["path"]),
                    reply_to if self.bot.get("reply_in_thread", True) else "",
                    reply_in_thread=in_thread)
            except Exception:
                log.exception("media upload failed (%s)", resolved.get("name", ""))
                await self.client.send_text(
                    chat_id, f"媒体已生成但上传失败（{kind}），可到管理台媒体库取。", reply_to)

    async def _fire_triggers(self, p, outcome: dict) -> None:
        """Keyword-trigger schedules (botmux message triggers): a plain
        message containing the keyword fires the schedule as its own
        turn. Slash commands never trigger (so /schedule trigger …
        cannot self-fire), and scheduled runs bypass this path
        entirely, so triggers cannot loop."""
        try:
            text = (p.text or "").strip()
            if not text or text.startswith("/"):
                return
            if outcome.get("status") == "rejected":
                return
            rows = await asyncio.to_thread(
                self.db.trigger_schedules, self.bot.get("id", ""), p.chat_id)
            for sched in rows:
                keyword = sched.get("trigger_keyword", "")
                trigger_from = sched.get("trigger_from", "")
                keyword_ok = (not keyword) or keyword in text
                from_ok = (not trigger_from) or trigger_from == p.sender_open_id
                if (keyword or trigger_from) and keyword_ok and from_ok:
                    fired = dict(sched)
                    fired["prompt"] = (sched.get("prompt", "")
                                       + f"\n\n[触发消息] {text[:500]}")
                    asyncio.ensure_future(self.run_scheduled(fired))
        except Exception:
            log.exception("trigger scan failed; message handling unaffected")

    async def run_scheduled(self, sched: dict) -> dict:
        """Fire one scheduled task as a fresh turn in its session."""
        bot = self.bot
        chat_id = sched["chat_id"]
        chat_type = sched.get("chat_type", "p2p")
        session_key = sched["session_key"]
        anchor_id = sched.get("anchor_id", "")
        target_mode = sched.get("target_mode", "")
        if target_mode == "follow-active":
            active = await asyncio.to_thread(
                self.db.latest_active_session, bot.get("id", ""), chat_id)
            if active:
                session_key = active["session_key"]
                anchor_id = active.get("anchor_id", anchor_id)
                chat_type = active.get("chat_type", chat_type)
        elif target_mode == "new-topic":
            if chat_type == "group":
                root_msg = await self.client.send_text(
                    chat_id, f"⏰ 定时任务：{(sched.get('prompt') or '')[:60]}")
                anchor_id = root_msg or anchor_id
            else:
                anchor_id = f"sched_{int(time.time())}"
            session_key = f"{bot.get('id', '')}:{chat_id}:{anchor_id}"
            await asyncio.to_thread(self.db.ensure_session, session_key,
                                    bot.get("id", ""), chat_id, chat_type,
                                    anchor_id)
        elif target_mode == "top-level":
            anchor_id = chat_id
            session_key = f"{bot.get('id', '')}:{chat_id}:{anchor_id}"
            await asyncio.to_thread(self.db.ensure_session, session_key,
                                    bot.get("id", ""), chat_id, chat_type,
                                    anchor_id)
        in_thread = bool(bot.get("reply_in_thread", True)) and chat_type == "group"
        silent = bool(sched.get("silent"))
        chat_cfg = await asyncio.to_thread(self.db.get_chat_settings,
                                           bot.get("id", ""), chat_id)
        card_mode = chat_cfg.get("card_mode", "")
        card = None
        if not silent and card_mode != "off":
            card = StreamingCard(
                self.client, bot=bot, chat_id=chat_id,
                reply_in_thread=in_thread, session_key=session_key,
                on_cardkit_disabled=lambda bid: self.db.set_bot_cardkit(bid, False))
            card.question = f"⏰ 定时任务：{sched.get('prompt', '')}"
            card.db = self.db
            card.chat_type = chat_type
            card.anchor_id = anchor_id
            card.user_open_id = sched.get("user_open_id", "")
            card.cot = bool(chat_cfg.get("cot", 1))
            card.pin_final = card_mode == "pin"

        async def reply(text: str) -> None:
            await self.client.send_text(chat_id, text,
                                        reply_in_thread=in_thread)

        async def _notice(msg: str) -> None:
            await self.client.send_text(chat_id, msg,
                                        reply_in_thread=in_thread)

        if card is not None:
            card.notice_cb = _notice
        prompt = sched.get("prompt", "")
        if sched.get("until_done"):
            prompt += ("\n\n[直到完成] 这是「直到完成」型定时任务：本轮若已真正完成目标，"
                       "在 reply 里带 \"done\": true；没完成就汇报进展，系统会按计划继续。")
        outcome = await self.orchestrator.handle_message(
            bot=bot, session_key=session_key, chat_id=chat_id,
            chat_type=chat_type, anchor_id=anchor_id,
            user_open_id=sched.get("user_open_id", ""),
            text=prompt, card=card, reply=reply,
            schedule_id=sched.get("id", ""))
        if silent:
            # Silent runs only surface on failure or an explicit alert.
            if outcome.get("status") == "failed" or outcome.get("alert") \
                    or "⚠️" in (outcome.get("text") or ""):
                await self.client.send_text(
                    chat_id,
                    f"⏰ 定时任务提醒：{outcome.get('text') or '执行失败'}",
                    reply_in_thread=in_thread)
                await self._deliver_media(outcome, None, chat_id, "", in_thread)
        else:
            if card is None and outcome.get("text"):
                await self.client.send_text(chat_id, outcome["text"],
                                            reply_in_thread=in_thread)
            await self._deliver_media(outcome, card, chat_id, "", in_thread)
        if sched.get("notify") and outcome.get("status") == "completed":
            note = (f"⏰ 定时任务「{(sched.get('prompt') or '')[:30]}」已完成，"
                    "结果在上面的卡片里。")
            if chat_type == "group" and sched.get("user_open_id"):
                note = f'<at user_id="{sched["user_open_id"]}"></at> ' + note
            try:
                await self.client.send_text(chat_id, note,
                                            reply_in_thread=in_thread)
            except Exception:
                pass
        return outcome


    # -- v16: multi-question ask ---------------------------------------------
    async def _send_ask_question(self, session_key: str, task_id: str,
                                 chat_id: str, reply_to: str = "",
                                 in_thread: bool = False,
                                 patch_message_id: str = "") -> bool:
        """Send (or patch in) the current ask question card."""
        ask = await asyncio.to_thread(self.db.get_task_ask, task_id)
        if not ask or ask.get("status") != "pending":
            return False
        questions = ask.get("questions") or [
            {"key": "choice", "question": ask.get("question", ""),
             "type": "choice", "options": ask.get("options") or []}]
        idx = int(ask.get("idx") or 0)
        if idx >= len(questions):
            return False
        q = questions[idx]
        from .card_builder import ask_card
        card, _ = ask_card(str(q.get("question", "")), q.get("options") or [],
                           session_key=session_key, task_id=task_id,
                           q_index=idx, q_total=len(questions),
                           q_type=q.get("type") or "choice")
        msg_id = patch_message_id
        if patch_message_id:
            try:
                await self.client.patch_message(patch_message_id, card)
            except Exception:
                msg_id = ""
        if not msg_id:
            msg_id = await self.client.send_card(chat_id, card, reply_to,
                                                 reply_in_thread=in_thread)
        ask["message_id"] = msg_id
        await asyncio.to_thread(self.db.set_task_ask, task_id, ask)
        await asyncio.to_thread(self.db.set_pending_ask, session_key, task_id)
        return True

    async def _consume_pending_ask(self, p, session_key: str, in_thread: bool):
        """Plain-text answer to a pending text/number ask question."""
        pending = await asyncio.to_thread(self.db.get_pending_ask, session_key)
        if not pending:
            return None
        task_id = pending["task_id"]
        ask = await asyncio.to_thread(self.db.get_task_ask, task_id)
        if not ask or ask.get("status") != "pending":
            await asyncio.to_thread(self.db.clear_pending_ask, session_key)
            return None
        questions = ask.get("questions") or [
            {"key": "choice", "type": "choice", "options": ask.get("options") or []}]
        idx = int(ask.get("idx") or 0)
        if idx >= len(questions):
            return None
        qtype = questions[idx].get("type") or "choice"
        if qtype == "choice":
            return None  # choice questions are answered by buttons
        accepted, ask, done = await asyncio.to_thread(
            self.db.answer_task_ask, task_id, p.text.strip())
        if not accepted:
            msg = "这个答案没通过校验（需要数字），再发一次数字试试。"
            await self.client.send_text(p.chat_id, msg, p.message_id,
                                        reply_in_thread=in_thread)
            return {"status": "completed", "text": msg}
        if done:
            await asyncio.to_thread(self.db.clear_pending_ask, session_key)
            from .card_builder import ask_card_summary
            card, _ = ask_card_summary(ask.get("answers") or {})
            msg_id = ask.get("message_id", "")
            sent = False
            if msg_id:
                try:
                    await self.client.patch_message(msg_id, card)
                    sent = True
                except Exception:
                    pass
            if not sent:
                await self.client.send_card(p.chat_id, card, p.message_id,
                                            reply_in_thread=in_thread)
            return {"status": "completed", "text": "ask answered"}
        await self._send_ask_question(session_key, task_id, p.chat_id,
                                      p.message_id, in_thread,
                                      patch_message_id=ask.get("message_id", ""))
        return {"status": "completed", "text": "ask next question"}

    # -- v16: /t /th /tw topic tasks ------------------------------------------
    async def _run_topic_task(self, p, source_key: str, outcome: dict) -> None:
        bot = self.bot
        title = outcome.get("title") or "新话题"
        task_text = outcome.get("task") or ""
        if p.chat_type == "group":
            root_msg = await self.client.send_text(
                p.chat_id, f"📌 {title}：{task_text[:60]}")
            anchor = root_msg or p.message_id
            in_thread = True
        else:
            anchor = f"topic_{int(time.time())}"
            in_thread = False
        new_key = f"{bot.get('id', '')}:{p.chat_id}:{anchor}"
        await asyncio.to_thread(self.db.ensure_session, new_key,
                                bot.get("id", ""), p.chat_id, p.chat_type, anchor)
        await asyncio.to_thread(self.db.set_session_title, new_key, title)
        if outcome.get("seed"):
            await self._seed_session(source_key, new_key, mark_fork=True)
        card = StreamingCard(self.client, bot=bot, chat_id=p.chat_id,
                             reply_to=anchor if p.chat_type == "group" else p.message_id,
                             reply_in_thread=in_thread, session_key=new_key,
                             on_cardkit_disabled=lambda bid: self.db.set_bot_cardkit(bid, False))
        card.question = task_text
        card.db = self.db
        card.chat_type = p.chat_type
        card.anchor_id = anchor
        card.user_open_id = p.sender_open_id

        async def reply(text: str) -> None:
            await self.client.send_text(p.chat_id, text, anchor,
                                        reply_in_thread=in_thread)

        result = await self.orchestrator.handle_message(
            bot=bot, session_key=new_key, chat_id=p.chat_id,
            chat_type=p.chat_type, anchor_id=anchor,
            user_open_id=p.sender_open_id, union_id=p.sender_union_id,
            text=task_text, attachments=[], quoted="", card=card, reply=reply)
        await self._deliver_media(result, card, p.chat_id, anchor, in_thread)
        if outcome.get("notify"):
            note = (f"✅ 话题「{title}」的任务已完成，结果在该话题的卡片里。"
                    if result.get("status") == "completed"
                    else f"❌ 话题「{title}」的任务没完成，去该话题看卡片。")
            if p.chat_type == "group":
                note = f'<at user_id="{p.sender_open_id}"></at> ' + note
            try:
                await self.client.send_text(p.chat_id, note, p.message_id,
                                            reply_in_thread=True)
            except Exception:
                pass

    # -- v16: workflow DAG runner (topological, sequential) -------------------
    async def _run_workflow(self, p, session_key: str, anchor_id: str,
                            outcome: dict) -> None:
        bot = self.bot
        run_id = outcome["run_id"]
        steps = outcome["steps"]
        user_input = outcome.get("input") or ""
        in_thread = bool(bot.get("reply_in_thread", True)) and p.chat_type == "group"
        outputs: dict[str, str] = {}
        failed = False
        for step in steps:
            step_key = str(step.get("id", ""))
            await asyncio.to_thread(self.db.update_workflow_step, run_id,
                                    step_key, "running")
            needs = step.get("needs") or []
            context = ""
            if needs:
                context = "\n\n[前置步骤输出]\n" + "\n".join(
                    f"- {n}: {(outputs.get(n) or '')[:600]}" for n in needs)
            prompt = (f"[工作流步骤 {step_key}] {step.get('prompt', '')}"
                      + (f"\n\n[用户输入] {user_input}" if user_input else "")
                      + context
                      + "\n\n完成本步后直接给出本步结果（会被喂给后续步骤）。")
            card = StreamingCard(
                self.client, bot=bot, chat_id=p.chat_id,
                reply_to=p.message_id, reply_in_thread=in_thread,
                session_key=session_key,
                on_cardkit_disabled=lambda bid: self.db.set_bot_cardkit(bid, False))
            card.question = f"🔀 步骤 {step_key}：{str(step.get('prompt', ''))[:40]}"
            card.db = self.db
            card.chat_type = p.chat_type
            card.anchor_id = anchor_id
            card.user_open_id = p.sender_open_id

            async def reply(text: str) -> None:
                await self.client.send_text(p.chat_id, text, p.message_id,
                                            reply_in_thread=in_thread)

            result = await self.orchestrator.handle_message(
                bot=bot, session_key=session_key, chat_id=p.chat_id,
                chat_type=p.chat_type, anchor_id=anchor_id,
                user_open_id=p.sender_open_id, union_id=p.sender_union_id,
                text=prompt, attachments=[], quoted="", card=card, reply=reply,
                workflow_run_id=run_id, workflow_step=step_key)
            await self._deliver_media(result, card, p.chat_id, p.message_id,
                                      in_thread)
            if result.get("status") == "completed":
                outputs[step_key] = result.get("text") or ""
                await asyncio.to_thread(self.db.update_workflow_step, run_id,
                                        step_key, "done",
                                        (result.get("text") or "")[:4000])
            else:
                await asyncio.to_thread(self.db.update_workflow_step, run_id,
                                        step_key, "failed",
                                        (result.get("text") or "")[:1000])
                failed = True
                break
        await asyncio.to_thread(self.db.set_workflow_run_status, run_id,
                                "failed" if failed else "completed")
        if failed:
            summary = f"🔀 工作流 {run_id} 在步骤 {step_key} 失败，已停下。/workflow status {run_id} 看详情。"
        else:
            last = outputs.get(str(steps[-1].get("id", "")), "") if steps else ""
            summary = (f"🔀 工作流 {run_id} 全部完成（{len(steps)} 步）。\n"
                       f"最后一步结果：{last[:500]}")
        try:
            await self.client.send_text(p.chat_id, summary, p.message_id,
                                        reply_in_thread=in_thread)
        except Exception:
            pass

    # -- v16: doc comment watches ----------------------------------------------
    async def sweep_doc_watches(self) -> int:
        watches = await asyncio.to_thread(self.db.list_doc_watches,
                                          self.bot.get("id", ""), True)
        notified = 0
        for watch in watches:
            try:
                data = await self.client.list_doc_comments(
                    watch["doc_token"], watch.get("doc_type") or "docx")
            except Exception as exc:
                await asyncio.to_thread(self.db.update_doc_watch, watch["id"],
                                        watch.get("last_comment_id", ""), False)
                try:
                    await self.client.send_text(
                        watch["chat_id"],
                        f"📄 文档评论监听 {watch['id']} 已停用：拉评论失败（{exc}）。"
                        "多半缺 drive 评论相关权限，在开放平台开通并重新发布后"
                        "重新 /watch-comment 登记。")
                except Exception:
                    pass
                continue
            items = data.get("items") or data.get("comments") or []
            if not items:
                continue
            newest = items[0]
            newest_id = str(newest.get("comment_id") or newest.get("id") or "")
            if not newest_id or newest_id == watch.get("last_comment_id"):
                continue
            if watch.get("last_comment_id"):
                content = newest.get("content") or {}
                text = ""
                if isinstance(content, dict):
                    text = str(content.get("text") or "")
                snippet = (text or "（新评论）")[:120]
                try:
                    await self.client.send_text(
                        watch["chat_id"],
                        f"📄 你监听的文档有新评论：{snippet}\n"
                        f"文档 token：{watch['doc_token']}")
                    notified += 1
                except Exception:
                    pass
            await asyncio.to_thread(self.db.update_doc_watch, watch["id"],
                                    newest_id)
        return notified

    async def _status_panel(self, p) -> str:
        """Health panel for /status (botmux-style connection dashboard)."""
        def _age(ts: float) -> str:
            if not ts:
                return "无记录"
            s = max(0, int(time.time() - ts))
            if s < 60:
                return f"{s} 秒前"
            if s < 3600:
                return f"{s // 60} 分钟前"
            return f"{s // 3600} 小时前"

        ws_alive = self._proc is not None and self._proc.poll() is None
        counts = await asyncio.to_thread(self.db.task_counts)
        last_turn = await asyncio.to_thread(self.db.last_turn_at)
        session = await asyncio.to_thread(
            self.db.ensure_session, p.session_key, self.bot.get("id", ""),
            p.chat_id, p.chat_type, p.anchor_id)
        hist = await asyncio.to_thread(self.db.history, p.session_key, 12)
        heartbeat = ""
        hb_file = self.db.path.parent.parent / "standby-heartbeat.txt"
        try:
            hb_age = time.time() - hb_file.stat().st_mtime
            heartbeat = (f"热备心跳 {_age(time.time() - hb_age)}"
                         + ("（失联）" if hb_age > 900 else ""))
        except OSError:
            heartbeat = "热备心跳 无记录"
        lines = [
            "🩺 muse2lark 状态",
            f"飞书长连接：{'已连接' if ws_alive else '已断开（巡检会自动拉起）'}",
            f"引擎：{'muse2lark' if self.orchestrator.engine.engine_id == 'mail_bridge' else self.orchestrator.engine.engine_id}",
            f"最近事件：{_age(last_turn)}",
            f"任务：处理中 {counts.get('processing', 0) + counts.get('running', 0)} · "
            f"排队 {counts.get('queued', 0)} · 已完成 {counts.get('completed', 0)}",
            heartbeat,
            f"本会话：模式 {session.get('mode')}｜画幅 {session.get('aspect_ratio')}｜"
            f"上下文 {len(hist)} 条",
        ]
        return "\n".join(lines)

    async def _embed_images_in_card(self, card, paths: list[Path]) -> int:
        """Put generated images inside the finished answer card (max 4).

        Returns how many were embedded; the rest fall back to messages.
        """
        if card.delivered_via != "card" or not card.turn_id or not paths:
            return 0
        try:
            record = await asyncio.to_thread(self.db.card_by_turn, card.turn_id)
            if not record or not record.get("final_text"):
                return 0
            keys = []
            for path in paths[:4]:
                try:
                    keys.append(await self.client.upload_image(path))
                except Exception:
                    log.exception("image upload for embed failed")
                    break
            if not keys:
                return 0
            timings = {}
            try:
                timings = json.loads(record.get("timings_json") or "{}")
            except ValueError:
                pass
            from .card_builder import status_card
            rebuilt, _ = status_card(
                record.get("state") or "completed", record["final_text"],
                session_key=record.get("session_key", ""),
                turn_id=card.turn_id, question=record.get("question", ""),
                timings=timings or None, image_keys=keys)
            if record.get("mode") == "cardkit" and record.get("card_id"):
                seq = int(record.get("sequence") or 0) + 1
                await self.client.cardkit_finalize(record["card_id"], rebuilt, seq)
                await asyncio.to_thread(self.db.upsert_card, card.turn_id,
                                        sequence=seq)
            elif record.get("message_id"):
                await self.client.patch_message(record["message_id"], rebuilt)
            else:
                return 0
            return len(keys)
        except Exception:
            log.exception("image embed failed; falling back to messages")
            return 0

    # -- v14 card commands (botmux parity) -----------------------------------
    def _resolve_session(self, p, parent_is_bot: bool, chat_cfg: dict):
        bot = self.bot
        session_key, anchor_id = p.session_key, p.anchor_id
        reply_mode = chat_cfg.get("reply_mode", "")
        if p.chat_type == "group" and reply_mode:
            if reply_mode in ("chat", "shared"):
                anchor_id = p.chat_id
            elif reply_mode == "chat-topic":
                anchor_id = p.root_id or p.chat_id
            elif reply_mode == "new-topic" and not p.root_id:
                anchor_id = p.message_id
            session_key = f"{bot.get('id', '')}:{p.chat_id}:{anchor_id}"
        return session_key, anchor_id

    async def _intercept_card_command(self, p, parent_is_bot: bool, chat_cfg: dict):
        text = (p.text or "").strip()
        if not text.startswith("/"):
            return None
        parts = text.split(None, 1)
        name = parts[0].lower()
        arg = parts[1].strip() if len(parts) > 1 else ""
        if name not in ("/close", "/resume", "/sessions", "/retry", "/fork",
                        "/quote", "/dashboard", "/dash", "/btw", "/card",
                        "/board", "/forklist", "/rewind", "/group", "/relay",
                        "/chat", "/login", "/logout", "/setup", "/upgrade",
                        "/tabs", "/whiteboard", "/top-notice", "/watch-comment",
                        "/history", "/commands", "/preset", "/grant"):
            return None
        from ..session.commands import can_trigger, is_admin
        bot = self.bot
        grant = await asyncio.to_thread(self.db.active_grant, bot.get("id", ""),
                                        p.sender_open_id)
        if not can_trigger(bot, p.sender_open_id, p.sender_union_id) and not grant:
            msg = "你不在本机器人的可用名单内。"
            await self.client.send_text(p.chat_id, msg, p.message_id)
            return {"status": "rejected", "text": msg}

        def _admin_here() -> bool:
            return (is_admin(bot, p.sender_open_id)
                    or p.sender_open_id in (chat_cfg.get("owner_open_id"),
                                            chat_cfg.get("manager_open_id")))
        if name == "/grant":
            if p.mentions:
                parts = arg.split()
                rest = parts[1:] if parts and (parts[0].startswith("@")
                                               or parts[0].startswith("ou_")) else parts
                p.text = "/grant " + p.mentions[0] + (" " + " ".join(rest) if rest else "")
            return None  # orchestrator handles the grant itself
        session_key, anchor_id = self._resolve_session(p, parent_is_bot, chat_cfg)
        if p.chat_type == "group" and not p.root_id and parent_is_bot and p.parent_id:
            card_row = await asyncio.to_thread(self.db.card_by_message, p.parent_id)
            if card_row and card_row.get("session_key"):
                session_key = card_row["session_key"]
                anchor_id = card_row.get("anchor_id") or anchor_id
        in_thread = bool(bot.get("reply_in_thread", True)) and p.chat_type == "group"

        async def send_text(msg: str):
            await self.client.send_text(p.chat_id, msg, p.message_id,
                                        reply_in_thread=in_thread)
            return {"status": "completed", "text": msg}

        if name == "/close":
            active = self.orchestrator.active_turn(session_key)
            if active is not None and not active.finalized:
                await self.orchestrator.request_stop(
                    session_key, p.sender_open_id,
                    is_admin_user=is_admin(bot, p.sender_open_id))
            sess = await asyncio.to_thread(self.db.get_session, session_key)
            await asyncio.to_thread(self.db.archive_session, session_key)
            from .card_builder import close_card
            card, _ = close_card(session_key, (sess or {}).get("title", ""))
            await self.client.send_card(p.chat_id, card, p.message_id,
                                        reply_in_thread=in_thread)
            return {"status": "completed", "text": "closed"}
        if name == "/resume":
            target = None
            if arg:
                rows = await asyncio.to_thread(self.db.sessions_enriched, 200)
                target = next((r for r in rows
                               if r.get("state") == "archived"
                               and arg in r["session_key"]), None)
            if target is None:
                target = await asyncio.to_thread(
                    self.db.latest_archived_session, bot.get("id", ""), p.chat_id)
            if not target:
                return await send_text("没有可恢复的已关闭会话。")
            if target["chat_id"] == p.chat_id:
                await asyncio.to_thread(self.db.restore_session, target["session_key"])
                return await send_text(
                    f"✅ 已恢复会话「{target.get('title') or '未命名'}」，上下文都在，继续聊吧。")
            # Cross-chat: copy context into a fresh session here (botmux /resume)
            await self._seed_session(target["session_key"], session_key)
            return await send_text(
                f"✅ 已把「{target.get('title') or '未命名'}」的上下文复制到当前会话，继续聊吧。")
        if name == "/sessions":
            rows = await asyncio.to_thread(self.db.sessions_enriched, 50)
            rows = [r for r in rows if r.get("bot_id") == bot.get("id", "")]
            order = {"attention": 0, "running": 1, "queued": 2, "idle": 3,
                     "done": 4, "archived": 5}
            rows.sort(key=lambda r: (order.get(r.get("state"), 9),
                                     -(r.get("last_active_at") or 0)))
            from .card_builder import sessions_card
            card, _ = sessions_card(rows[:8], session_key)
            await self.client.send_card(p.chat_id, card, p.message_id,
                                        reply_in_thread=in_thread)
            return {"status": "completed", "text": "sessions"}
        if name == "/retry":
            now = time.time()
            last = self._retry_cooldown.get(session_key, 0)
            if now - last < 10:
                return await send_text("重试太频繁了，10 秒后再试。")
            record = await asyncio.to_thread(self.db.latest_failed_card, session_key)
            if not record:
                return await send_text("最近一轮没有失败记录，不用重试。")
            self._retry_cooldown[session_key] = now
            asyncio.ensure_future(self._rerun(record, p.sender_open_id))
            return {"status": "completed", "text": "retry"}
        if name == "/fork":
            if arg.startswith("--create"):
                if not _admin_here():
                    return await send_text("建群分身仅管理员可用。")
                task_text = arg[len("--create"):].strip()
                if not task_text:
                    return await send_text("用法：/fork --create <任务>（建新群并带上下文执行）")
                asyncio.ensure_future(self._fork_create(p, session_key, task_text))
                return {"status": "completed", "text": "fork-create"}
            if not arg:
                return await send_text("用法：/fork <要在新话题里做的事>")
            asyncio.ensure_future(self._fork(p, session_key, arg))
            return {"status": "completed", "text": "fork"}
        if name == "/group":
            if not _admin_here():
                return await send_text("建群仅管理员可用。")
            gparts = arg.split(None, 1)
            if not gparts:
                return await send_text("用法：/group <群名> [首个任务]")
            asyncio.ensure_future(self._create_group(
                p, gparts[0], gparts[1] if len(gparts) > 1 else ""))
            return {"status": "completed", "text": "group"}
        if name == "/relay":
            if not _admin_here():
                return await send_text("接力建群仅管理员可用。")
            if arg.startswith("--create"):
                asyncio.ensure_future(self._fork_create(
                    p, session_key, arg[len("--create"):].strip()
                    or "继续这个话题的讨论"))
                return {"status": "completed", "text": "relay-create"}
            return await send_text("用法：/relay --create [任务]（把当前会话接力到新群）")
        if name == "/quote":
            rows = await asyncio.to_thread(self.db.sessions_enriched, 50)
            rows = [r for r in rows if r.get("bot_id") == bot.get("id", "")
                    and r["session_key"] != session_key and r.get("turns", 0) > 0
                    and r.get("state") != "archived"]
            if not rows:
                return await send_text("还没有其他可引用的话题。")
            from .card_builder import quote_card
            card, _ = quote_card(rows[:6], session_key, arg)
            await self.client.send_card(p.chat_id, card, p.message_id,
                                        reply_in_thread=in_thread)
            return {"status": "completed", "text": "quote"}
        if name == "/btw":
            if not arg:
                return await send_text("用法：/btw <问题>（独立小会话回答，不打扰当前话题）")
            asyncio.ensure_future(self._btw(p, session_key, anchor_id, arg))
            return {"status": "completed", "text": "btw"}
        if name == "/card":
            low = arg.lower()
            if low in ("on", "off", "pin", "status"):
                if low == "status":
                    return await send_text(
                        f"当前卡片模式：{chat_cfg.get('card_mode') or 'on'}"
                        "（on=流式卡片，off=纯文本，pin=完成后置顶）。用法：/card on|off|pin")
                if not _admin_here():
                    return await send_text("卡片模式切换仅管理员可用。")
                await asyncio.to_thread(self.db.set_chat_setting,
                                        bot.get("id", ""), p.chat_id,
                                        card_mode="" if low == "on" else low)
                return await send_text(f"✅ 卡片模式已设为 {low}（本群生效）。")
            record = await asyncio.to_thread(self.db.latest_card, session_key)
            if not record or not (record.get("final_text") or "").strip():
                return await send_text("本会话还没有已完成的结果卡。")
            from .card_builder import build_card
            when = time.strftime("%m-%d %H:%M",
                                 time.localtime(record.get("created_at") or 0))
            card, _ = build_card(
                title="🔁 上一轮结果（重发）", color="blue",
                body_md=record["final_text"],
                footer_md=f"原卡片完成于 {when}；这是重发副本，原卡片按钮仍可点")
            await self.client.send_card(p.chat_id, card, p.message_id,
                                        reply_in_thread=in_thread)
            return {"status": "completed", "text": "card"}
        if name == "/board":
            if arg:
                return None  # entry CRUD is a text command (orchestrator)
            rows = await asyncio.to_thread(self.db.sessions_enriched, 100)
            rows = [r for r in rows if r.get("bot_id") == bot.get("id", "")]
            counts = await asyncio.to_thread(self.db.task_counts)
            entries = await asyncio.to_thread(self.db.list_board_entries,
                                              bot.get("id", ""), p.chat_id)
            from .card_builder import board_card
            card, _ = board_card(rows, failed_count=counts.get("failed", 0),
                                 current_key=session_key, entries=entries)
            await self.client.send_card(p.chat_id, card, p.message_id,
                                        reply_in_thread=in_thread)
            return {"status": "completed", "text": "board"}
        if name in ("/dashboard", "/dash"):
            module = arg.lower() if arg.lower() in (
                "sessions", "schedules", "stats", "groups", "settings") else "overview"
            body = await self._dashboard_body(module, p.chat_id)
            from .card_builder import dashboard_card
            card, _ = dashboard_card(module, body, session_key)
            await self.client.send_card(p.chat_id, card, p.message_id,
                                        reply_in_thread=in_thread)
            return {"status": "completed", "text": "dashboard"}
        if name == "/forklist":
            rows = await asyncio.to_thread(self.db.list_forks, session_key)
            from .card_builder import forklist_card
            card, _ = forklist_card(rows, session_key)
            await self.client.send_card(p.chat_id, card, p.message_id,
                                        reply_in_thread=in_thread)
            return {"status": "completed", "text": "forklist"}
        if name == "/rewind":
            if arg:
                return None  # undo / turn_id handled by orchestrator text path
            turns = await asyncio.to_thread(self.db.list_user_turns, session_key, 5)
            from .card_builder import rewind_card
            card, _ = rewind_card(turns, session_key)
            await self.client.send_card(p.chat_id, card, p.message_id,
                                        reply_in_thread=in_thread)
            return {"status": "completed", "text": "rewind"}
        if name == "/chat":
            if arg.startswith("manager"):
                return None  # orchestrator text path
            if arg.startswith("rename"):
                if not _admin_here():
                    return await send_text("改群名仅管理员可用。")
                new_name = arg[len("rename"):].strip()
                if not new_name:
                    return await send_text("用法：/chat rename <新群名>")
                try:
                    await self.client.rename_chat(p.chat_id, new_name)
                    return await send_text(f"✅ 群名已改为「{new_name[:60]}」。")
                except Exception as exc:
                    return await send_text(
                        f"改群名失败（{exc}）。多半缺 im:chat:update 类权限，"
                        "在开放平台开通并重新发布后再试。")
            return await send_text("用法：/chat rename <新群名>｜/chat manager <open_id>|clear|status")
        if name in ("/login", "/logout"):
            return await self._handle_login(p, name, send_text)
        if name == "/setup":
            if not _admin_here():
                return await send_text("权限自检仅管理员可用。")
            return await self._handle_setup(p, send_text)
        if name == "/upgrade":
            if not _admin_here():
                return await send_text("升级仅管理员可用。")
            return await self._handle_upgrade(p, arg, send_text)
        if name == "/tabs":
            if not _admin_here():
                return await send_text("群标签页管理仅管理员可用。")
            return await self._handle_tabs(p, arg, send_text)
        if name == "/whiteboard":
            if not _admin_here():
                return await send_text("白板创建仅管理员可用。")
            return await self._handle_whiteboard(p, arg, send_text)
        if name == "/top-notice":
            if not _admin_here():
                return await send_text("群公告管理仅管理员可用。")
            return await self._handle_top_notice(p, arg, send_text)
        if name == "/watch-comment":
            if not _admin_here():
                return await send_text("文档评论监听仅管理员可用。")
            return await self._handle_watch_comment(p, arg, session_key, send_text)
        if name == "/history":
            if not _admin_here():
                return await send_text("拉群历史仅管理员可用。")
            return await self._handle_history(p, arg, send_text)
        if name == "/commands":
            if not _admin_here():
                return await send_text("命令面板清单仅管理员可用。")
            return await self._handle_commands_panel(p, send_text)
        if name == "/preset":
            if arg.startswith("export"):
                return await self._handle_preset_export(p, send_text)
            if arg.startswith("import"):
                return await self._handle_preset_import(p, send_text)
            return None  # other preset actions: orchestrator text path
        return None


    # -- v16 intercept handlers ------------------------------------------------
    async def _fork_create(self, p, source_key: str, task_text: str) -> None:
        bot = self.bot
        src = await asyncio.to_thread(self.db.get_session, source_key)
        title = (src or {}).get("title") or "话题"
        try:
            chat = await self.client.create_chat(
                f"🌿 {title[:20]}分身", [p.sender_open_id])
        except Exception as exc:
            await self.client.send_text(
                p.chat_id,
                f"建群失败（{exc}）。多半缺 im:chat:create 权限：开放平台→权限管理开通，"
                "再到版本管理重新发布，之后 /fork --create 即可用。",
                p.message_id)
            return
        new_chat_id = chat.get("chat_id") or ""
        if not new_chat_id:
            await self.client.send_text(p.chat_id, "建群接口没返回 chat_id，稍后再试。",
                                        p.message_id)
            return
        anchor = f"fork_{int(time.time())}"
        new_key = f"{bot.get('id', '')}:{new_chat_id}:{anchor}"
        await asyncio.to_thread(self.db.ensure_session, new_key, bot.get("id", ""),
                                new_chat_id, "group", anchor)
        await self._seed_session(source_key, new_key, mark_fork=True)
        await self.client.send_text(
            p.chat_id, f"✅ 已建新群并把「{title}」的上下文带过去，任务在新群里跑。",
            p.message_id)
        card = StreamingCard(self.client, bot=bot, chat_id=new_chat_id,
                             reply_in_thread=True, session_key=new_key,
                             on_cardkit_disabled=lambda bid: self.db.set_bot_cardkit(bid, False))
        card.question = task_text
        card.db = self.db
        card.chat_type = "group"
        card.anchor_id = anchor
        card.user_open_id = p.sender_open_id

        async def reply(text: str) -> None:
            await self.client.send_text(new_chat_id, text)

        outcome = await self.orchestrator.handle_message(
            bot=bot, session_key=new_key, chat_id=new_chat_id,
            chat_type="group", anchor_id=anchor,
            user_open_id=p.sender_open_id, union_id=p.sender_union_id,
            text=task_text, attachments=[], quoted="", card=card, reply=reply)
        await self._deliver_media(outcome, card, new_chat_id, "", True)

    async def _create_group(self, p, name: str, task_text: str) -> None:
        bot = self.bot
        try:
            chat = await self.client.create_chat(name, [p.sender_open_id])
        except Exception as exc:
            await self.client.send_text(
                p.chat_id,
                f"建群失败（{exc}）。多半缺 im:chat:create 权限：开放平台→权限管理开通，"
                "再到版本管理重新发布，之后 /group 即可用。",
                p.message_id)
            return
        new_chat_id = chat.get("chat_id") or ""
        if not new_chat_id:
            await self.client.send_text(p.chat_id, "建群接口没返回 chat_id，稍后再试。",
                                        p.message_id)
            return
        anchor = f"group_{int(time.time())}"
        new_key = f"{bot.get('id', '')}:{new_chat_id}:{anchor}"
        await asyncio.to_thread(self.db.ensure_session, new_key, bot.get("id", ""),
                                new_chat_id, "group", anchor)
        await self.client.send_text(
            p.chat_id, f"✅ 群「{name[:60]}」已建好，你已被拉入。", p.message_id)
        await self.client.send_text(
            new_chat_id, f"👋 群「{name[:60]}」建好了，@我派活即可。")
        if task_text:
            card = StreamingCard(self.client, bot=bot, chat_id=new_chat_id,
                                 reply_in_thread=True, session_key=new_key,
                                 on_cardkit_disabled=lambda bid: self.db.set_bot_cardkit(bid, False))
            card.question = task_text
            card.db = self.db
            card.chat_type = "group"
            card.anchor_id = anchor
            card.user_open_id = p.sender_open_id

            async def reply(text: str) -> None:
                await self.client.send_text(new_chat_id, text)

            outcome = await self.orchestrator.handle_message(
                bot=bot, session_key=new_key, chat_id=new_chat_id,
                chat_type="group", anchor_id=anchor,
                user_open_id=p.sender_open_id, union_id=p.sender_union_id,
                text=task_text, attachments=[], quoted="", card=card, reply=reply)
            await self._deliver_media(outcome, card, new_chat_id, "", True)

    async def _handle_login(self, p, name: str, send_text):
        if name == "/logout":
            ok = await asyncio.to_thread(self.db.delete_user_token,
                                         p.sender_open_id)
            return await send_text("✅ 已退出登录，用户授权已清除。" if ok
                                   else "你还没有登录过（/login 开始授权）。")
        public_base = await asyncio.to_thread(self.db.get_setting,
                                              "public_base", "")
        if not public_base:
            cfg = await asyncio.to_thread(self.db.get_botconfig,
                                          self.bot.get("id", ""))
            public_base = cfg.get("public_base") or ""
        if not public_base:
            return await send_text(
                "用户授权登录需要一个公网回调地址（飞书 OAuth 要把授权码发回来）。\n"
                "配好隧道后（Tailscale Funnel 或任意 HTTPS 隧道指向本服务 18610 端口），"
                "发 /botconfig set public_base <https://你的域名>，再 /login 即可。\n"
                "回调地址需同时填到开放平台→安全设置→重定向 URL：<域名>/oauth/callback")
        import secrets as _secrets
        from urllib.parse import quote as _quote
        state = _secrets.token_urlsafe(16)
        await asyncio.to_thread(self.db.set_setting, f"oauth_state:{state}",
                                p.sender_open_id)
        redirect = f"{public_base}/oauth/callback"
        url = ("https://open.feishu.cn/open-apis/authen/v1/authorize"
               f"?app_id={self.bot.get('app_id', '')}"
               f"&redirect_uri={_quote(redirect, safe='')}&state={state}")
        return await send_text(
            "🔐 点开链接完成飞书授权（授权后 token 只存本机，不回显）：\n" + url)

    async def _handle_setup(self, p, send_text):
        lines = ["🛠 权限自检（/setup check）"]
        try:
            info = await self.client.bot_info()
            lines.append(f"✅ 机器人信息可读（{info.get('app_name') or 'muse'}）")
        except Exception as exc:
            lines.append(f"❌ 机器人信息读取失败：{exc}")
        try:
            await self.client.get_chat(p.chat_id)
            lines.append("✅ 群信息可读（im:chat:readonly）")
        except Exception as exc:
            lines.append(f"⚠️ 群信息读取失败：{exc}（核对 im:chat:readonly）")
        lines.append("")
        lines.append("以下功能需在开放平台开通对应权限并重新发布后生效"
                     "（权限管理→开通→版本管理→重新发布）：")
        lines.append("· im:message.group_msg — 群背景共享 /context-sharing、/history 拉群历史、清理历史死卡")
        lines.append("· im:chat:create — /group 建群、/fork --create、/relay --create")
        lines.append("· 置顶 pins 接口权限 — 卡片置顶（/card pin、运行中卡片置顶）")
        lines.append("· 群公告接口权限 — /top-notice")
        lines.append("· 群标签页接口权限 — /tabs")
        lines.append("· 白板创建权限 — /whiteboard")
        lines.append("· drive 评论读取权限 — /watch-comment")
        lines.append("· 消息加急权限 — reply 的 urgent（app/sms/phone）")
        lines.append("· application:app_slash_command + 应用功能→机器人→命令配置 — 原生命令面板（/commands 看清单）")
        lines.append("")
        lines.append("事件订阅需保持：im.message.receive_v1、card.action.trigger（长连接）。")
        return await send_text("\n".join(lines))

    async def _handle_upgrade(self, p, arg: str, send_text):
        import zipfile
        project_root = Path(__file__).resolve().parents[2]
        files_dir = project_root.parent
        packages = sorted(files_dir.glob("muse2lark-safe-v*.zip"))
        parts = arg.split(None, 1)
        if not parts or parts[0] in ("list", "ls"):
            if not packages:
                return await send_text(f"在 {files_dir} 没找到升级包。")
            return await send_text(
                "可升级包：\n" + "\n".join(f"· {pkg.name}" for pkg in packages)
                + "\n用法：/upgrade apply <包名>（先在暂存区跑全量测试，全过才替换并重启）")
        if parts[0] != "apply" or len(parts) < 2:
            return await send_text("用法：/upgrade list｜/upgrade apply <包名>")
        target = next((pkg for pkg in packages if pkg.name == parts[1].strip()), None)
        if target is None:
            return await send_text("没找到这个包（/upgrade list 查看）。")
        staging = Path("/tmp") / f"muse2lark-upgrade-{int(time.time())}"
        try:
            with zipfile.ZipFile(target) as zf:
                zf.extractall(staging)
        except Exception as exc:
            return await send_text(f"解压失败：{exc}")
        inner = next((d for d in staging.iterdir()
                      if (d / "src" / "muse2lark").is_dir()), staging)
        env = dict(os.environ)
        env["PYTHONPATH"] = str(inner / "src")
        proc = await asyncio.to_thread(
            subprocess.run,
            [sys.executable, "-m", "unittest", "discover", "-s", "tests"],
            cwd=str(inner), env=env, capture_output=True, text=True, timeout=600)
        if proc.returncode != 0:
            tail = (proc.stdout + proc.stderr)[-800:]
            return await send_text(f"❌ 暂存区测试没全过，已放弃升级。\n{tail}")
        import shutil
        for sub in ("src", "web"):
            src_dir = inner / sub
            if src_dir.is_dir():
                shutil.copytree(src_dir, project_root / sub, dirs_exist_ok=True)
        result = await send_text(
            f"✅ 升级包 {target.name} 测试全过，代码已替换，服务将在几秒内重启生效。")
        import threading
        threading.Timer(2.0, lambda: os._exit(0)).start()
        return result

    async def _handle_tabs(self, p, arg: str, send_text):
        parts = arg.split(None, 2)
        action = parts[0].lower() if parts else "list"
        try:
            if action == "list":
                data = await self.client.list_chat_tabs(p.chat_id)
                items = data.get("items") or data.get("tabs") or []
                if not items:
                    return await send_text("本群还没有标签页。/tabs add <名称> <链接> 添加。")
                return await send_text("群标签页：\n" + "\n".join(
                    f"· {it.get('tab_name') or it.get('name', '')}（{it.get('tab_id') or it.get('id', '')}）"
                    for it in items))
            if action == "add" and len(parts) >= 3:
                await self.client.create_chat_tab(p.chat_id, parts[1], parts[2])
                return await send_text(f"✅ 标签页「{parts[1][:30]}」已添加。")
            if action == "del" and len(parts) >= 2:
                await self.client.delete_chat_tab(p.chat_id, parts[1])
                return await send_text("✅ 标签页已删除。")
            return await send_text("用法：/tabs list｜/tabs add <名称> <链接>｜/tabs del <tab_id>")
        except Exception as exc:
            return await send_text(
                f"标签页操作失败（{exc}）。多半缺群标签页接口权限，"
                "在开放平台开通并重新发布后再试。")

    async def _handle_whiteboard(self, p, arg: str, send_text):
        key = f"whiteboards:{self.bot.get('id', '')}:{p.chat_id}"
        parts = arg.split(None, 1)
        action = parts[0].lower() if parts else "list"
        if action == "list":
            boards = await asyncio.to_thread(self.db.get_setting, key, []) or []
            if not boards:
                return await send_text("本群还没有建过白板。/whiteboard create <标题> 创建。")
            return await send_text("本群白板：\n" + "\n".join(
                f"· {b.get('title', '')}｜{b.get('id', '')}" for b in boards))
        if action == "create":
            title = parts[1].strip() if len(parts) > 1 else "白板"
            try:
                data = await self.client.create_whiteboard(title)
            except Exception as exc:
                return await send_text(
                    f"白板创建失败（{exc}）。多半缺白板创建权限，"
                    "在开放平台开通并重新发布后再试。")
            board_id = (data.get("whiteboard_id") or data.get("id")
                        or data.get("token") or "")
            boards = await asyncio.to_thread(self.db.get_setting, key, []) or []
            boards.append({"title": title[:60], "id": board_id})
            await asyncio.to_thread(self.db.set_setting, key, boards[-20:])
            link = f"https://feishu.cn/board/{board_id}" if board_id else "（接口未返回 id）"
            return await send_text(f"✅ 白板「{title[:60]}」已创建：{link}")
        return await send_text("用法：/whiteboard create <标题>｜/whiteboard list")

    async def _handle_top_notice(self, p, arg: str, send_text):
        parts = arg.split(None, 1)
        action = parts[0].lower() if parts else "get"
        try:
            if action == "get":
                data = await self.client.get_announcement(p.chat_id)
                content = data.get("content") or data.get("announcement") or ""
                return await send_text(f"📌 当前群公告：{content or '（空）'}")
            if action == "set":
                content = parts[1].strip() if len(parts) > 1 else ""
                if not content:
                    return await send_text("用法：/top-notice set <公告文本>")
                await self.client.set_announcement(p.chat_id, content)
                return await send_text("✅ 群公告已更新。")
            if action == "clear":
                await self.client.set_announcement(p.chat_id, "")
                return await send_text("✅ 群公告已清空。")
            return await send_text("用法：/top-notice get|set <文本>|clear")
        except Exception as exc:
            return await send_text(
                f"群公告操作失败（{exc}）。多半缺群公告接口权限，"
                "在开放平台开通并重新发布后再试。")

    async def _handle_watch_comment(self, p, arg: str, session_key: str, send_text):
        import re as _re
        parts = arg.split(None, 1)
        action = parts[0].lower() if parts else ""
        if action == "list":
            rows = await asyncio.to_thread(self.db.list_doc_watches,
                                           self.bot.get("id", ""))
            rows = [r for r in rows if r.get("chat_id") == p.chat_id]
            if not rows:
                return await send_text("本群没有文档监听。/watch-comment <文档链接> 登记。")
            return await send_text("文档监听：\n" + "\n".join(
                f"· {r['id']}｜{r['doc_token'][:24]}…｜{'启用' if r['enabled'] else '停用'}"
                for r in rows))
        if action == "del":
            watch_id = parts[1].strip() if len(parts) > 1 else ""
            ok = await asyncio.to_thread(self.db.delete_doc_watch, watch_id)
            return await send_text("✅ 监听已删除。" if ok else "没找到这个监听。")
        m = _re.search(r"/(docx|wiki|sheets|base)/([A-Za-z0-9_-]+)", arg)
        if not m:
            return await send_text(
                "用法：/watch-comment <飞书文档链接>（含 /docx/ 或 /wiki/ 的链接）｜list｜del <id>")
        doc_type = "docx" if m.group(1) in ("docx", "wiki") else m.group(1)
        watch = await asyncio.to_thread(self.db.add_doc_watch,
                                        self.bot.get("id", ""), p.chat_id,
                                        session_key, m.group(2), doc_type)
        return await send_text(
            f"✅ 已监听文档评论（{watch['id']}）。新评论会发到本群提醒；"
            "若缺 drive 评论权限，首次轮询会说明并停用。")

    async def _handle_history(self, p, arg: str, send_text):
        try:
            n = int(arg.split()[0]) if arg.split() else 20
        except ValueError:
            n = 20
        try:
            data = await self.client.list_chat_messages(p.chat_id, n)
        except Exception as exc:
            return await send_text(
                f"拉群历史失败（{exc}）。需要 im:message.group_msg 权限，"
                "在开放平台开通并重新发布后再试。")
        items = data.get("items") or []
        if not items:
            return await send_text("没拉到历史消息。")
        lines = [f"🕘 最近 {len(items)} 条群消息（新→旧）："]
        for it in items[:20]:
            raw = (it.get("body") or {}).get("content", "")
            try:
                text = json.loads(raw).get("text", "") if raw else ""
            except ValueError:
                text = ""
            lines.append(f"· {text[:80] or '[' + (it.get('msg_type') or '消息') + ']'}")
        return await send_text("\n".join(lines))

    async def _handle_commands_panel(self, p, send_text):
        from ..session.commands import ADMIN_COMMANDS, CONTROL_COMMANDS
        names = sorted(ADMIN_COMMANDS | CONTROL_COMMANDS |
                       {"help", "new", "stop", "status", "summary", "chat",
                        "img", "vid", "queue", "btw", "fork", "quote"})
        payload = [{"command": n, "description": f"muse2lark /{n}"} for n in names]
        path = self.media_dir / "slash-commands.json"
        self.media_dir.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(payload, ensure_ascii=False, indent=2),
                        encoding="utf-8")
        await self.client.send_media_message(p.chat_id, "file", path,
                                             p.message_id)
        return await send_text(
            "原生命令面板注册清单已附上（slash-commands.json）。"
            "在开放平台→应用功能→机器人→命令里按清单添加，并开通 "
            "application:app_slash_command 权限、重新发布后，"
            "飞书输入框的 / 面板即可用（服务端已能识别原生斜杠命令）。")

    async def _handle_preset_export(self, p, send_text):
        bot_id = self.bot.get("id", "")
        payload = {
            "presets": await asyncio.to_thread(self.db.list_presets, bot_id,
                                               p.chat_id),
            "chat_settings": await asyncio.to_thread(self.db.get_chat_settings,
                                                     bot_id, p.chat_id),
            "role_profiles": await asyncio.to_thread(self.db.list_role_profiles,
                                                     bot_id),
        }
        path = self.media_dir / f"preset-export-{int(time.time())}.json"
        self.media_dir.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(payload, ensure_ascii=False, indent=2),
                        encoding="utf-8")
        await self.client.send_media_message(p.chat_id, "file", path,
                                             p.message_id)
        return await send_text("✅ 预设导出文件已发送（/preset import 带此文件可导回）。")

    async def _handle_preset_import(self, p, send_text):
        if not p.attachments:
            return await send_text(
                "用法：/preset import 并附上导出的 JSON 文件（或用管理 API "
                "POST /admin/presets/import）。")
        att = p.attachments[0]
        try:
            data = await self.client.download_resource(
                p.message_id, att["file_key"], "file")
            payload = json.loads(data.decode("utf-8"))
        except Exception as exc:
            return await send_text(f"导入文件读取失败：{exc}")
        bot_id = self.bot.get("id", "")
        count = 0
        for preset in payload.get("presets") or []:
            await asyncio.to_thread(self.db.save_preset, bot_id, p.chat_id,
                                    preset.get("name", "导入预设"), preset)
            count += 1
        for prof in payload.get("role_profiles") or []:
            await asyncio.to_thread(self.db.save_role_profile, bot_id,
                                    prof.get("name", "导入档案"),
                                    prof.get("role_prompt", ""),
                                    prof.get("caps", ""))
            count += 1
        settings = payload.get("chat_settings") or {}
        fields = {k: settings[k] for k in
                  ("mention_mode", "reply_mode", "role_prompt", "role_caps")
                  if settings.get(k)}
        if fields:
            await asyncio.to_thread(self.db.set_chat_setting, bot_id,
                                    p.chat_id, **fields)
        return await send_text(f"✅ 导入完成：{count} 项预设/档案已写入本群。")

    async def _seed_session(self, source_key: str, target_key: str,
                            mark_fork: bool = False) -> None:
        """Copy summary + recent turns from source into target (fork/resume)."""
        src = await asyncio.to_thread(self.db.get_session, source_key)
        hist = await asyncio.to_thread(self.db.history, source_key, 12)
        if src and src.get("summary"):
            await asyncio.to_thread(self.db.update_session, target_key,
                                    summary=src["summary"])
        if mark_fork:
            await asyncio.to_thread(self.db.update_session, target_key,
                                    forked_from=source_key)
        for h in hist:
            await asyncio.to_thread(
                self.db.add_turn, target_key, h.get("user_open_id", ""),
                h.get("role", "user"), h.get("content", ""),
                engine_id=self.orchestrator.engine.engine_id)

    async def _btw(self, p, session_key: str, anchor_id: str, question: str) -> None:
        """Side question (botmux /btw): answer in a throwaway session so
        the main topic's context and queue stay untouched. The btw
        session is archived right after, keeping /sessions clean."""
        bot = self.bot
        btw_key = f"{session_key}:btw:{int(time.time())}"
        in_thread = bool(bot.get("reply_in_thread", True)) and p.chat_type == "group"
        await asyncio.to_thread(self.db.ensure_session, btw_key, bot.get("id", ""),
                                p.chat_id, p.chat_type, anchor_id)
        card = StreamingCard(self.client, bot=bot, chat_id=p.chat_id,
                             reply_to=p.message_id,
                             reply_in_thread=in_thread, session_key=btw_key,
                             on_cardkit_disabled=lambda bid: self.db.set_bot_cardkit(bid, False))
        card.question = f"💬 插问：{question}"
        card.db = self.db
        card.chat_type = p.chat_type
        card.anchor_id = anchor_id
        card.user_open_id = p.sender_open_id

        async def reply(text: str) -> None:
            await self.client.send_text(p.chat_id, text, p.message_id,
                                        reply_in_thread=in_thread)

        try:
            outcome = await self.orchestrator.handle_message(
                bot=bot, session_key=btw_key, chat_id=p.chat_id,
                chat_type=p.chat_type, anchor_id=anchor_id,
                user_open_id=p.sender_open_id, union_id=p.sender_union_id,
                text=question, attachments=[], quoted="", card=card, reply=reply)
            await self._deliver_media(outcome, card, p.chat_id, p.message_id, in_thread)
        finally:
            await asyncio.to_thread(self.db.archive_session, btw_key)

    async def _fork(self, p, source_key: str, task_text: str) -> None:
        bot = self.bot
        src = await asyncio.to_thread(self.db.get_session, source_key)
        title = (src or {}).get("title") or "当前话题"
        if p.chat_type == "group":
            root_msg = await self.client.send_text(
                p.chat_id, f"🌿 分叉自「{title}」：{task_text[:60]}")
            anchor = root_msg or p.message_id
            in_thread = True
        else:
            anchor = f"fork_{int(time.time())}"
            in_thread = False
        new_key = f"{bot.get('id', '')}:{p.chat_id}:{anchor}"
        await asyncio.to_thread(self.db.ensure_session, new_key, bot.get("id", ""),
                                p.chat_id, p.chat_type, anchor)
        await self._seed_session(source_key, new_key, mark_fork=True)
        card = StreamingCard(self.client, bot=bot, chat_id=p.chat_id,
                             reply_to=anchor if p.chat_type == "group" else p.message_id,
                             reply_in_thread=in_thread, session_key=new_key,
                             on_cardkit_disabled=lambda bid: self.db.set_bot_cardkit(bid, False))
        card.question = task_text
        card.db = self.db
        card.chat_type = p.chat_type
        card.anchor_id = anchor
        card.user_open_id = p.sender_open_id

        async def reply(text: str) -> None:
            await self.client.send_text(p.chat_id, text, anchor,
                                        reply_in_thread=in_thread)

        outcome = await self.orchestrator.handle_message(
            bot=bot, session_key=new_key, chat_id=p.chat_id,
            chat_type=p.chat_type, anchor_id=anchor,
            user_open_id=p.sender_open_id, union_id=p.sender_union_id,
            text=task_text, attachments=[], quoted="", card=card, reply=reply)
        await self._deliver_media(outcome, card, p.chat_id, anchor, in_thread)

    async def _dashboard_body(self, module: str, chat_id: str = "") -> str:
        import datetime as _dt
        day_start = _dt.datetime.now(_dt.timezone(_dt.timedelta(hours=8))).replace(
            hour=0, minute=0, second=0, microsecond=0).timestamp()
        stats = await asyncio.to_thread(self.db.stats, day_start)
        if module == "sessions":
            rows = await asyncio.to_thread(self.db.sessions_enriched, 50)
            rows = [r for r in rows if r.get("bot_id") == self.bot.get("id", "")]
            from .card_builder import _STATE_LABELS, _rel_time
            lines = [f"{_STATE_LABELS.get(r.get('state'), '')} **{(r.get('title') or '未命名')[:24]}**"
                     f"｜{r.get('turns', 0)} 条｜{_rel_time(r.get('last_active_at') or 0)}"
                     for r in rows[:10]]
            return "\n".join(lines) or "还没有会话。"
        if module == "schedules":
            from ..session.schedules import describe
            rows = await asyncio.to_thread(self.db.list_schedules, "")
            rows = [r for r in rows if r.get("bot_id") == self.bot.get("id", "")]
            return "\n".join(describe(r) for r in rows[:12]) or "还没有定时任务。"
        if module == "groups":
            bot_id = self.bot.get("id", "")
            settings_rows = await asyncio.to_thread(self.db.list_chat_settings, bot_id)
            all_sessions = await asyncio.to_thread(self.db.list_sessions)
            counts: dict[str, int] = {}
            for sess in all_sessions:
                if sess.get("bot_id") == bot_id:
                    counts[sess["chat_id"]] = counts.get(sess["chat_id"], 0) + 1
            chat_ids = sorted(set(counts) | {r["chat_id"] for r in settings_rows})
            if not chat_ids:
                return "还没有群组数据。"
            lines = [f"👥 群组（{len(chat_ids)}）："]
            by_chat = {r["chat_id"]: r for r in settings_rows}
            for cid in chat_ids[:10]:
                cfg = by_chat.get(cid) or {}
                lines.append(
                    f"· {cid[:24]}…｜会话 {counts.get(cid, 0)}｜"
                    f"@{cfg.get('mention_mode') or '默认'}｜回复 {cfg.get('reply_mode') or '默认'}｜"
                    f"卡片 {cfg.get('card_mode') or 'on'}｜思维步骤 {'开' if cfg.get('cot', 1) else '关'}")
            return "\n".join(lines)
        if module == "settings":
            bot_id = self.bot.get("id", "")
            cfg = await asyncio.to_thread(self.db.get_chat_settings, bot_id, chat_id)
            botcfg = await asyncio.to_thread(self.db.get_botconfig, bot_id)
            return ("⚙️ 本群设置\n"
                    f"@策略 {cfg.get('mention_mode') or '默认'}（/mention-mode）｜"
                    f"回复模式 {cfg.get('reply_mode') or '默认'}（/reply-mode）\n"
                    f"卡片 {cfg.get('card_mode') or 'on'}（/card on|off|pin）｜"
                    f"思维步骤 {'开' if cfg.get('cot', 1) else '关'}（/cot）｜"
                    f"语言 {cfg.get('lang') or 'zh'}（/lang）\n"
                    f"角色 {cfg.get('role_prompt') or '（无）'}（/role）｜"
                    f"能力标签 {cfg.get('role_caps') or '（无）'}\n"
                    f"群背景共享 {'开' if cfg.get('context_sharing') else '关'}"
                    "（/context-sharing）\n"
                    f"归属 {cfg.get('owner_open_id') or '未认领'}（/assistant）｜"
                    f"manager {cfg.get('manager_open_id') or '未设置'}（/chat manager）\n"
                    f"机器人：并发 {botcfg.get('concurrency', '默认')}｜"
                    f"媒体保留 {botcfg.get('media_ttl_hours', '默认')}h（/botconfig）")
        t, s = stats["tasks"], stats["sessions"]
        rate = f"{t['today_success_rate']:.0%}" if t["today_success_rate"] is not None else "—"
        if module == "stats":
            fb = stats["feedback"]
            return (f"今日任务 {t['today_count']} 个｜成功率 {rate}｜平均耗时 {t['avg_elapsed_s']}s\n"
                    f"待处理 {t['pending']}｜反馈 👍 {fb.get('up', fb.get('good', 0))} "
                    f"👎 {fb.get('down', fb.get('bad', 0))}\n"
                    f"会话共 {s['total']}（归档 {s['archived']}）｜定时任务启用 {stats['schedules']['enabled']} 个")
        return (f"🟢 运行中会话 {s['running']}｜🟠 需要你 {s['attention']}｜"
                f"待处理任务 {t['pending']}\n"
                f"今日任务 {t['today_count']} 个｜成功率 {rate}｜平均耗时 {t['avg_elapsed_s']}s\n"
                f"会话共 {s['total']}（归档 {s['archived']}）｜定时任务启用 {stats['schedules']['enabled']} 个\n"
                "发 /sessions 看会话看板，/schedule list 管定时任务。")

    async def _aggregate_check(self, p, outcome: dict, card) -> None:
        """When several parallel turns finish around the same time, send
        one summary instead of making the user hunt through topics."""
        status = outcome.get("status", "")
        if status not in ("completed", "failed"):
            return
        label = " ".join((card.question or "任务").split())[:24]
        now = time.time()
        self._recent_completions = [
            c for c in self._recent_completions if now - c[0] < 180]
        self._recent_completions.append((now, label, status))
        if self.orchestrator.active_count() > 0 or len(self._recent_completions) < 2:
            return
        items = self._recent_completions
        self._recent_completions = []
        lines = [f"📬 并行任务汇总：{len(items)} 个已结束"]
        for _ts, lbl, st in items:
            lines.append(f"{'✅' if st == 'completed' else '❌'} {lbl}")
        lines.append("结果在各自话题的卡片里。")
        target_chat = p.chat_id
        sessions = await asyncio.to_thread(self.db.list_sessions)
        p2p = next((s for s in sessions if s.get("chat_type") == "p2p"
                    and s.get("bot_id") == self.bot.get("id", "")), None)
        if p2p:
            target_chat = p2p["chat_id"]
        try:
            await self.client.send_text(target_chat, "\n".join(lines))
        except Exception:
            pass

    async def _rerun(self, record: dict, clicker_open_id: str, text: str = "") -> None:
        """Retry/suggest button: run a fresh turn in the same session."""
        bot = self.bot
        # Stay in the original topic: reply to the old card (or the topic
        # root) with reply_in_thread. reply_to="" used to drop the retry
        # card into the group's main flow (2026-12-07 bug).
        chat_type = record.get("chat_type") or "p2p"
        in_thread = bool(bot.get("reply_in_thread", True)) and chat_type == "group"
        reply_to = record.get("message_id") or record.get("anchor_id") or ""
        card = StreamingCard(
            self.client, bot=bot, chat_id=record["chat_id"],
            reply_to=reply_to, reply_in_thread=in_thread,
            session_key=record["session_key"],
            on_cardkit_disabled=lambda bid: self.db.set_bot_cardkit(bid, False))
        card.question = text or record["question"]
        card.db = self.db
        card.chat_type = chat_type
        card.anchor_id = record.get("anchor_id") or ""
        card.user_open_id = clicker_open_id

        async def reply(text: str) -> None:
            await self.client.send_text(record["chat_id"], text, reply_to,
                                        reply_in_thread=in_thread)

        attachments = []
        if not text:
            # Pure retry: re-attach the original message's media so an
            # image question retries with its image, not text-only.
            stored = await asyncio.to_thread(
                self.db.user_turn_attachments, record["session_key"],
                record["question"], float(record.get("created_at") or 0))
            for att in stored:
                try:
                    data = await self.client.download_resource(
                        att.get("message_id", ""), att["file_key"],
                        "image" if att.get("kind") == "image" else "file")
                    attachments.append({**att, "data": data, "size": len(data)})
                except Exception:
                    log.warning("retry attachment re-download failed: %s",
                                att.get("name", ""))
        try:
            await self.orchestrator.handle_message(
                bot=bot, session_key=record["session_key"],
                chat_id=record["chat_id"], chat_type=card.chat_type,
                anchor_id=card.anchor_id, user_open_id=clicker_open_id,
                text=text or record["question"], card=card, reply=reply,
                attachments=attachments)
        except Exception:
            log.exception("retry rerun failed")

    async def sweep_topic_summaries(self) -> int:
        """Post a 📌 小结 card into group topics idle for 2h+ (once each)."""
        due = await asyncio.to_thread(
            self.db.topic_sessions_needing_summary, time.time())
        done = 0
        for session in due:
            if session.get("bot_id") != self.bot.get("id"):
                continue
            if done >= 3:
                break
            try:
                await self.run_topic_summary(session)
                done += 1
            except Exception:
                log.exception("topic summary failed for %s",
                              session.get("session_key"))
        return done

    async def run_topic_summary(self, session: dict) -> None:
        bot = self.bot
        in_thread = bool(bot.get("reply_in_thread", True))
        card = StreamingCard(
            self.client, bot=bot, chat_id=session["chat_id"],
            reply_to=session.get("anchor_id", ""), reply_in_thread=in_thread,
            session_key=session["session_key"],
            on_cardkit_disabled=lambda bid: self.db.set_bot_cardkit(bid, False))
        card.question = "📌 话题小结"
        card.db = self.db
        card.chat_type = "group"
        card.anchor_id = session.get("anchor_id", "")

        async def reply(text: str) -> None:
            await self.client.send_text(session["chat_id"], text,
                                        session.get("anchor_id", ""),
                                        reply_in_thread=in_thread)

        outcome = await self.orchestrator.handle_message(
            bot=bot, session_key=session["session_key"],
            chat_id=session["chat_id"], chat_type="group",
            anchor_id=session.get("anchor_id", ""),
            user_open_id=(bot.get("admin_users") or [""])[0],
            text=TOPIC_SUMMARY_PROMPT, card=card, reply=reply)
        await self._deliver_media(outcome, card, session["chat_id"],
                                  session.get("anchor_id", ""), in_thread)
        await asyncio.to_thread(self.db.mark_topic_summary,
                                session["session_key"], time.time())

    async def sweep_stale_cards(self, older_than: float) -> int:
        """Finalize cards orphaned by restarts/timeouts so none stay
        frozen at 正在处理 forever."""
        from .card_builder import status_card
        records = await asyncio.to_thread(self.db.stale_cards, older_than)
        swept = 0
        for rec in records:
            if rec.get("bot_id") != self.bot.get("id"):
                continue
            card, _ = status_card(
                "failed",
                "这条回复已中断（服务重启或处理超时）。点「重试」可重新执行，或直接重新发送问题。",
                session_key=rec["session_key"], turn_id=rec["turn_id"],
                question=rec.get("question", ""))
            seq = int(rec.get("sequence") or 0) + 1
            try:
                if rec.get("mode") == "cardkit" and rec.get("card_id"):
                    await self.client.cardkit_finalize(rec["card_id"], card, seq)
                elif rec.get("message_id"):
                    await self.client.patch_message(rec["message_id"], card)
                else:
                    raise RuntimeError("no card handle")
                await asyncio.to_thread(self.db.upsert_card, rec["turn_id"],
                                        state="failed", sequence=seq)
                swept += 1
            except Exception:
                # The original card is unreachable (e.g. cardkit entity
                # never bound to a message). Post a fresh 已中断 card in
                # the same thread so the user still gets a retry button,
                # then close the record instead of failing forever.
                log.warning("stale card sweep failed for %s; sending fallback card",
                            rec["turn_id"])
                try:
                    in_thread = bool(self.bot.get("reply_in_thread", True)) \
                        and rec.get("chat_type") == "group"
                    await self.client.send_card(
                        rec.get("chat_id", ""), card,
                        rec.get("message_id") or rec.get("anchor_id") or "",
                        reply_in_thread=in_thread)
                    await asyncio.to_thread(self.db.upsert_card, rec["turn_id"],
                                            state="failed", sequence=seq)
                    swept += 1
                except Exception:
                    log.exception("stale card fallback also failed for %s",
                                  rec["turn_id"])
        return swept

    # -- WS lifecycle ------------------------------------------------------------
    # lark-oapi's ws client captures a module-global event loop at import
    # time, so the WS connection runs in a child process (ws_runner) that
    # forwards events to /internal/ws-event. See ws_runner.py.
    def _fingerprint(self) -> tuple:
        b = self.bot
        return (b.get("app_id", ""), b.get("app_secret", ""),
                b.get("brand", "feishu"), bool(b.get("enabled")),
                b.get("bot_open_id", ""))

    def ws_alive(self) -> bool:
        return self._proc is not None and self._proc.poll() is None

    def start_ws(self) -> bool:
        import importlib.util
        if importlib.util.find_spec("lark_oapi") is None:
            log.warning("lark-oapi not installed; bot %s stays offline", self.bot.get("id"))
            return False
        if not self.bot.get("app_id") or not self.bot.get("app_secret"):
            log.warning("bot %s missing credentials; stays offline", self.bot.get("id"))
            return False
        if self.ws_alive():
            return True
        data_dir = self.db.path.parent
        log_path = data_dir / f"ws-runner-{self.bot.get('id')}.log"
        env = dict(os.environ)
        env["MUSE2LARK_PROXY_FILE"] = str(data_dir / "proxy.env")
        src_dir = str(Path(__file__).resolve().parents[2])
        env["PYTHONPATH"] = src_dir + (os.pathsep + env["PYTHONPATH"]
                                       if env.get("PYTHONPATH") else "")
        log_file = open(log_path, "ab")
        self._proc = subprocess.Popen(
            _ws_command(self.bot["id"], str(data_dir)),
            env=env, stdout=log_file, stderr=log_file,
            stdin=subprocess.DEVNULL, start_new_session=True)
        log.info("ws runner spawned for bot %s pid=%s", self.bot.get("id"),
                 self._proc.pid)
        return True

    def stop_ws(self) -> None:
        if self._proc is not None and self._proc.poll() is None:
            self._proc.terminate()
            try:
                self._proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self._proc.kill()
        self._proc = None


class BotRegistry:
    def __init__(self, db, orchestrator, main_loop, media_dir: Path | None = None):
        self.db = db
        self.orchestrator = orchestrator
        self.main_loop = main_loop
        self.media_dir = media_dir
        self.runtimes: dict[str, BotRuntime] = {}

    def refresh(self) -> dict:
        started = []
        for bot in self.db.list_bots(masked=False):
            if not bot.get("enabled"):
                rt = self.runtimes.pop(bot["id"], None)
                if rt is not None:
                    rt.stop_ws()
                continue
            rt = self.runtimes.get(bot["id"])
            if rt is not None and rt._fingerprint() != BotRuntime(
                    bot, self.orchestrator, self.db, self.main_loop,
                    media_dir=self.media_dir)._fingerprint():
                rt.stop_ws()
                rt = None
            if rt is None:
                rt = BotRuntime(bot, self.orchestrator, self.db, self.main_loop,
                                media_dir=self.media_dir)
                self.runtimes[bot["id"]] = rt
            if not rt.ws_alive() and rt.start_ws():
                started.append(bot["id"])
        return {"bots": list(self.runtimes), "ws_started": started}

    def get(self, bot_id: str) -> BotRuntime | None:
        return self.runtimes.get(bot_id)
