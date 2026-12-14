"""Offline deterministic tests (unittest, stdlib only).

Run: PYTHONPATH=src python3 -m unittest discover -s tests -v
"""
import asyncio
import json
import struct
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from muse2lark.config import Config
from muse2lark.engine.base import Engine, EngineResult
from muse2lark.engine.mail_bridge import MailBridgeEngine
from muse2lark.engine.media_safety import validate_attachments, video_duration_seconds
from muse2lark.engine.mock_engine import MockEngine
from muse2lark.feishu.card_builder import (CARD_BUDGET, ask_card, build_card,
                                           format_duration, steps_md, usage_footer,
                                           status_card)
from muse2lark.feishu.message_parser import parse_event, should_trigger
from muse2lark.feishu.streaming_card import CardKitPermissionError, FeishuAPIError, StreamingCard
from muse2lark.security import check_api_key, redact_secrets, safe_media_name, validate_public_url
from muse2lark.session.commands import authorize, parse_command
from muse2lark.session.db import DB
from muse2lark.feishu.bots import BotRuntime, _ws_command, _ws_domain
from muse2lark.session.orchestrator import Orchestrator


def run(coro):
    return asyncio.run(coro)


class TmpMixin:
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.db = DB(self.dir / "t.sqlite3")

    def tearDown(self):
        self.tmp.cleanup()


BOT = {"id": "bot1", "allow_all": False, "allowed_users": ["ou_user"],
       "admin_users": ["ou_admin"], "default_mode": "auto", "cardkit_enabled": True,
       "reply_in_thread": True, "topic_follow_without_at": True, "bot_open_id": "ou_bot"}


class TestSecurity(unittest.TestCase):
    def test_redact(self):
        out = redact_secrets("Authorization: Bearer abc123 api_key=xyz m2l_secretsecret")
        self.assertNotIn("abc123", out)
        self.assertNotIn("xyz", out)
        self.assertNotIn("secretsecret", out)

    def test_api_key(self):
        self.assertTrue(check_api_key("m2l_x", "m2l_x"))
        self.assertFalse(check_api_key("m2l_y", "m2l_x"))
        self.assertFalse(check_api_key("", "m2l_x"))

    def test_ssrf(self):
        ok, _ = validate_public_url("http://127.0.0.1/admin")
        self.assertFalse(ok)
        ok, _ = validate_public_url("ftp://example.com/x")
        self.assertFalse(ok)
        ok, _ = validate_public_url("https://example.com/x",
                                    resolver=lambda h: ["93.184.216.34"])
        self.assertTrue(ok)
        ok, _ = validate_public_url("https://evil.example/x",
                                    resolver=lambda h: ["10.0.0.5"])
        self.assertFalse(ok)
        ok, _ = validate_public_url("https://evil.example/x",
                                    resolver=lambda h: ["::ffff:127.0.0.1"])
        self.assertFalse(ok)

    def test_safe_media_name(self):
        self.assertTrue(safe_media_name("a.png"))
        self.assertFalse(safe_media_name("../a.png"))
        self.assertFalse(safe_media_name("a/b.png"))
        self.assertFalse(safe_media_name(".."))


class TestDB(TmpMixin, unittest.TestCase):
    def test_dedupe_atomic(self):
        self.assertTrue(self.db.mark_seen("b", "m1"))
        self.assertFalse(self.db.mark_seen("b", "m1"))
        self.assertTrue(self.db.mark_seen("b", "m2"))

    def test_seen_senders(self):
        self.assertEqual(self.db.seen_senders(), [])
        self.db.record_seen_sender("ou_user", "on_1", "group")
        self.db.record_seen_sender("ou_user", "on_1", "p2p")
        self.db.record_seen_sender("ou_other", "", "group")
        senders = self.db.seen_senders()
        self.assertEqual(len(senders), 2)
        user = next(s for s in senders if s["open_id"] == "ou_user")
        self.assertEqual(user["count"], 2)
        self.assertEqual(user["chat_type"], "p2p")
        self.db.record_seen_sender("", "", "group")
        self.assertEqual(len(self.db.seen_senders()), 2)

    def test_ws_domain_variants(self):
        class NewLark:
            FEISHU_DOMAIN = "https://open.feishu.cn"
            LARK_DOMAIN = "https://open.larksuite.com"

        class OldLark:
            class Domain:
                FEISHU = "feishu-enum"
                LARK = "lark-enum"

        self.assertEqual(_ws_domain(NewLark, "feishu"), "https://open.feishu.cn")
        self.assertEqual(_ws_domain(NewLark, "lark"), "https://open.larksuite.com")
        self.assertEqual(_ws_domain(OldLark, "feishu"), "feishu-enum")
        self.assertEqual(_ws_domain(OldLark, "lark"), "lark-enum")

    def test_ws_runner_spawn(self):
        import sys as _sys
        from unittest import mock
        cmd = _ws_command("bot_1", "/tmp/data")
        self.assertEqual(cmd[:3], [_sys.executable, "-m", "muse2lark.feishu.ws_runner"])
        self.assertIn("--bot-id", cmd)
        bot = {"id": "bot_1", "app_id": "cli_x", "app_secret": "s3cret",
               "brand": "feishu", "enabled": True}
        rt = BotRuntime(bot, orchestrator=None, db=self.db, main_loop=None)
        fake_proc = mock.Mock()
        fake_proc.poll.return_value = None
        fake_proc.pid = 4242
        with mock.patch("importlib.util.find_spec", return_value=object()), \
                mock.patch("muse2lark.feishu.bots.subprocess.Popen",
                           return_value=fake_proc) as popen:
            self.assertTrue(rt.start_ws())
            self.assertTrue(rt.ws_alive())
            # Second call must not spawn a duplicate.
            self.assertTrue(rt.start_ws())
            self.assertEqual(popen.call_count, 1)
        rt.stop_ws()
        fake_proc.terminate.assert_called_once()

    def test_bot_masking(self):
        bot = self.db.upsert_bot({"name": "x", "app_id": "cli_1", "app_secret": "supersecret99",
                                  "allowed_users": ["ou_user"], "admin_users": []})
        self.assertTrue(bot["has_secret"])
        self.assertNotIn("supersecret99", json.dumps(bot))
        self.assertTrue(bot["app_secret_masked"].endswith("et99"))

    def test_history_trim_and_clear(self):
        self.db.ensure_session("s", "b", "c", "p2p", "u")
        for i in range(5):
            self.db.add_turn("s", "u", "user", f"q{i}")
            self.db.add_turn("s", "u", "assistant", f"a{i}")
        hist = self.db.history("s", max_turns=2)
        self.assertEqual([h["content"] for h in hist], ["q3", "a3", "q4", "a4"])
        self.db.clear_session("s")
        self.assertEqual(self.db.history("s"), [])


class TestCommands(unittest.TestCase):
    def test_parse(self):
        c = parse_command("/img --ar 9:16 一只猫")
        self.assertEqual((c.mode, c.aspect_ratio, c.text), ("image", "9:16", "一只猫"))
        c = parse_command("/vid --dur 8 海边")
        self.assertEqual((c.mode, c.duration), ("video", 8))
        self.assertEqual(parse_command("普通消息").name, "")

    def test_fail_closed_admin(self):
        bot = dict(BOT, admin_users=[])
        ok, _ = authorize(parse_command("/quota"), bot, "ou_user")
        self.assertFalse(ok)
        ok, _ = authorize(parse_command("/quota"), BOT, "ou_user")
        self.assertFalse(ok)  # user is allowed but not admin
        ok, _ = authorize(parse_command("/quota"), BOT, "ou_admin")
        self.assertTrue(ok)

    def test_owner_only_default(self):
        ok, _ = authorize(parse_command("hi"), BOT, "ou_stranger")
        self.assertFalse(ok)
        ok, _ = authorize(parse_command("hi"), BOT, "ou_user")
        self.assertTrue(ok)


class TestParser(unittest.TestCase):
    def _event(self, **kw):
        msg = {"message_id": "om1", "chat_id": "oc1", "chat_type": "group",
               "message_type": "text", "content": json.dumps({"text": "@_user_1 你好"}),
               "mentions": [{"key": "@_user_1", "id": {"open_id": "ou_bot"}}]}
        msg.update(kw)
        return {"message": msg, "sender": {"sender_type": "user",
                                           "sender_id": {"open_id": "ou_user"}}}

    def test_at_bot_vs_all(self):
        p = parse_event(self._event(), "bot1", "ou_bot")
        self.assertTrue(p.mentions_bot)
        self.assertEqual(p.text, "你好")
        self.assertTrue(should_trigger(p))
        ev = self._event(mentions=[{"key": "@_all", "id": {"open_id": "all"}}])
        p2 = parse_event(ev, "bot1", "ou_bot")
        self.assertTrue(p2.mentions_all)
        self.assertFalse(should_trigger(p2))

    def test_post_and_unsupported(self):
        content = {"title": "标题", "content": [[{"tag": "text", "text": "正文"},
                                                 {"tag": "img", "image_key": "img1"}]]}
        ev = self._event(message_type="post", content=json.dumps(content))
        p = parse_event(ev, "bot1", "ou_bot")
        self.assertIn("正文", p.text)
        self.assertEqual(p.attachments[0]["file_key"], "img1")
        p3 = parse_event(self._event(message_type="sticker", content="{}"), "bot1", "ou_bot")
        self.assertFalse(p3.supported)


class TestCards(unittest.TestCase):
    def test_budget(self):
        card, spilled = build_card(title="t", body_md="x" * 100000)
        self.assertTrue(spilled)
        self.assertLessEqual(len(json.dumps(card, ensure_ascii=False).encode()), CARD_BUDGET)

    def test_format_duration(self):
        self.assertEqual(format_duration(812.34), "812.3ms")
        self.assertEqual(format_duration(999.96), "1000.0ms")
        self.assertEqual(format_duration(12_340), "12.3s")
        self.assertEqual(format_duration(59_940), "59.9s")
        self.assertEqual(format_duration(72_000), "1.2min")
        self.assertEqual(format_duration(-5), "0.0ms")

    def test_timings_footer_and_subtitle(self):
        card, _ = status_card("completed", "答案", session_key="s", turn_id="t",
                              question="帮我看看今天有什么待办事项需要处理一下",
                              timings={"transit_ms": 812.3, "answer_ms": 12_340,
                                       "deliver_ms": 456.7})
        self.assertIn("subtitle", card["header"])
        footer = card["body"]["elements"][-1]
        self.assertEqual(footer["tag"], "div")
        text = footer["text"]["content"]
        self.assertIn("提问传输 812.3ms", text)
        self.assertIn("回答生成 12.3s", text)
        self.assertIn("回复送达 456.7ms", text)
        self.assertIn("总耗时 13.6s", text)

    def test_steps_usage_suggestions_ask(self):
        steps = [{"label": "查资料", "status": "done"},
                 {"label": "写稿", "status": "doing"},
                 {"label": "发送", "status": "todo"}]
        smd = steps_md(steps)
        self.assertIn("✅ 查资料", smd)
        self.assertIn("⏳ 写稿", smd)
        self.assertIn("⬜ 发送", smd)
        self.assertIn("会话上下文 85% ⚠️建议开新话题",
                      usage_footer({"engine": "mail_bridge", "context_pct": 85}))
        card, _ = status_card("completed", "答案", session_key="s", turn_id="t",
                              steps=steps,
                              usage={"engine": "mail_bridge", "context_pct": 35},
                              suggestions=["再详细展开第二点", "换个角度讲"])
        body = card["body"]["elements"][0]["content"]
        self.assertTrue(body.startswith("**进度**"))
        footer = card["body"]["elements"][-1]["text"]["content"]
        self.assertIn("引擎 muse2lark", footer)
        self.assertIn("会话上下文 35%", footer)
        values = []
        for el in card["body"]["elements"]:
            if el["tag"] == "column_set":
                self.assertLessEqual(len(el["columns"]), 2)
                for col in el["columns"]:
                    values.append(col["elements"][0]["behaviors"][0]["value"])
        suggests = [v for v in values if v["action"] == "suggest"]
        self.assertEqual(len(suggests), 2)
        self.assertEqual(suggests[0]["text"], "再详细展开第二点")
        acard, _ = ask_card("选哪个？", ["方案A", "方案B"], session_key="s",
                            task_id="task_x")
        avals = [c["elements"][0]["behaviors"][0]["value"]
                 for el in acard["body"]["elements"] if el["tag"] == "column_set"
                 for c in el["columns"]]
        self.assertEqual([v["choice"] for v in avals], ["方案A", "方案B"])
        self.assertTrue(all(v["task_id"] == "task_x" for v in avals))

    def test_elapsed_footer_and_feedback_buttons(self):
        card, _ = status_card("streaming", "…", session_key="s", turn_id="t",
                              timings={"elapsed_ms": 12_300, "transit_ms": 120.0})
        footer = card["body"]["elements"][-1]["text"]["content"]
        self.assertIn("已用时 12.3s", footer)
        self.assertIn("提问传输 120.0ms", footer)
        card, _ = status_card("completed", "ok", session_key="s", turn_id="t")
        actions = []
        rows = []
        for el in card["body"]["elements"]:
            if el.get("tag") == "column_set":
                rows.append(len(el["columns"]))
                for col in el["columns"]:
                    for sub in col["elements"]:
                        actions.append(sub["behaviors"][0]["value"]["action"])
        self.assertEqual(actions, ["retry", "new_session", "feedback_good", "feedback_bad"])
        self.assertEqual(rows, [2, 2])  # mobile: max 2 buttons per row
        card, _ = status_card("completed", "ok", session_key="s", turn_id="t",
                              timings={"transit_ms": 0.0, "answer_ms": 1000,
                                       "deliver_ms": 100})
        footer = card["body"]["elements"][-1]["text"]["content"]
        self.assertNotIn("提问传输", footer)  # unmeasurable transit omitted
        # Long answers fold behind a collapsible panel; images embed in-card.
        long_body = "段落内容。" * 400
        card, _ = status_card("completed", long_body, session_key="s", turn_id="t")
        tags = [e.get("tag") for e in card["body"]["elements"]]
        self.assertIn("collapsible_panel", tags)
        card, _ = status_card("completed", "看图", session_key="s", turn_id="t",
                              image_key="img_v2_test")
        self.assertEqual(card["body"]["elements"][0]["tag"], "img")
        self.assertEqual(card["body"]["elements"][0]["img_key"], "img_v2_test")
        # Short answers stay unfolded.
        card, _ = status_card("completed", "短答", session_key="s", turn_id="t")
        self.assertNotIn("collapsible_panel",
                         [e.get("tag") for e in card["body"]["elements"]])

    def test_card_persistence_and_sweep(self):
        import tempfile, time as _t
        from muse2lark.session.db import DB
        db = DB(Path(tempfile.mkdtemp()) / "t.sqlite3")
        db.upsert_card("turn_1", bot_id="b", session_key="s", chat_id="c",
                       question="q", message_id="om_1", mode="patch",
                       state="streaming")
        rec = db.card_by_turn("turn_1")
        self.assertEqual(rec["question"], "q")
        self.assertEqual(db.stale_cards(_t.time() + 10)[0]["turn_id"], "turn_1")
        db.upsert_card("turn_1", state="completed")
        self.assertEqual(db.stale_cards(_t.time() + 10), [])
        db.add_feedback("s", "turn_1", "ou_x", "good")

    def test_status_buttons(self):
        card, _ = status_card("completed", "done", session_key="s", turn_id="t1")
        col_set = card["body"]["elements"][1]
        self.assertEqual(col_set["tag"], "column_set")  # Schema 2.0: no V1 action tag
        actions = {c["elements"][0]["behaviors"][0]["value"]["action"]
                   for el in card["body"]["elements"] if el.get("tag") == "column_set"
                   for c in el["columns"]}
        self.assertEqual(actions, {"retry", "new_session", "feedback_good", "feedback_bad"})


class FakeTransport:
    def __init__(self, cardkit_fails=False, patch_codes=None):
        self.calls = []
        self.cardkit_fails = cardkit_fails
        self.patch_codes = list(patch_codes or [])

    async def cardkit_create(self, card):
        self.calls.append("cardkit_create")
        if self.cardkit_fails == "schema":
            raise FeishuAPIError(99991672, "unsupported tag action")
        if self.cardkit_fails:
            raise CardKitPermissionError("no cardkit:card:write")
        return "card_1"

    async def send_text(self, chat_id, text, reply_to="", **kw):
        self.calls.append(("send_text", text)); return "om_3"

    async def send_card_id(self, chat_id, card_id, reply_to="", **kw):
        self.calls.append("send_card_id"); return "om_1"

    async def cardkit_update_content(self, card_id, text, sequence):
        self.calls.append(("ck_update", sequence))

    async def cardkit_finalize(self, card_id, card, sequence):
        self.calls.append(("ck_final", sequence))

    async def send_card(self, chat_id, card, reply_to="", **kw):
        self.calls.append("send_card"); return "om_2"

    async def patch_message(self, message_id, card):
        self.calls.append("patch")
        if self.patch_codes:
            raise FeishuAPIError(self.patch_codes.pop(0))


class TestStreaming(unittest.TestCase):
    def test_cardkit_sequence_monotonic(self):
        async def go():
            t = FakeTransport()
            card = StreamingCard(t, bot=dict(BOT), chat_id="oc1")
            await card.start()
            await card.update("a", force=True)
            await card.update("ab", force=True)
            await card.finalize("completed", "ab")
            seqs = [c[1] for c in t.calls if isinstance(c, tuple)]
            self.assertEqual(seqs, sorted(seqs))
            self.assertEqual(len(seqs), len(set(seqs)))
        run(go())

    def test_cardkit_permission_fallback(self):
        async def go():
            t = FakeTransport(cardkit_fails=True)
            disabled = []
            card = StreamingCard(t, bot=dict(BOT), chat_id="oc1",
                                 on_cardkit_disabled=disabled.append)
            await card.start()
            self.assertEqual(disabled, ["bot1"])
            self.assertIn("send_card", t.calls)
            await card.finalize("completed", "ok")
            self.assertIn("patch", t.calls)
            self.assertNotIn("send_card_id", t.calls)
        run(go())

    def test_cardkit_schema_reject_falls_back(self):
        async def go():
            t = FakeTransport(cardkit_fails="schema")
            card = StreamingCard(t, bot=dict(BOT), chat_id="oc1")
            await card.start()  # must not raise
            self.assertIn("send_card", t.calls)
            await card.finalize("completed", "ok")
            self.assertIn("patch", t.calls)
        run(go())

    def test_recalled_stops_refresh(self):
        async def go():
            t = FakeTransport(cardkit_fails=True, patch_codes=[230011])
            card = StreamingCard(t, bot=dict(BOT), chat_id="oc1")
            await card.start()
            await card.update("x", force=True)
            n = len(t.calls)
            await card.update("y", force=True)
            self.assertEqual(len(t.calls), n)  # dead: no further writes
        run(go())


class SlowEngine(Engine):
    engine_id = "slow"

    def __init__(self):
        self.started = 0

    async def run(self, *, prompt, mode, attachments, stop_event, emit, aspect_ratio="", duration=0):
        self.started += 1
        for i in range(50):
            if stop_event.is_set():
                return EngineResult(text=f"stopped@{i}", engine_id=self.engine_id)
            await emit(f"chunk{i}")
            await asyncio.sleep(0.02)
        return EngineResult(text="done", engine_id=self.engine_id)


class TestOrchestrator(TmpMixin, unittest.TestCase):
    def _orch(self, engine, queue_limit=3):
        return Orchestrator(self.db, engine, queue_limit=queue_limit)

    def test_fifo_and_stop_queued(self):
        async def go():
            engine = SlowEngine()
            orch = self._orch(engine)
            kw = dict(bot=BOT, session_key="s1", chat_id="c", chat_type="p2p",
                      anchor_id="ou_user", user_open_id="ou_user")
            t1 = asyncio.create_task(orch.handle_message(text="first", **kw))
            await asyncio.sleep(0.05)
            t2 = asyncio.create_task(orch.handle_message(text="second", **kw))
            await asyncio.sleep(0.05)
            msg = await orch.request_stop("s1", "ou_user")
            # active turn is t1 (running); stop it, then t2 should run
            out1 = await t1
            self.assertEqual(out1["status"], "stopped")
            out2 = await t2
            self.assertEqual(out2["status"], "completed")
            self.assertEqual(engine.started, 2)
        run(go())

    def test_queue_full(self):
        async def go():
            engine = SlowEngine()
            orch = self._orch(engine, queue_limit=1)
            kw = dict(bot=BOT, session_key="s1", chat_id="c", chat_type="p2p",
                      anchor_id="ou_user", user_open_id="ou_user")
            tasks = [asyncio.create_task(orch.handle_message(text=f"m{i}", **kw)) for i in range(3)]
            await asyncio.sleep(0.05)
            out = await orch.handle_message(text="overflow", **kw)
            self.assertEqual(out["status"], "rejected")
            await orch.request_stop("s1", "ou_user")
            for t in tasks:
                await t
        run(go())

    def test_new_drains_then_clears(self):
        async def go():
            engine = MockEngine(self.dir)
            orch = self._orch(engine)
            kw = dict(bot=BOT, session_key="s1", chat_id="c", chat_type="p2p",
                      anchor_id="ou_user", user_open_id="ou_user")
            await orch.handle_message(text="hello", **kw)
            self.assertTrue(self.db.history("s1"))
            await orch.handle_message(text="/new", **kw)
            self.assertEqual(self.db.history("s1"), [])
        run(go())

    def test_stranger_rejected(self):
        async def go():
            orch = self._orch(MockEngine(self.dir))
            out = await orch.handle_message(bot=BOT, session_key="s1", chat_id="c",
                                            chat_type="p2p", anchor_id="x",
                                            user_open_id="ou_stranger", text="hi")
            self.assertEqual(out["status"], "rejected")
        run(go())

    def test_no_progress_notice_fires(self):
        from muse2lark.engine.base import EngineResult

        class SilentEngine:
            engine_id = "silent"

            async def run(self, *, emit, stop_event, **kw):
                await emit("开始处理")
                await asyncio.sleep(1.2)
                return EngineResult(text="done", engine_id="silent")

        class FakeCard:
            def __init__(self):
                self.updates = []
                self.notices = []
                self.usage = None
                self.turn_id = ""
                self.delivered_via = "card"

                async def cb(msg):
                    self.notices.append(msg)

                self.notice_cb = cb

            async def start(self):
                pass

            async def update(self, text, state="streaming", **kw):
                self.updates.append(text)

            async def finalize(self, state, text, **kw):
                return False

        async def go():
            orch = Orchestrator(self.db, SilentEngine(),
                                no_progress_thresholds=(0.3, 0.7))
            card = FakeCard()
            out = await orch.handle_message(
                bot=BOT, session_key="s1", chat_id="c", chat_type="p2p",
                anchor_id="ou_user", user_open_id="ou_user", text="慢任务", card=card)
            self.assertEqual(out["status"], "completed")
            self.assertEqual(len(card.notices), 2)
            self.assertIn("没有新进展", card.notices[0])
            self.assertIn("可能卡住了", card.notices[1])

        run(go())


class TestMediaSafety(unittest.TestCase):
    def _mp4(self, timescale=1000, duration=5000):
        mvhd = b"mvhd" + bytes([0, 0, 0, 0]) + struct.pack(">II", 0, 0) \
            + struct.pack(">I", timescale) + struct.pack(">I", duration) + b"\x00" * 80
        return b"\x00\x00\x00\x18ftypmp42" + mvhd

    def test_mp4_duration(self):
        self.assertAlmostEqual(video_duration_seconds(self._mp4(), "video/mp4"), 5.0)

    def test_validate(self):
        ok, _ = validate_attachments([{"name": "a.mp4", "data": self._mp4()}])
        self.assertTrue(ok)
        ok, _ = validate_attachments([{"name": "a.mp4", "data": self._mp4(duration=999000)}])
        self.assertFalse(ok)
        ok, _ = validate_attachments([{"name": "x", "data": b"123"}] * 11)
        self.assertFalse(ok)


class TestMailBridge(TmpMixin, unittest.TestCase):
    def test_reply_roundtrip(self):
        async def go():
            engine = MailBridgeEngine(self.db, self.dir / "outbox", timeout=10, poll_interval=0.05)

            async def replier():
                for _ in range(100):
                    pending = self.db.pending_mail_tasks()
                    if pending:
                        tid = pending[0]["id"]
                        out_path = self.dir / "outbox" / f"{tid}.json"
                        if not out_path.is_file():
                            await asyncio.sleep(0.05)
                            continue
                        out = json.loads(out_path.read_text())
                        self.assertEqual(out["to"], "your-muse@example.com")
                        self.db.update_task(tid, status="completed",
                                            result_json=json.dumps({"text": "Muse 回复"}))
                        return
                    await asyncio.sleep(0.05)
            task = asyncio.create_task(replier())
            chunks = []

            async def emit(c):
                chunks.append(c)
            result = await engine.run(prompt="帮我写周报", mode="chat", attachments=[],
                                      stop_event=asyncio.Event(), emit=emit,
                                      session_key="s1", user_open_id="ou_user")
            await task
            self.assertEqual(result.text, "Muse 回复")
        run(go())


class TestClaimProgress(TmpMixin, unittest.TestCase):
    def test_claim_exactly_once(self):
        tid = self.db.create_task("feishu", "mail_bridge", "x")
        self.db.update_task(tid, status="running")
        self.assertTrue(self.db.claim_task(tid))
        self.assertFalse(self.db.claim_task(tid))  # second worker loses
        self.assertEqual(self.db.get_task(tid)["status"], "processing")
        self.assertEqual(self.db.pending_mail_tasks(), [])  # claimed tasks don't re-wake

    def test_sse_parser(self):
        from muse2lark.engine.official_api import OfficialAPIEngine
        line = 'data: {"choices":[{"delta":{"content":"你好"}}]}'
        self.assertEqual(OfficialAPIEngine.parse_sse_line(line), "你好")
        self.assertIsNone(OfficialAPIEngine.parse_sse_line("data: [DONE]"))
        self.assertEqual(OfficialAPIEngine.parse_sse_line(": keepalive"), "")


class TestServer(TmpMixin, unittest.TestCase):
    def test_http_e2e(self):
        import http.client
        import threading
        from muse2lark.server.app import AppState, serve

        cfg = Config(data_dir=self.dir, api_key="m2l_testkey123", port=0)
        cfg.ensure_dirs()
        orch = Orchestrator(self.db, MockEngine(self.dir))
        state = AppState(cfg, self.db, orch)
        loop = asyncio.new_event_loop()
        state.loop = loop
        t = threading.Thread(target=loop.run_forever, daemon=True)
        t.start()
        server = serve(state)
        port = server.server_address[1]
        st = threading.Thread(target=server.serve_forever, daemon=True)
        st.start()
        try:
            def call(method, path, body=None, headers=None):
                conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
                conn.request(method, path, body=json.dumps(body) if body is not None else None,
                             headers={"Content-Type": "application/json", **(headers or {})})
                resp = conn.getresponse()
                data = resp.read().decode()
                conn.close()
                return resp.status, json.loads(data) if data else {}
            auth = {"Authorization": "Bearer m2l_testkey123"}
            self.assertEqual(call("GET", "/healthz")[0], 200)
            self.assertEqual(call("GET", "/admin/bots")[0], 401)
            self.assertEqual(call("GET", "/admin/bots", headers=auth)[0], 200)
            # simulated Feishu group event @Bot
            event = {"message": {"message_id": "om_e2e", "chat_id": "oc1", "chat_type": "group",
                                 "message_type": "text",
                                 "content": json.dumps({"text": "@_user_1 你好"}),
                                 "mentions": [{"key": "@_user_1", "id": {"open_id": "ou_bot"}}]},
                     "sender": {"sender_type": "user", "sender_id": {"open_id": "ou_user"}}}
            status, out = call("POST", "/feishu/event", {"bot_id": "sim", "event": event}, auth)
            self.assertEqual(status, 200)
            self.assertEqual(out["status"], "completed")
            self.assertIn("[mock]", out["text"])
            self.assertIn("send_card", out["card_calls"])
            # duplicate event is deduped
            status, out = call("POST", "/feishu/event", {"bot_id": "sim", "event": event}, auth)
            self.assertEqual(out["status"], "ignored")
            # playground
            status, out = call("POST", "/api/chat", {"text": "/img 一只猫"}, auth)
            self.assertEqual(out["status"], "completed")
            self.assertEqual(out["media"][0]["kind"], "image")
            # mail reply injection 404 for unknown task
            self.assertEqual(call("POST", "/admin/tasks/nope/reply", {"text": "x"}, auth)[0], 404)
        finally:
            server.shutdown()
            loop.call_soon_threadsafe(loop.stop)


if __name__ == "__main__":
    unittest.main()


class MediaPathResolutionTests(unittest.TestCase):
    def setUp(self):
        import tempfile
        self._tmp = tempfile.TemporaryDirectory()
        self.media_dir = Path(self._tmp.name) / "media"
        self.media_dir.mkdir()
        (self.media_dir / "snake-game.html").write_text("<html/>")

    def tearDown(self):
        self._tmp.cleanup()

    def test_bare_filename_resolves(self):
        from muse2lark.engine.media_safety import resolve_media_entry
        out = resolve_media_entry({"kind": "file", "path": "snake-game.html"}, self.media_dir)
        self.assertEqual(out["path"], str((self.media_dir / "snake-game.html").resolve()))

    def test_relative_and_name_fallback(self):
        from muse2lark.engine.media_safety import resolve_media_entry
        out = resolve_media_entry({"path": "media/snake-game.html"}, self.media_dir)
        self.assertTrue(out["path"].endswith("snake-game.html"))
        out = resolve_media_entry({"path": "", "name": "snake-game.html"}, self.media_dir)
        self.assertTrue(out["path"].endswith("snake-game.html"))

    def test_missing_and_traversal_rejected(self):
        from muse2lark.engine.media_safety import MediaPathError, resolve_media_entry
        with self.assertRaises(MediaPathError):
            resolve_media_entry({"path": "nope.html"}, self.media_dir)
        with self.assertRaises(MediaPathError):
            resolve_media_entry({"path": "../secret.txt"}, self.media_dir)
        with self.assertRaises(MediaPathError):
            resolve_media_entry({"path": "/etc/passwd"}, self.media_dir)

    def test_entries_report_index(self):
        from muse2lark.engine.media_safety import MediaPathError, resolve_media_entries
        with self.assertRaises(MediaPathError) as ctx:
            resolve_media_entries([{"path": "snake-game.html"}, {"path": "gone.png"}], self.media_dir)
        self.assertEqual(ctx.exception.index, 1)


class ReplyInThreadTests(unittest.TestCase):
    def test_reply_payload_carries_thread_flag(self):
        from muse2lark.feishu.client import FeishuClient
        client = FeishuClient("cli_test", "secret")
        captured = {}

        async def fake_call(method, path, payload=None, **kw):
            captured["path"] = path
            captured["payload"] = payload
            return {"data": {"message_id": "om_1"}}

        client._call = fake_call
        asyncio.run(client.send_text("oc_1", "hi", reply_to="om_root", reply_in_thread=True))
        self.assertTrue(captured["payload"].get("reply_in_thread"))
        asyncio.run(client.send_text("oc_1", "hi", reply_to="om_root"))
        self.assertNotIn("reply_in_thread", captured["payload"])


class MenuAndCardTests(unittest.TestCase):
    def test_menu_card_buttons(self):
        from muse2lark.feishu.card_builder import menu_card
        card, _ = menu_card("s1")
        actions = []
        for el in card["body"]["elements"]:
            if el.get("tag") == "column_set":
                self.assertLessEqual(len(el["columns"]), 2)
                for col in el["columns"]:
                    actions.append(col["elements"][0]["behaviors"][0]["value"]["action"])
        self.assertEqual(actions, ["new_session", "menu_status", "menu_schedule",
                                   "menu_mode", "menu_mode", "menu_mode",
                                   "menu_voice", "menu_summary",
                                   "dashboard_module", "dashboard_module",
                                   "menu_board", "menu_card_resend"])

    def test_multi_image_card(self):
        card, _ = status_card("completed", "两张图", session_key="s", turn_id="t",
                              image_keys=["img_a", "img_b"])
        imgs = [e for e in card["body"]["elements"] if e.get("tag") == "img"]
        self.assertEqual([e["img_key"] for e in imgs], ["img_a", "img_b"])

    def test_humanize_error(self):
        from muse2lark.session.orchestrator import _humanize_error
        self.assertIn("超时", _humanize_error(Exception("mail bridge timeout")))
        self.assertIn("网络出口", _humanize_error(Exception("HTTP 407 proxy")))
        self.assertIn("重试", _humanize_error(Exception("boom")))


class QueuePositionTests(TmpMixin, unittest.TestCase):
    def test_queued_card_shows_position(self):
        class FakeCard:
            def __init__(self):
                self.updates = []
                self.usage = None
                self.turn_id = ""
                self.delivered_via = "card"
                self.notice_cb = None

            async def start(self):
                pass

            async def update(self, text, state="streaming", **kw):
                self.updates.append((text, state))

            async def finalize(self, state, text, **kw):
                return False

        async def go():
            orch = Orchestrator(self.db, SlowEngine())
            kw = dict(bot=BOT, session_key="s1", chat_id="c", chat_type="p2p",
                      anchor_id="ou_user", user_open_id="ou_user")
            c1, c2 = FakeCard(), FakeCard()
            t1 = asyncio.create_task(orch.handle_message(text="first", card=c1, **kw))
            await asyncio.sleep(0.05)
            t2 = asyncio.create_task(orch.handle_message(text="second", card=c2, **kw))
            await asyncio.sleep(0.05)
            queued = [u for u in c2.updates if u[1] == "queued"]
            self.assertTrue(queued and "前面还有 1 个" in queued[0][0])
            await orch.request_stop("s1", "ou_user")
            await t1
            await t2

        run(go())


class Regression20261207Tests(TmpMixin, unittest.TestCase):
    """Card reply failure + retry escaping the topic (field report)."""

    def test_add_turn_with_bytes_attachment(self):
        self.db.add_turn("s1", "ou_user", "user", "这个单词啥意思",
                         attachments=[{"kind": "image", "name": "x.png",
                                       "data": b"\x89PNGraw", "size": 7}])
        hist = self.db.history("s1")
        self.assertTrue(hist)

    def test_card_markdown_has_element_id(self):
        card, _ = status_card("streaming", "处理中", session_key="s", turn_id="t")
        mds = [e for e in card["body"]["elements"] if e.get("tag") == "markdown"]
        self.assertTrue(any(e.get("element_id") == "md" for e in mds))

    def _runtime(self, transport):
        orch = Orchestrator(self.db, MockEngine(self.dir))
        rt = BotRuntime(dict(BOT), orch, self.db, asyncio.new_event_loop(),
                        media_dir=self.dir)
        rt.client = transport
        return rt

    def test_rerun_stays_in_thread(self):
        sent = {}

        class FakeTransport:
            async def cardkit_create(self, card):
                return "card_x"

            async def send_card_id(self, chat_id, card_id, reply_to="",
                                   reply_in_thread=False):
                sent["send_card_id"] = (chat_id, reply_to, reply_in_thread)
                return "om_new"

            async def cardkit_update_content(self, *a):
                pass

            async def cardkit_finalize(self, *a):
                pass

            async def send_card(self, chat_id, card, reply_to="",
                                reply_in_thread=False):
                sent["send_card"] = (chat_id, reply_to, reply_in_thread)
                return "om_new"

            async def send_text(self, *a, **kw):
                pass

            async def patch_message(self, *a):
                pass

        record = {"chat_id": "oc_g", "chat_type": "group",
                  "anchor_id": "om_root", "message_id": "om_card",
                  "session_key": "bot1:oc_g:om_root", "question": "这个单词啥意思",
                  "turn_id": "turn_old"}
        run(self._runtime(FakeTransport())._rerun(record, "ou_user"))
        self.assertEqual(sent["send_card_id"], ("oc_g", "om_card", True))

    def test_retry_guard_while_streaming(self):
        import time as _time
        self.db.upsert_card("turn_live", bot_id="bot1", session_key="s1",
                            chat_id="c1", state="streaming",
                            question="问题", updated_at=_time.time())
        rt = self._runtime(object())
        payload = {"action": {"value": {"action": "retry", "turn_id": "turn_live",
                                        "session_key": "s1"}}}
        out = run(rt.handle_card_action(payload, "ou_user"))
        self.assertIn("还在处理中", out["toast"]["content"])


class FourFeaturesTests(TmpMixin, unittest.TestCase):
    def test_merge_forward_parse_and_render(self):
        from muse2lark.feishu.message_parser import render_merge_forward
        ev = {"sender": {"sender_id": {"open_id": "ou_user"}, "sender_type": "user"},
              "message": {"message_id": "om_mf", "chat_id": "oc1", "chat_type": "p2p",
                          "message_type": "merge_forward",
                          "content": json.dumps({"text": "Merged and Forwarded Message"})}}
        p = parse_event(ev, "bot1", "ou_bot")
        self.assertTrue(p.supported and p.needs_fetch)
        items = [
            {"message_id": "om_mf", "msg_type": "merge_forward"},
            {"message_id": "om1", "upper_message_id": "om_mf", "msg_type": "text",
             "sender": {"id": "ou_a", "sender_type": "user"},
             "body": {"content": json.dumps({"text": "@_user_1 你好"})},
             "mentions": [{"key": "@_user_1", "name": "小明"}]},
            {"message_id": "om2", "upper_message_id": "om_mf", "msg_type": "image",
             "sender": {"id": "ou_b", "sender_type": "user"},
             "body": {"content": json.dumps({"image_key": "img_x"})}},
            {"message_id": "om3", "upper_message_id": "om_mf", "msg_type": "text",
             "sender": {"id": "ou_bot", "sender_type": "app"},
             "body": {"content": json.dumps({"text": "好的"})}},
        ]
        out = render_merge_forward(items, "ou_bot")
        self.assertIn("[合并转发，共 3 条消息]", out)
        self.assertIn("参与者1：@小明 你好", out)
        self.assertIn("参与者2：[图片]", out)
        self.assertIn("Muse：好的", out)

    def test_summary_digest_in_prompt(self):
        captured = {}

        class CapEngine(Engine):
            engine_id = "cap"

            async def run(self, *, prompt, mode, attachments, stop_event, emit,
                          aspect_ratio="", duration=0):
                captured["prompt"] = prompt
                return EngineResult(text="ok", engine_id="cap")

        async def go():
            orch = Orchestrator(self.db, CapEngine())
            for i in range(30):
                self.db.add_turn("s1", "ou_user", "user", f"问题{i}")
                self.db.add_turn("s1", "ou_user", "assistant", f"回答{i}",
                                 status="completed")
            await orch.handle_message(
                bot=BOT, session_key="s1", chat_id="c", chat_type="p2p",
                anchor_id="ou_user", user_open_id="ou_user", text="新问题")
            self.assertIn("[会话摘要]", captured["prompt"])
            self.assertIn("问题0", captured["prompt"])  # digest keeps oldest
            self.assertIn("回答29", captured["prompt"])  # recent verbatim

        run(go())

    def test_session_summary_overrides_digest(self):
        self.db.ensure_session("s1", "bot1", "c", "p2p", "ou_user")
        self.db.set_session_summary("s1", "用户在做小程序，已定 v9 风格。")
        self.assertEqual(self.db.get_session("s1")["summary"],
                         "用户在做小程序，已定 v9 风格。")

    def test_voice_button_on_long_completed(self):
        long_card, _ = status_card("completed", "x" * 100, session_key="s",
                                   turn_id="t")
        short_card, _ = status_card("completed", "短", session_key="s",
                                    turn_id="t")
        def actions(card):
            out = []
            for el in card["body"]["elements"]:
                if el.get("tag") == "column_set":
                    for col in el["columns"]:
                        out.append(col["elements"][0]["behaviors"][0]["value"]["action"])
            return out
        self.assertIn("voice", actions(long_card))
        self.assertNotIn("voice", actions(short_card))

    def test_topic_summary_eligibility(self):
        import time as _time
        self.db.ensure_session("bot1:oc_g:om_root", "bot1", "oc_g", "group",
                               "om_root")
        for i in range(3):
            self.db.add_turn("bot1:oc_g:om_root", "ou_user", "user", f"q{i}")
            self.db.add_turn("bot1:oc_g:om_root", "ou_user", "assistant", f"a{i}",
                             status="completed")
        now = _time.time()
        self.assertEqual(self.db.topic_sessions_needing_summary(now), [])
        due = self.db.topic_sessions_needing_summary(now + 7201)
        self.assertEqual(len(due), 1)
        self.db.mark_topic_summary("bot1:oc_g:om_root", now + 7201)
        self.assertEqual(
            self.db.topic_sessions_needing_summary(now + 7202), [])

    def test_summary_command(self):
        self.assertEqual(parse_command("/summary").name, "summary")

    def test_retry_reattaches_original_image(self):
        import time as _time
        captured = {}

        class CapEngine(Engine):
            engine_id = "cap"

            async def run(self, *, prompt, mode, attachments, stop_event, emit,
                          aspect_ratio="", duration=0):
                captured["attachments"] = attachments
                return EngineResult(text="ok", engine_id="cap")

        class FakeTransport:
            async def cardkit_create(self, card):
                return "card_x"

            async def send_card_id(self, *a, **kw):
                return "om_new"

            async def cardkit_update_content(self, *a):
                pass

            async def cardkit_finalize(self, *a):
                pass

            async def send_card(self, *a, **kw):
                return "om_new"

            async def send_text(self, *a, **kw):
                pass

            async def patch_message(self, *a):
                pass

            async def download_resource(self, message_id, file_key, kind="file"):
                assert message_id == "om_orig" and file_key == "img_k"
                return b"\x89PNG"

        self.db.add_turn("s1", "ou_user", "user", "这个单词啥意思",
                         attachments=[{"kind": "image", "name": "image",
                                       "file_key": "img_k",
                                       "message_id": "om_orig", "size": 4}])
        orch = Orchestrator(self.db, CapEngine())
        rt = BotRuntime(dict(BOT), orch, self.db, asyncio.new_event_loop(),
                        media_dir=self.dir)
        rt.client = FakeTransport()
        record = {"chat_id": "c1", "chat_type": "p2p", "anchor_id": "ou_user",
                  "message_id": "om_card", "session_key": "s1",
                  "question": "这个单词啥意思", "turn_id": "turn_old",
                  "created_at": _time.time()}
        run(rt._rerun(record, "ou_user"))
        self.assertEqual(len(captured["attachments"]), 1)
        self.assertEqual(captured["attachments"][0]["data"], b"\x89PNG")

    def test_retry_reattaches_voice_despite_placeholder_question(self):
        # 2026-12-08: voice turns store content='' while the card
        # question is '🎤 语音消息'; the content match missed and the
        # retry ran without the audio. The time-window fallback must
        # find the originating audio turn.
        import time as _time
        captured = {}

        class CapEngine(Engine):
            engine_id = "cap"

            async def run(self, *, prompt, mode, attachments, stop_event, emit,
                          aspect_ratio="", duration=0):
                captured["attachments"] = attachments
                return EngineResult(text="ok", engine_id="cap")

        class FakeTransport:
            async def cardkit_create(self, card):
                return "card_x"

            async def send_card_id(self, *a, **kw):
                return "om_new"

            async def cardkit_update_content(self, *a):
                pass

            async def cardkit_finalize(self, *a):
                pass

            async def send_card(self, *a, **kw):
                return "om_new"

            async def send_text(self, *a, **kw):
                pass

            async def patch_message(self, *a):
                pass

            async def download_resource(self, message_id, file_key, kind="file"):
                assert message_id == "om_voice" and file_key == "aud_k"
                return b"OggS"

        self.db.add_turn("s1", "ou_user", "user", "",
                         attachments=[{"kind": "audio", "name": "audio.opus",
                                       "file_key": "aud_k",
                                       "message_id": "om_voice", "size": 4}])
        orch = Orchestrator(self.db, CapEngine())
        rt = BotRuntime(dict(BOT), orch, self.db, asyncio.new_event_loop(),
                        media_dir=self.dir)
        rt.client = FakeTransport()
        record = {"chat_id": "c1", "chat_type": "p2p", "anchor_id": "ou_user",
                  "message_id": "om_card", "session_key": "s1",
                  "question": "🎤 语音消息", "turn_id": "turn_old",
                  "created_at": _time.time()}
        run(rt._rerun(record, "ou_user"))
        self.assertEqual(len(captured["attachments"]), 1)
        self.assertEqual(captured["attachments"][0]["data"], b"OggS")


class OpusTranscodeTests(TmpMixin, unittest.TestCase):
    def test_mp3_becomes_opus_with_duration(self):
        import shutil
        import subprocess
        if not shutil.which("ffmpeg"):
            self.skipTest("ffmpeg not available")
        from muse2lark.feishu.client import _ensure_opus, _looks_like_opus
        mp3 = self.dir / "tone.mp3"
        subprocess.run(["ffmpeg", "-y", "-v", "error", "-f", "lavfi",
                        "-i", "sine=frequency=440:duration=1",
                        "-codec:a", "libmp3lame", str(mp3)], check=True)
        self.assertFalse(_looks_like_opus(mp3))
        opus, dur = run(_ensure_opus(mp3))
        self.assertIsNotNone(opus)
        self.assertTrue(_looks_like_opus(opus))
        self.assertTrue(800 <= dur <= 1300)


class ScheduleTests(TmpMixin, unittest.TestCase):
    def test_parse_forms(self):
        from muse2lark.session.schedules import parse_schedule_args
        p = parse_schedule_args("daily 09:00 总结昨天进展")
        self.assertEqual((p["kind"], p["time_hhmm"], p["prompt"]),
                         ("daily", "09:00", "总结昨天进展"))
        p = parse_schedule_args("每天9点半 汇报")
        self.assertEqual((p["kind"], p["time_hhmm"]), ("daily", "09:30"))
        p = parse_schedule_args("每周一 9:00 周报")
        self.assertEqual((p["kind"], p["weekday"]), ("weekly", 0))
        p = parse_schedule_args("every 2h 检查状态")
        self.assertEqual((p["kind"], p["interval_sec"]), ("interval", 7200))
        p = parse_schedule_args("每30分钟 巡检")
        self.assertEqual(p["interval_sec"], 1800)
        p = parse_schedule_args("once 2027-01-01 08:00 新年任务")
        self.assertEqual(p["kind"], "once")
        self.assertEqual(parse_schedule_args("list")["action"], "list")
        self.assertEqual(parse_schedule_args("del sched_x")["id"], "sched_x")
        self.assertIn("error", parse_schedule_args("随便写点什么"))
        self.assertIn("error", parse_schedule_args("every 1m 太频繁"))

    def test_next_run(self):
        from datetime import datetime
        from muse2lark.session.schedules import TZ, compute_next_run
        now = datetime(2026, 12, 7, 20, 0, tzinfo=TZ).timestamp()  # Monday
        nxt = compute_next_run({"kind": "daily", "time_hhmm": "09:00"}, now)
        self.assertEqual(datetime.fromtimestamp(nxt, TZ).strftime("%d %H:%M"), "08 09:00")
        nxt = compute_next_run({"kind": "weekly", "weekday": 0, "time_hhmm": "09:00"}, now)
        self.assertEqual(datetime.fromtimestamp(nxt, TZ).strftime("%d %H:%M"), "14 09:00")
        nxt = compute_next_run({"kind": "once", "date": "2026-12-07",
                                "time_hhmm": "09:00"}, now)
        self.assertEqual(nxt, 0.0)  # already past
        nxt = compute_next_run({"kind": "interval", "interval_sec": 600}, now)
        self.assertEqual(nxt, now + 600)

    def test_schedule_command_crud(self):
        async def go():
            orch = Orchestrator(self.db, MockEngine(self.dir))
            bot = {**BOT, "admin_users": ["ou_user"]}
            kw = dict(bot=bot, session_key="s1", chat_id="c", chat_type="p2p",
                      anchor_id="ou_user", user_open_id="ou_user")
            out = await orch.handle_message(text="/schedule daily 09:00 总结进展", **kw)
            self.assertIn("已创建", out["text"])
            out = await orch.handle_message(text="/schedule list", **kw)
            self.assertIn("每天 09:00", out["text"])
            sched_id = self.db.list_schedules("s1")[0]["id"]
            out = await orch.handle_message(text=f"/schedule pause {sched_id}", **kw)
            self.assertIn("已暂停", out["text"])
            self.assertEqual(self.db.due_schedules(9999999999), [])
            out = await orch.handle_message(text=f"/schedule run {sched_id}", **kw)
            self.assertEqual(out["status"], "schedule_run")
            out = await orch.handle_message(text=f"/schedule del {sched_id}", **kw)
            self.assertIn("已删除", out["text"])
            self.assertEqual(self.db.list_schedules("s1"), [])

        run(go())


class SteerTests(TmpMixin, unittest.TestCase):
    def test_steer_followup_round(self):
        """A steer the processor never saw triggers a follow-up task."""
        from muse2lark.engine.mail_bridge import MailBridgeEngine

        async def go():
            engine = MailBridgeEngine(self.db, self.dir / "outbox", timeout=30,
                                      poll_interval=0.05)
            orch = Orchestrator(self.db, engine)
            kw = dict(bot=BOT, session_key="s1", chat_id="c", chat_type="p2p",
                      anchor_id="ou_user", user_open_id="ou_user")
            turn = asyncio.create_task(orch.handle_message(text="写周报", **kw))
            await asyncio.sleep(0.3)
            # Interject while the first task is still running.
            out = await orch.handle_message(text="加上本周的发帖数据", **kw)
            self.assertEqual(out["status"], "steered")
            # Fake processor: complete task 1 without seeing the steer.
            tasks = self.db.pending_mail_tasks()
            self.assertEqual(len(tasks), 1)
            t1 = tasks[0]
            self.db.update_task(t1["id"], status="completed",
                                result_json=json.dumps({"text": "周报初稿", "media": []}))
            # Engine should spawn a follow-up task carrying the steer.
            for _ in range(40):
                await asyncio.sleep(0.1)
                tasks = self.db.pending_mail_tasks()
                if tasks:
                    break
            self.assertEqual(len(tasks), 1)
            self.assertIn("加上本周的发帖数据", tasks[0]["prompt"])
            self.assertIn("周报初稿", tasks[0]["prompt"])
            self.db.update_task(tasks[0]["id"], status="completed",
                                result_json=json.dumps({"text": "周报终稿", "media": []}))
            out = await turn
            self.assertEqual(out["status"], "completed")
            self.assertEqual(out["text"], "周报终稿")

        run(go())

    def test_steer_seen_no_followup(self):
        from muse2lark.engine.mail_bridge import MailBridgeEngine

        async def go():
            engine = MailBridgeEngine(self.db, self.dir / "outbox", timeout=30,
                                      poll_interval=0.05)
            orch = Orchestrator(self.db, engine)
            kw = dict(bot=BOT, session_key="s1", chat_id="c", chat_type="p2p",
                      anchor_id="ou_user", user_open_id="ou_user")
            turn = asyncio.create_task(orch.handle_message(text="写周报", **kw))
            await asyncio.sleep(0.3)
            out = await orch.handle_message(text="简短点", **kw)
            self.assertEqual(out["status"], "steered")
            await asyncio.sleep(0.3)  # engine consumes steer into task
            t1 = self.db.pending_mail_tasks()[0]
            entries = json.loads(t1.get("steer_json") or "[]")
            self.assertEqual(len(entries), 1)
            self.db.mark_steer_seen(t1["id"], [entries[0]["id"]])
            self.db.update_task(t1["id"], status="completed",
                                result_json=json.dumps({"text": "简短周报", "media": []}))
            out = await turn
            self.assertEqual(out["text"], "简短周报")
            self.assertEqual(self.db.pending_mail_tasks(), [])

        run(go())


class DownloadRetryTests(unittest.TestCase):
    def test_incomplete_read_retries_then_succeeds(self):
        import http.client as http_client
        from unittest import mock
        from muse2lark.feishu import client as client_mod
        from muse2lark.feishu.client import FeishuClient

        client = FeishuClient("cli_test", "secret")

        async def fake_token():
            return "tok"

        client._tenant_token = fake_token
        calls = {"n": 0}

        class Resp:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def read(self):
                return b"opus-bytes"

        def flaky_urlopen(req, timeout=None):
            calls["n"] += 1
            if calls["n"] < 3:
                raise http_client.IncompleteRead(b"part", 100)
            return Resp()

        with mock.patch.object(client_mod.urllib.request, "urlopen", flaky_urlopen), \
                mock.patch.object(client_mod.time, "sleep", lambda s: None):
            data = asyncio.run(client.download_resource("om_1", "fk_1", "file"))
        self.assertEqual(data, b"opus-bytes")
        self.assertEqual(calls["n"], 3)


class UploadRetryTests(unittest.TestCase):
    def test_remote_disconnected_retries_then_succeeds(self):
        import http.client as http_client
        import json as json_mod
        import tempfile
        from unittest import mock
        from muse2lark.feishu import client as client_mod
        from muse2lark.feishu.client import FeishuClient

        client = FeishuClient("cli_test", "secret")

        async def fake_token():
            return "tok"

        client._tenant_token = fake_token
        calls = {"n": 0}

        class Resp:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def read(self):
                return json_mod.dumps(
                    {"code": 0, "data": {"file_key": "fk_ok"}}).encode()

        class FlakyOpener:
            def open(self, req, timeout=None):
                calls["n"] += 1
                if calls["n"] < 3:
                    raise http_client.RemoteDisconnected("dropped")
                return Resp()

        with tempfile.NamedTemporaryFile(suffix=".opus", delete=False) as fh:
            fh.write(b"OggS-fake-opus")
            tmp_path = fh.name
        with mock.patch.object(client_mod.urllib.request, "build_opener",
                               lambda *a, **k: FlakyOpener()), \
                mock.patch.object(client_mod.time, "sleep", lambda s: None):
            key = asyncio.run(client.upload_file(Path(tmp_path), "opus"))
        self.assertEqual(key, "fk_ok")
        self.assertEqual(calls["n"], 3)


class SendIdempotencyTests(unittest.TestCase):
    def test_retry_reuses_same_uuid(self):
        import http.client as http_client
        import json as json_mod
        from unittest import mock
        from muse2lark.feishu import client as client_mod
        from muse2lark.feishu.client import FeishuClient

        client = FeishuClient("cli_test", "secret")

        async def fake_token():
            return "tok"

        client._tenant_token = fake_token
        seen_uuids = []

        class Resp:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def read(self):
                return json_mod.dumps(
                    {"code": 0, "data": {"message_id": "om_1"}}).encode()

        class FlakyOpener:
            def open(self, req, timeout=None):
                body = json_mod.loads(req.data.decode("utf-8"))
                seen_uuids.append(body.get("uuid", ""))
                if len(seen_uuids) < 3:
                    raise http_client.RemoteDisconnected("dropped")
                return Resp()

        with mock.patch.object(client_mod.urllib.request, "build_opener",
                               lambda *a, **k: FlakyOpener()), \
                mock.patch.object(client_mod.time, "sleep", lambda s: None):
            mid = asyncio.run(client.send_card_id("oc_1", "card_1", "om_root",
                                                  reply_in_thread=True))
        self.assertEqual(mid, "om_1")
        self.assertEqual(len(seen_uuids), 3)
        self.assertTrue(seen_uuids[0])
        self.assertEqual(len(set(seen_uuids)), 1)


class CardBindingLimitTests(unittest.TestCase):
    def test_binding_over_limit_keeps_cardkit_mode(self):
        from muse2lark.feishu.streaming_card import FeishuAPIError as CardErr

        class Transport(FakeTransport):
            async def cardkit_create(self, card):
                return "card_1"

            async def send_card_id(self, chat_id, card_id, reply_to="", **kw):
                raise CardErr(230099, "Failed to create card content, ext=ErrCode: 200780; "
                                      "ErrMsg: card binding biz count over limit")

        async def go():
            card = StreamingCard(Transport(), bot={}, chat_id="oc_1")
            await card.start()
            self.assertEqual(card._mode, "cardkit")
            await card.finalize("completed", "done")
        run(go())


class FinalizeAfterDeadTests(unittest.TestCase):
    def test_finalize_updates_original_card_after_flush_failure(self):
        class Transport(FakeTransport):
            def __init__(self):
                super().__init__()
                self.patched = []

            async def send_card(self, chat_id, card, reply_to="", **kw):
                return "om_1"

            async def patch_message(self, message_id, card):
                self.patched.append(message_id)
                if len(self.patched) == 1:
                    raise RuntimeError("transient")

        async def go():
            t = Transport()
            card = StreamingCard(t, bot={"cardkit_enabled": False}, chat_id="oc_1")
            await card.start()
            self.assertEqual(card._mode, "patch")
            await card.update("partial", force=True)  # flush fails -> _dead
            self.assertTrue(card._dead)
            await card.finalize("completed", "done")
            # finalize retried the original card instead of skipping it
            self.assertGreaterEqual(len(t.patched), 2)
            self.assertFalse(card._dead)
        run(go())


class TopicSessionTests(TmpMixin, unittest.TestCase):
    """2026-12-07: a Feishu topic is a session.

    A topic-root message carries no root_id; anchoring it at chat_id
    merged every topic into one session, so a new topic's first
    message steered into another topic's running turn.
    """

    def _event(self, **kw):
        msg = {"message_id": "om_topic1", "chat_id": "oc1", "chat_type": "group",
               "message_type": "text",
               "content": json.dumps({"text": "@_user_1 META最新股价"}),
               "mentions": [{"key": "@_user_1", "id": {"open_id": "ou_bot"}}]}
        msg.update(kw)
        return {"message": msg, "sender": {"sender_type": "user",
                                           "sender_id": {"open_id": "ou_user"}}}

    def test_topic_root_anchors_at_own_message(self):
        p = parse_event(self._event(), "bot1", "ou_bot")
        self.assertEqual(p.anchor_id, "om_topic1")
        self.assertEqual(p.session_key, "bot1:oc1:om_topic1")

    def test_two_topics_get_distinct_sessions(self):
        p1 = parse_event(self._event(), "bot1", "ou_bot")
        p2 = parse_event(self._event(
            message_id="om_topic2",
            content=json.dumps({"text": "@_user_1 生成一个英式冷笑话"})), "bot1", "ou_bot")
        self.assertNotEqual(p1.session_key, p2.session_key)

    def test_in_topic_reply_joins_topic_session(self):
        root = parse_event(self._event(), "bot1", "ou_bot")
        reply = parse_event(self._event(
            message_id="om_r1", root_id="om_topic1", parent_id="om_topic1",
            content=json.dumps({"text": "把这个翻译成英文"})), "bot1", "ou_bot")
        self.assertEqual(reply.session_key, root.session_key)

    def test_quote_reply_anchors_at_parent(self):
        p = parse_event(self._event(
            message_id="om_q1", parent_id="om_topic1"), "bot1", "ou_bot")
        self.assertEqual(p.anchor_id, "om_topic1")

    def test_card_by_message_resolves_session(self):
        self.db.upsert_card("turn_x", bot_id="bot1",
                            session_key="bot1:oc1:om_topic1", chat_id="oc1",
                            anchor_id="om_topic1", message_id="om_card1",
                            state="completed")
        row = self.db.card_by_message("om_card1")
        self.assertIsNotNone(row)
        self.assertEqual(row["session_key"], "bot1:oc1:om_topic1")
        self.assertIsNone(self.db.card_by_message("om_missing"))


class UsageFooterTests(unittest.TestCase):
    """Context % = verbatim entries kept vs the keep cap (24), with
    entry counts and summary state shown; legacy dicts still render."""

    def test_entries_and_summary_render(self):
        f = usage_footer({"engine": "mail_bridge", "context_pct": 25,
                          "context_entries": 6, "context_cap": 24,
                          "summary_active": False})
        self.assertIn("会话上下文 25%（6/24 条）", f)
        self.assertNotIn("摘要", f)
        f2 = usage_footer({"engine": "mail_bridge", "context_pct": 100,
                           "context_entries": 24, "context_cap": 24,
                           "summary_active": True})
        self.assertIn("会话上下文 100%（24/24 条） · 旧对话已摘要 ⚠️建议开新话题", f2)

    def test_legacy_dict_still_renders(self):
        f = usage_footer({"engine": "mail_bridge", "context_pct": 35})
        self.assertIn("会话上下文 35%", f)
        self.assertNotIn("条）", f)


class V14BotmuxParityTests(unittest.TestCase):
    """v14: cron schedules, flags, session lifecycle, chat settings,
    webhooks, stats/search, mention modes, new command parsing."""

    def _db(self):
        import tempfile
        from muse2lark.session.db import DB as Database
        tmp = tempfile.mkdtemp()
        return Database(f"{tmp}/t.sqlite3")

    def test_cron_parse_and_next(self):
        from muse2lark.session.schedules import parse_cron, cron_next, parse_schedule_args
        self.assertIsNotNone(parse_cron("0 9 * * 1-5"))
        self.assertIsNone(parse_cron("0 9 * *"))
        self.assertIsNone(parse_cron("x 9 * * *"))
        import datetime as dt
        from zoneinfo import ZoneInfo
        # 2026-12-07 is a Monday; next weekday 09:00 after Mon 10:00 is Tue 09:00
        now = dt.datetime(2026, 12, 7, 10, 0, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp()
        nxt = dt.datetime.fromtimestamp(cron_next("0 9 * * 1-5", now), ZoneInfo("Asia/Shanghai"))
        self.assertEqual((nxt.day, nxt.hour, nxt.minute), (8, 9, 0))
        parsed = parse_schedule_args("cron 0 9 * * 1-5 总结进展")
        self.assertEqual(parsed["kind"], "cron")

    def test_schedule_flags(self):
        from muse2lark.session.schedules import parse_schedule_flags
        clean, flags = parse_schedule_flags("查库存 --workday --silent --until-done --retry-every 2h")
        self.assertEqual(clean, "查库存")
        self.assertEqual(flags["calendar"], "workday")
        self.assertEqual(flags["silent"], 1)
        self.assertEqual(flags["until_done"], 1)
        self.assertEqual(flags["retry_every_s"], 7200)

    def test_session_lifecycle(self):
        import time as _t
        db = self._db()
        db.ensure_session("b:c:a", "b", "c", "group", "a")
        db.add_turn("b:c:a", "u1", "user", "第一个问题")
        sess = db.get_session("b:c:a")
        self.assertEqual(sess["title"], "第一个问题")  # auto-title
        db.archive_session("b:c:a")
        rows = db.sessions_enriched()
        self.assertEqual(rows[0]["state"], "archived")
        db.restore_session("b:c:a")
        self.assertEqual(db.sessions_enriched()[0]["state"], "idle")
        # idle archive skips locked and attention sessions
        db.ensure_session("b:c:old", "b", "c", "group", "old")
        db.set_session_locked("b:c:old", True)
        db.ensure_session("b:c:att", "b", "c", "group", "att")
        db.set_attention("b:c:att", "blocked: 需要授权")
        old_ts = _t.time() - 8 * 86400
        with db._lock:
            db._conn.execute("UPDATE sessions SET updated_at=?", (old_ts,))
            db._conn.commit()
        n = db.archive_idle_sessions(7 * 86400)
        self.assertEqual(n, 1)  # only b:c:a
        states = {r["session_key"]: r["state"] for r in db.sessions_enriched()}
        self.assertEqual(states["b:c:old"], "idle")
        self.assertEqual(states["b:c:att"], "attention")

    def test_chat_settings_and_webhook(self):
        db = self._db()
        db.set_chat_setting("b", "c", mention_mode="ambient", role_prompt="你是助手")
        cfg = db.get_chat_settings("b", "c")
        self.assertEqual(cfg["mention_mode"], "ambient")
        self.assertEqual(cfg["role_prompt"], "你是助手")
        wh = db.create_webhook("b", "b:c:a", "c", "group", "a", "u1", "ci")
        self.assertEqual(db.webhook_by_token(wh["token"])["label"], "ci")
        self.assertTrue(db.delete_webhook(wh["id"]))
        self.assertIsNone(db.webhook_by_token(wh["token"]))

    def test_stats_search_insight(self):
        db = self._db()
        db.ensure_session("b:c:a", "b", "c", "group", "a")
        db.add_turn("b:c:a", "u1", "user", "光模块走势如何")
        db.add_turn("b:c:a", "u1", "assistant", "光模块今日回调")
        hits = db.search_turns("光模块")
        self.assertEqual(len(hits), 2)
        ins = db.session_insight("b:c:a")
        self.assertEqual(ins["turns"], 2)
        stats = db.stats(0)
        self.assertEqual(stats["sessions"]["total"], 1)

    def test_mention_modes(self):
        from muse2lark.feishu.message_parser import ParsedMessage, should_trigger
        p = ParsedMessage(bot_id="b", message_id="m", chat_id="c", chat_type="group",
                          sender_open_id="u", text="hi")
        self.assertFalse(should_trigger(p, mention_mode="always"))
        self.assertTrue(should_trigger(p, mention_mode="never"))
        self.assertTrue(should_trigger(p, mention_mode="ambient"))
        p2 = ParsedMessage(bot_id="b", message_id="m2", chat_id="c", chat_type="group",
                           sender_open_id="u", text="hi", mentions_all=True)
        self.assertFalse(should_trigger(p2, mention_mode="ambient"))

    def test_new_commands_parse(self):
        from muse2lark.session.commands import parse_command
        self.assertEqual(parse_command("/close").name, "close")
        self.assertEqual(parse_command("/mention-mode ambient").name, "mention-mode")
        self.assertEqual(parse_command("/fork 做回归").text, "做回归")
        self.assertEqual(parse_command("/queue 明天再说").name, "queue")
        self.assertTrue(parse_command("/webhook create ci").is_admin)

    def test_pending_quote_roundtrip(self):
        db = self._db()
        db.ensure_session("b:c:a", "b", "c", "group", "a")
        db.set_pending_quote("b:c:a", "引用内容")
        self.assertEqual(db.take_pending_quote("b:c:a"), "引用内容")
        self.assertEqual(db.take_pending_quote("b:c:a"), "")


class V15BotmuxRemainderTests(TmpMixin, unittest.TestCase):
    """v15: /btw, /preset, /dismiss, /card, /board, keyword triggers."""

    def _runtime(self, transport):
        orch = Orchestrator(self.db, MockEngine(self.dir))
        rt = BotRuntime(dict(BOT), orch, self.db, asyncio.new_event_loop(),
                        media_dir=self.dir)
        rt.client = transport
        return rt

    def _p(self, text, chat_type="p2p"):
        from types import SimpleNamespace
        return SimpleNamespace(
            text=text, sender_open_id="ou_user", sender_union_id="",
            chat_id="oc1", message_id="om1", chat_type=chat_type,
            root_id="", parent_id="", session_key="bot1:oc1:ou_user",
            anchor_id="ou_user", mentions_bot=True, mentions_all=False,
            create_time_ms=0, attachments=[])

    def test_parse_new_commands(self):
        self.assertEqual(parse_command("/btw 现在几点").name, "btw")
        self.assertEqual(parse_command("/btw 现在几点").text, "现在几点")
        self.assertEqual(parse_command("/preset save 夜班").name, "preset")
        self.assertTrue(parse_command("/preset list").is_admin)
        self.assertEqual(parse_command("/dismiss").name, "dismiss")
        self.assertEqual(parse_command("/card").name, "card")
        self.assertEqual(parse_command("/board").name, "board")
        self.assertTrue(parse_command("/board").is_control)

    def test_trigger_schedule_parse_and_db(self):
        from muse2lark.session.schedules import parse_schedule_args, describe
        parsed = parse_schedule_args("trigger 库存 汇总库存并提醒")
        self.assertEqual(parsed["kind"], "trigger")
        self.assertEqual(parsed["trigger_keyword"], "库存")
        self.assertEqual(parse_schedule_args("触发 报销 整理报销单")["kind"], "trigger")
        self.assertIn("error", parse_schedule_args("trigger 库存"))
        sched_id = self.db.add_schedule({
            "bot_id": "bot1", "session_key": "bot1:oc1:ou_user",
            "chat_id": "oc1", "kind": "trigger", "trigger_keyword": "库存",
            "prompt": "汇总库存并提醒", "next_run_at": 0})
        import time as _t
        self.assertEqual(self.db.due_schedules(_t.time() + 10 * 365 * 86400), [])
        rows = self.db.trigger_schedules("bot1", "oc1")
        self.assertEqual([r["id"] for r in rows], [sched_id])
        self.assertIn("关键词「库存」触发", describe(rows[0]))
        self.db.update_schedule(sched_id, enabled=0)
        self.assertEqual(self.db.trigger_schedules("bot1", "oc1"), [])

    def test_preset_roundtrip_and_apply(self):
        self.db.set_chat_setting("bot1", "oc1", mention_mode="ambient",
                                 role_prompt="夜班助手")
        self.db.save_preset("bot1", "oc1", "夜班",
                            self.db.get_chat_settings("bot1", "oc1"))
        self.db.set_chat_setting("bot1", "oc1", mention_mode="always",
                                 role_prompt="白班助手")
        orch = Orchestrator(self.db, MockEngine(self.dir))
        replies = []

        async def reply(text):
            replies.append(text)

        bot = dict(BOT, admin_users=["ou_user"])
        out = run(orch.handle_message(
            bot=bot, session_key="bot1:oc1:ou_user", chat_id="oc1",
            chat_type="p2p", anchor_id="ou_user", user_open_id="ou_user",
            text="/preset apply 夜班", reply=reply))
        self.assertEqual(out["status"], "completed")
        cfg = self.db.get_chat_settings("bot1", "oc1")
        self.assertEqual(cfg["mention_mode"], "ambient")
        self.assertEqual(cfg["role_prompt"], "夜班助手")
        self.assertEqual(len(self.db.list_presets("bot1", "oc1")), 1)
        self.assertTrue(self.db.delete_preset("bot1", "oc1", "夜班"))
        self.assertEqual(self.db.list_presets("bot1", "oc1"), [])

    def test_dismiss_clears_attention(self):
        self.db.ensure_session("bot1:oc1:ou_user", "bot1", "oc1", "p2p", "ou_user")
        self.db.set_attention("bot1:oc1:ou_user", "decision: 待拍板")
        orch = Orchestrator(self.db, MockEngine(self.dir))
        out = run(orch.handle_message(
            bot=dict(BOT), session_key="bot1:oc1:ou_user", chat_id="oc1",
            chat_type="p2p", anchor_id="ou_user", user_open_id="ou_user",
            text="/dismiss"))
        self.assertEqual(out["status"], "completed")
        self.assertIn("已解除", out["text"])
        self.assertEqual(self.db.get_session("bot1:oc1:ou_user")["attention"], "")

    def test_btw_archives_temp_session(self):
        class FakeTransport:
            async def cardkit_create(self, card):
                return "card_x"

            async def send_card_id(self, *a, **kw):
                return "om_new"

            async def cardkit_update_content(self, *a):
                pass

            async def cardkit_finalize(self, *a):
                pass

            async def send_card(self, *a, **kw):
                return "om_new"

            async def send_text(self, *a, **kw):
                pass

            async def patch_message(self, *a):
                pass

        rt = self._runtime(FakeTransport())
        self.db.ensure_session("bot1:oc1:ou_user", "bot1", "oc1", "p2p", "ou_user")
        self.db.add_turn("bot1:oc1:ou_user", "ou_user", "user", "主话题问题")
        p = self._p("/btw 现在几点")
        run(rt._btw(p, "bot1:oc1:ou_user", "ou_user", "现在几点"))
        btw_rows = [r for r in self.db.sessions_enriched()
                    if ":btw:" in r["session_key"]]
        self.assertEqual(len(btw_rows), 1)
        self.assertEqual(btw_rows[0]["state"], "archived")
        main_hist = self.db.history("bot1:oc1:ou_user")
        self.assertFalse(any("现在几点" in h["content"] for h in main_hist))

    def test_card_resend_and_board(self):
        sent = {}

        class FakeTransport:
            async def send_card(self, chat_id, card, reply_to="",
                                reply_in_thread=False):
                sent.setdefault("cards", []).append(card)
                return "om_new"

            async def send_text(self, *a, **kw):
                sent["text"] = a

        rt = self._runtime(FakeTransport())
        self.db.ensure_session("bot1:oc1:ou_user", "bot1", "oc1", "p2p", "ou_user")
        self.db.upsert_card("turn_1", bot_id="bot1",
                            session_key="bot1:oc1:ou_user", chat_id="oc1",
                            state="completed", question="问题")
        with self.db._lock:
            self.db._conn.execute(
                "UPDATE cards SET final_text=? WHERE turn_id=?",
                ("上一轮的答案", "turn_1"))
            self.db._conn.commit()
        out = run(rt._intercept_card_command(self._p("/card"), False, {}))
        self.assertEqual(out["text"], "card")
        body = json.dumps(sent["cards"][-1], ensure_ascii=False)
        self.assertIn("上一轮的答案", body)
        self.db.set_attention("bot1:oc1:ou_user", "decision: 快照时点待定")
        out = run(rt._intercept_card_command(self._p("/board"), False, {}))
        self.assertEqual(out["text"], "board")
        body = json.dumps(sent["cards"][-1], ensure_ascii=False)
        self.assertIn("需要你", body)
        self.assertIn("快照时点待定", body)

    def test_trigger_fires_on_keyword_only(self):
        rt = self._runtime(object())
        self.db.add_schedule({
            "bot_id": "bot1", "session_key": "bot1:oc1:ou_user",
            "chat_id": "oc1", "kind": "trigger", "trigger_keyword": "库存",
            "prompt": "汇总库存", "next_run_at": 0})
        fired = []

        async def fake_run(sched):
            fired.append(sched)

        rt.run_scheduled = fake_run

        async def scenario():
            await rt._fire_triggers(self._p("帮我看下库存"), {"status": "completed"})
            await asyncio.sleep(0.05)
            await rt._fire_triggers(self._p("/schedule list 库存"), {"status": "completed"})
            await rt._fire_triggers(self._p("库存"), {"status": "rejected"})
            await asyncio.sleep(0.05)

        run(scenario())
        self.assertEqual(len(fired), 1)
        self.assertIn("[触发消息]", fired[0]["prompt"])


class V16BotmuxFullTests(TmpMixin, unittest.TestCase):
    """v16: the botmux remainder — cot/card modes, grants, board CRUD,
    rewind, workflows, multi-ask, memory/tags, schedule update/targets."""

    def _orch(self):
        return Orchestrator(self.db, MockEngine(self.dir))

    def _msg(self, orch, text, user="ou_admin", bot=None):
        replies = []

        async def reply(t):
            replies.append(t)

        out = run(orch.handle_message(
            bot=bot or dict(BOT, admin_users=["ou_admin", "ou_user"]),
            session_key="bot1:oc1:ou_user", chat_id="oc1", chat_type="p2p",
            anchor_id="ou_user", user_open_id=user, text=text, reply=reply))
        return out, replies

    def test_parse_v16_commands(self):
        for name in ("cot", "grant", "botconfig", "workflow", "rewind",
                     "forklist", "compact", "memory", "tag", "topics",
                     "suspend", "observe", "clone", "login", "t", "th", "tw"):
            self.assertEqual(parse_command(f"/{name} x").name, name, name)
        self.assertTrue(parse_command("/grant ou_x").is_admin)
        self.assertTrue(parse_command("/workflow list").is_admin)
        self.assertFalse(parse_command("/rewind").is_admin)
        self.assertEqual(parse_command("/card off").text, "off")
        self.assertEqual(parse_command("/board add 标题").text, "add 标题")

    def test_chat_settings_v16_roundtrip(self):
        self.db.set_chat_setting("bot1", "oc1", cot=0, card_mode="pin",
                                 lang="en", context_sharing=1,
                                 role_caps="编程,写作")
        cfg = self.db.get_chat_settings("bot1", "oc1")
        self.assertEqual(cfg["cot"], 0)
        self.assertEqual(cfg["card_mode"], "pin")
        self.assertEqual(cfg["lang"], "en")
        self.assertEqual(cfg["context_sharing"], 1)
        self.assertEqual(cfg["role_caps"], "编程,写作")
        # legacy fields still merge
        self.db.set_chat_setting("bot1", "oc1", mention_mode="ambient")
        cfg = self.db.get_chat_settings("bot1", "oc1")
        self.assertEqual(cfg["cot"], 0)
        self.assertEqual(cfg["mention_mode"], "ambient")

    def test_cot_and_card_mode_commands(self):
        orch = self._orch()
        out, _ = self._msg(orch, "/cot off")
        self.assertIn("关闭", out["text"])
        self.assertEqual(self.db.get_chat_settings("bot1", "oc1")["cot"], 0)
        out, _ = self._msg(orch, "/lang en")
        self.assertIn("English", out["text"])
        out, _ = self._msg(orch, "/help")
        self.assertIn("Commands:", out["text"])

    def test_grant_quota_and_expiry(self):
        import time as _t
        self.db.create_grant("bot1", "ou_guest", quota=2,
                             expires_at=_t.time() + 3600, granted_by="ou_admin")
        self.assertIsNotNone(self.db.active_grant("bot1", "ou_guest"))
        orch = self._orch()
        out, _ = self._msg(orch, "你好", user="ou_guest",
                           bot=dict(BOT))
        self.assertEqual(out["status"], "completed")
        grant = self.db.active_grant("bot1", "ou_guest")
        self.assertEqual(grant["used"], 1)
        self.db.consume_grant("bot1", "ou_guest")
        self.assertIsNone(self.db.active_grant("bot1", "ou_guest"))
        out, _ = self._msg(orch, "你好", user="ou_guest", bot=dict(BOT))
        self.assertEqual(out["status"], "rejected")
        self.db.create_grant("bot1", "ou_old", quota=-1,
                             expires_at=_t.time() - 10)
        self.assertIsNone(self.db.active_grant("bot1", "ou_old"))
        self.db.create_grant("bot1", "ou_rev", quota=-1)
        self.assertEqual(self.db.revoke_grants("bot1", "ou_rev"), 1)
        self.assertIsNone(self.db.active_grant("bot1", "ou_rev"))

    def test_board_crud_and_history(self):
        orch = self._orch()
        out, _ = self._msg(orch, "/board add 定快照时点|14:30 还是保持")
        self.assertIn("已添加", out["text"])
        entries = self.db.list_board_entries("bot1", "oc1")
        self.assertEqual(len(entries), 1)
        entry_id = entries[0]["id"]
        out, _ = self._msg(orch, f"/board set {entry_id} doing")
        self.assertIn("已更新", out["text"])
        out, _ = self._msg(orch, f"/board attach {entry_id} https://example.com")
        self.assertIn("附件", out["text"])
        out, _ = self._msg(orch, "/board pending")
        self.assertIn("没有 pending", out["text"])
        out, _ = self._msg(orch, f"/board done {entry_id}")
        self.assertIn("已完成", out["text"])
        hist = self.db.board_history(entry_id)
        self.assertGreaterEqual(len(hist), 4)
        out, _ = self._msg(orch, f"/board del {entry_id}")
        self.assertIn("已删除", out["text"])
        self.assertEqual(self.db.list_board_entries("bot1", "oc1"), [])

    def test_rewind_archive_and_undo(self):
        key = "bot1:oc1:ou_user"
        self.db.ensure_session(key, "bot1", "oc1", "p2p", "ou_user")
        self.db.add_turn(key, "ou_user", "user", "第一问")
        self.db.add_turn(key, "ou_user", "assistant", "第一答")
        t2 = self.db.add_turn(key, "ou_user", "user", "第二问")
        self.db.add_turn(key, "ou_user", "assistant", "第二答")
        self.assertEqual(len(self.db.history(key)), 4)
        n = self.db.rewind_to_turn(key, t2)
        self.assertEqual(n, 2)
        hist = self.db.history(key)
        self.assertEqual([h["content"] for h in hist], ["第一问", "第一答"])
        self.assertEqual(self.db.rewind_undo(key), 2)
        self.assertEqual(len(self.db.history(key)), 4)

    def test_workflow_topo_and_run_state(self):
        orch = self._orch()
        spec = {"steps": [{"id": "b", "prompt": "汇总", "needs": ["a"]},
                          {"id": "a", "prompt": "收集"}]}
        ordered = Orchestrator._topo_steps(spec["steps"])
        self.assertEqual([s["id"] for s in ordered], ["a", "b"])
        self.assertIsNone(Orchestrator._topo_steps(
            [{"id": "a", "prompt": "x", "needs": ["a"]}]))
        self.assertIsNone(Orchestrator._topo_steps(
            [{"id": "a", "prompt": "x", "needs": ["zzz"]}]))
        out, _ = self._msg(orch, "/workflow add 日报 " + json.dumps(spec))
        self.assertIn("已保存", out["text"])
        out, _ = self._msg(orch, "/workflow run 日报 今天")
        self.assertEqual(out["status"], "workflow_run")
        run_row = self.db.get_workflow_run(out["run_id"])
        self.assertEqual(run_row["status"], "running")
        self.assertEqual([s["step_key"] for s in run_row["steps"]], ["a", "b"])
        self.db.update_workflow_step(out["run_id"], "a", "done", "产出A")
        self.db.set_workflow_run_status(out["run_id"], "completed")
        out, _ = self._msg(orch, f"/workflow status {out['run_id']}")
        self.assertIn("completed", out["text"])

    def test_multi_ask_advance(self):
        task_id = self.db.create_task("feishu", "mail_bridge", "p",
                                      "bot1:oc1:ou_user", "mail_bridge")
        ask = {"questions": [
                   {"key": "go", "question": "继续吗", "type": "choice",
                    "options": ["继续", "停止"]},
                   {"key": "n", "question": "几份", "type": "number",
                    "options": []},
                   {"key": "note", "question": "备注", "type": "text",
                    "options": []}],
               "answers": {}, "idx": 0, "status": "pending"}
        self.db.set_task_ask(task_id, ask)
        ok, ask, done = self.db.answer_task_ask(task_id, "也许")
        self.assertFalse(ok)
        ok, ask, done = self.db.answer_task_ask(task_id, "继续")
        self.assertTrue(ok)
        self.assertFalse(done)
        ok, ask, done = self.db.answer_task_ask(task_id, "abc")
        self.assertFalse(ok)
        ok, ask, done = self.db.answer_task_ask(task_id, "3")
        self.assertTrue(ok)
        ok, ask, done = self.db.answer_task_ask(task_id, "加急")
        self.assertTrue(done)
        self.assertEqual(ask["answers"], {"go": "继续", "n": 3, "note": "加急"})
        self.assertEqual(ask["status"], "answered")

    def test_schedule_update_and_flags(self):
        from muse2lark.session.schedules import (parse_schedule_args,
                                                 parse_schedule_flags)
        parsed = parse_schedule_args("update sched_x daily 10:00 新任务 --notify --new-topic")
        self.assertEqual(parsed["action"], "update")
        self.assertEqual(parsed["id"], "sched_x")
        clean, flags = parse_schedule_flags(parsed["prompt"])
        self.assertEqual(clean, "新任务")
        self.assertEqual(flags["notify"], 1)
        self.assertEqual(flags["target_mode"], "new-topic")
        clean, flags = parse_schedule_flags("盯着他 --on-message-from ou_x")
        self.assertEqual(flags["trigger_from"], "ou_x")
        orch = self._orch()
        out, _ = self._msg(orch, "/schedule daily 09:00 旧任务")
        sched_id = self.db.list_schedules("bot1:oc1:ou_user")[0]["id"]
        out, _ = self._msg(orch, f"/schedule update {sched_id} daily 10:30 新任务 --notify")
        self.assertIn("已更新", out["text"])
        saved = self.db.get_schedule(sched_id)
        self.assertEqual(saved["time_hhmm"], "10:30")
        self.assertEqual(saved["notify"], 1)
        self.assertEqual(saved["prompt"], "新任务")

    def test_memory_tags_and_search(self):
        orch = self._orch()
        out, _ = self._msg(orch, "/memory add user 喜欢 14:30 快照")
        self.assertIn("长期记忆", out["text"])
        out, _ = self._msg(orch, "/memory list")
        self.assertIn("14:30", out["text"])
        out, _ = self._msg(orch, "/tag add 股票")
        self.assertIn("已打标签", out["text"])
        out, _ = self._msg(orch, "/search tag:股票")
        self.assertIn("股票", out["text"])
        out, _ = self._msg(orch, "/topics")
        self.assertIn("话题索引", out["text"])
        out, _ = self._msg(orch, "/reindex")
        self.assertIn("索引已重建", out["text"])

    def test_role_team_cap_profile(self):
        orch = self._orch()
        out, _ = self._msg(orch, "/role team 团队助手")
        self.assertIn("团队默认角色已保存", out["text"])
        out, _ = self._msg(orch, "/role cap add 编程")
        self.assertIn("编程", out["text"])
        out, _ = self._msg(orch, "/role profile save 夜班")
        self.assertIn("已保存", out["text"])
        self._msg(orch, "/role cap del 编程")
        out, _ = self._msg(orch, "/role profile apply 夜班")
        self.assertIn("已应用", out["text"])
        self.assertEqual(self.db.get_chat_settings("bot1", "oc1")["role_caps"],
                         "编程")

    def test_suspend_blocks_generation(self):
        orch = self._orch()
        out, _ = self._msg(orch, "/suspend")
        self.assertIn("已暂停", out["text"])
        out, _ = self._msg(orch, "帮我写诗")
        self.assertEqual(out["status"], "rejected")
        out, _ = self._msg(orch, "/unsuspend")
        self.assertIn("已恢复", out["text"])
        out, _ = self._msg(orch, "帮我写诗")
        self.assertEqual(out["status"], "completed")

    def test_botconfig_and_clone(self):
        orch = self._orch()
        out, _ = self._msg(orch, "/botconfig set concurrency 5")
        self.assertIn("并发已设为 5", out["text"])
        self.assertEqual(orch.concurrency, 5)
        self.db.upsert_bot(dict(BOT, app_id="cli_x", app_secret="s3cret"))
        out, _ = self._msg(orch, "/clone")
        self.assertIn("已克隆", out["text"])
        clones = [b for b in self.db.list_bots(masked=True)
                  if b["name"].endswith("-clone")]
        self.assertEqual(len(clones), 1)
        self.assertFalse(clones[0]["enabled"])
        self.assertEqual(clones[0]["app_id"], "")

    def test_diff_chart_layout_rendering(self):
        from muse2lark.feishu.card_builder import (render_chart_md,
                                                   render_diff_md)
        self.assertIn("```diff", render_diff_md("+a\n-b"))
        chart = render_chart_md({"title": "销量", "data": [
            {"label": "甲", "value": 10}, {"label": "乙", "value": 5}]})
        self.assertIn("甲", chart)
        self.assertIn("█", chart)
        card, _ = status_card("completed", "结果", diff="+x", layout="compact",
                              suggestions=["下一步"])
        body = json.dumps(card, ensure_ascii=False)
        self.assertIn("```diff", body)
        self.assertNotIn("下一步", body)

    def test_background_capture_and_forklist(self):
        self.db.add_background_msg("bot1", "oc1", "ou_a", "群里闲聊一")
        self.db.add_background_msg("bot1", "oc1", "ou_b", "群里闲聊二")
        bg = self.db.recent_background("bot1", "oc1")
        self.assertEqual([m["text"] for m in bg], ["群里闲聊一", "群里闲聊二"])
        self.db.ensure_session("bot1:oc1:a", "bot1", "oc1", "group", "a")
        self.db.ensure_session("bot1:oc1:b", "bot1", "oc1", "group", "b")
        self.db.update_session("bot1:oc1:b", forked_from="bot1:oc1:a")
        forks = self.db.list_forks("bot1:oc1:a")
        self.assertEqual([f["session_key"] for f in forks], ["bot1:oc1:b"])

    def test_observe_snapshot_shape(self):
        snap = self.db.observe_snapshot()
        for key in ("tasks", "sessions", "schedules", "board", "recent_tasks"):
            self.assertIn(key, snap)

    def test_preset_export_import_db(self):
        self.db.save_preset("bot1", "oc1", "夜班", {"role_prompt": "夜"})
        self.db.save_role_profile("bot1", "档案", "角色", "编程")
        payload = {"presets": self.db.list_presets("bot1", "oc1"),
                   "role_profiles": self.db.list_role_profiles("bot1")}
        self.db.delete_preset("bot1", "oc1", "夜班")
        for preset in payload["presets"]:
            self.db.save_preset("bot1", "oc2", preset["name"], preset)
        self.assertEqual(len(self.db.list_presets("bot1", "oc2")), 1)
