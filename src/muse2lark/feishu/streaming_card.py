"""Streaming card controller: per-card write lock, monotonic sequence,
400ms throttle, CardKit-first with creation-time fallback to message.patch.

Rules enforced here:
- Channel is decided BEFORE first send; never mix patch on a card_id message.
- CardKit permission failure at create -> persist bot.cardkit_enabled=False,
  fall back to plain message + throttled patch for this and future cards.
- 429/230020/99991400 -> back off to 1200ms. 230011/230031 -> stop refreshing.
Transport is injected so tests run fully offline.
"""
from __future__ import annotations

import asyncio
import logging
import time

log = logging.getLogger("muse2lark.streaming_card")

from .card_builder import status_card, steps_md

THROTTLE_S = 0.4
BACKOFF_S = 1.2
STOP_CODES = {230011, 230031}
RATE_CODES = {230020, 99991400, 429}


class CardKitPermissionError(Exception):
    pass


class FeishuAPIError(Exception):
    def __init__(self, code: int, message: str = ""):
        super().__init__(message or f"feishu error {code}")
        self.code = code


class StreamingCard:
    def __init__(self, transport, *, bot: dict, chat_id: str,
                 reply_to: str = "", session_key: str = "", turn_id: str = "",
                 reply_in_thread: bool = False,
                 on_cardkit_disabled=None):
        self.transport = transport
        self.bot = bot
        self.chat_id = chat_id
        self.reply_to = reply_to
        self.reply_in_thread = reply_in_thread
        self.session_key = session_key
        self.turn_id = turn_id
        self.question = ""            # original user text (card subtitle)
        self.transit_ms: float | None = None  # Feishu -> service transit
        self.steps: list[dict] = []   # task-progress checklist
        self.cot: bool = True         # /cot off hides thinking steps
        self.pin_final: bool = False  # /card pin: keep final card pinned
        self.usage: dict | None = None  # {engine, context_pct, context_entries, context_cap, summary_active}
        self.notice_cb = None  # async callable(text): no-progress pings
        self.delivered_via = ""       # card | card_fallback | text (receipt)
        self.db = None                # optional persistence for the sweeper
        self.chat_type = "p2p"
        self.anchor_id = ""
        self.user_open_id = ""
        self._t0 = 0.0
        self._ticker: asyncio.Task | None = None
        self._last_state = "connecting"
        self._last_text = ""
        self._flushed_text: str | None = None
        self.on_cardkit_disabled = on_cardkit_disabled
        self._lock = asyncio.Lock()
        self._sequence = 0
        self._last_write = 0.0
        self._interval = THROTTLE_S
        self._mode = ""            # cardkit | patch
        self._card_id = ""
        self._message_id = ""
        self._dead = False
        self._finalized = False
        self._pending_text: str | None = None

    @property
    def message_id(self) -> str:
        return self._message_id

    async def _persist(self, state: str, final_text: str = "",
                       timings: dict | None = None) -> None:
        if self.db is None or not self.turn_id:
            return
        import json as _json
        extra = {}
        if final_text:
            extra["final_text"] = final_text[:8000]
        if timings:
            extra["timings_json"] = _json.dumps(timings)
        try:
            await asyncio.to_thread(
                self.db.upsert_card, self.turn_id,
                bot_id=self.bot.get("id", ""), session_key=self.session_key,
                chat_id=self.chat_id, chat_type=self.chat_type,
                anchor_id=self.anchor_id, user_open_id=self.user_open_id,
                question=self.question, message_id=self._message_id,
                card_id=self._card_id, mode=self._mode,
                sequence=self._sequence, state=state, **extra)
        except Exception:
            pass  # persistence must never break the turn

    def _elapsed_timings(self) -> dict:
        timings = {"elapsed_ms": (time.monotonic() - self._t0) * 1000}
        if self.transit_ms is not None:
            timings["transit_ms"] = self.transit_ms
        return timings

    async def _tick(self) -> None:
        while not self._finalized:
            await asyncio.sleep(10)
            if self._finalized:
                return
            if self._t0 and time.monotonic() - self._t0 > 1800:
                return  # orphaned ticker safety stop; sweeper owns it now
            if self._pending_text is None:
                self._pending_text = self._last_text
            await self._flush(self._last_state)

    async def start(self) -> None:
        self._t0 = time.monotonic()
        card, _ = status_card("connecting", session_key=self.session_key,
                              turn_id=self.turn_id, question=self.question)
        if self.bot.get("cardkit_enabled", True):
            try:
                self._card_id = await self.transport.cardkit_create(card)
                try:
                    self._message_id = await self.transport.send_card_id(self.chat_id, self._card_id, self.reply_to,
                                                reply_in_thread=self.reply_in_thread)
                except Exception as exc:
                    # ErrCode 200780 (card binding biz count over limit):
                    # a transport retry re-sent the same card_id after the
                    # first attempt actually bound it. The card IS in the
                    # chat; keep streaming via card_id instead of sending
                    # a duplicate fallback card.
                    if "200780" not in str(exc) and "binding" not in str(exc).lower():
                        raise
                    log.warning("card_id already bound (200780); continuing in cardkit mode")
                    self._message_id = ""
                self._mode = "cardkit"
                self._last_write = time.monotonic()
                await self._persist("connecting")
                await self._maybe_pin()
                self._ticker = asyncio.ensure_future(self._tick())
                return
            except CardKitPermissionError:
                self.bot["cardkit_enabled"] = False
                if self.on_cardkit_disabled:
                    self.on_cardkit_disabled(self.bot.get("id", ""))
            except Exception:
                # Card rejected or transport down: fall through to patch
                # mode instead of killing the turn.
                pass
        try:
            self._message_id = await self.transport.send_card(self.chat_id, card, self.reply_to,
                                            reply_in_thread=self.reply_in_thread)
            self._mode = "patch"
        except Exception:
            # Last resort: plain-text mode. The turn still runs and the
            # final answer is delivered as a text message.
            self._mode = "text"
        self._last_write = time.monotonic()
        await self._persist("connecting")
        await self._maybe_pin()
        self._ticker = asyncio.ensure_future(self._tick())

    async def _maybe_pin(self) -> None:
        """Pin the live card in group chats (botmux parity); best-effort —
        a missing pin scope must never break the turn."""
        if self.chat_type != "group" or not self._message_id:
            return
        if not self.bot.get("card_pin", True):
            return
        pin = getattr(self.transport, "pin_message", None)
        if pin is None:
            return
        try:
            self._pinned = await pin(self._message_id)
        except Exception:
            self._pinned = False

    async def update(self, text: str, state: str = "streaming", *, force: bool = False,
                     steps: list[dict] | None = None) -> None:
        if self._dead or self._finalized:
            return
        if steps is not None:
            self.steps = steps
        self._pending_text = text
        self._last_text = text
        self._last_state = state
        now = time.monotonic()
        if not force and now - self._last_write < self._interval:
            return
        await self._flush(state)

    async def _flush(self, state: str) -> None:
        async with self._lock:
            if self._dead or self._finalized or self._pending_text is None:
                return
            text = self._pending_text
            self._pending_text = None
            self._sequence += 1
            visible_steps = self.steps if self.cot else None
            card, _ = status_card(state, text, session_key=self.session_key,
                                  turn_id=self.turn_id, question=self.question,
                                  timings=self._elapsed_timings(),
                                  steps=visible_steps, usage=self.usage)
            smd = steps_md(visible_steps)
            composed = smd + ("\n\n" + text if text else "") if smd else text
            try:
                if self._mode == "cardkit":
                    if composed != self._flushed_text:
                        await self.transport.cardkit_update_content(self._card_id, composed, self._sequence)
                    else:
                        # Footer-only refresh (elapsed timer): full-card PUT.
                        await self.transport.cardkit_finalize(self._card_id, card, self._sequence)
                elif self._mode == "patch":
                    await self.transport.patch_message(self._message_id, card)
                # text mode: nothing to update mid-stream
            except FeishuAPIError as exc:
                if exc.code in RATE_CODES:
                    self._interval = BACKOFF_S
                    self._pending_text = text  # retry on next flush window
                    return
                # Any other card failure: stop refreshing the card but keep
                # the turn alive; finalize delivers via text fallback.
                self._dead = True
                self._pending_text = text
                return
            except Exception:
                # Transport-level failure: same treatment, never kill the turn.
                self._dead = True
                self._pending_text = text
                return
            self._last_write = time.monotonic()
            self._flushed_text = composed
            await self._persist(state)

    async def finalize(self, state: str, text: str, timings: dict | None = None,
                       suggestions: list[str] | None = None,
                       diff: str = "", chart: dict | None = None,
                       layout: str = "") -> None:
        if self._finalized:
            return
        self._finalized = True
        if getattr(self, "_pinned", False) and self._message_id and not self.pin_final:
            unpin = getattr(self.transport, "unpin_message", None)
            if unpin is not None:
                try:
                    await unpin(self._message_id)
                except Exception:
                    pass
            self._pinned = False
        if self._ticker is not None:
            self._ticker.cancel()
            self._ticker = None
        timings = dict(timings or {})
        if self.transit_ms is not None and "transit_ms" not in timings:
            timings["transit_ms"] = self.transit_ms
        async with self._lock:
            self._sequence += 1
            card, spilled = status_card(state, text, session_key=self.session_key,
                                        turn_id=self.turn_id, question=self.question,
                                        timings=timings,
                                        steps=self.steps if self.cot else None,
                                        usage=self.usage, suggestions=suggestions,
                                        diff=diff, chart=chart, layout=layout)
            delivered = False
            t0 = time.monotonic()
            if self._mode in ("cardkit", "patch"):
                # Always try to finalize the ORIGINAL card, even if a
                # mid-stream flush failed (_dead only stops refreshes).
                # Skipping this leaves the card frozen at "正在处理"
                # while a duplicate fallback card is sent below.
                for attempt in range(2):
                    try:
                        if self._mode == "cardkit":
                            await self.transport.cardkit_finalize(self._card_id, card, self._sequence)
                        else:
                            await self.transport.patch_message(self._message_id, card)
                        delivered = True
                        break
                    except Exception:
                        if attempt == 0:
                            await asyncio.sleep(1.0)
                if delivered:
                    self._dead = False
                    self.delivered_via = "card"
            if not delivered:
                # The user must always receive the result, card or not.
                try:
                    await self.transport.send_card(self.chat_id, card, self.reply_to,
                                            reply_in_thread=self.reply_in_thread)
                    delivered = True
                    self.delivered_via = "card_fallback"
                except Exception:
                    await self.transport.send_text(
                        self.chat_id, text or "（无内容）", self.reply_to,
                        reply_in_thread=self.reply_in_thread)
                    self.delivered_via = "text"
                    await self._persist(state)
                    return spilled
            # Second pass: stamp the measured delivery time into the footer.
            timings["deliver_ms"] = (time.monotonic() - t0) * 1000
            self._sequence += 1
            card, spilled = status_card(state, text, session_key=self.session_key,
                                        turn_id=self.turn_id, question=self.question,
                                        timings=timings,
                                        steps=self.steps if self.cot else None,
                                        usage=self.usage, suggestions=suggestions,
                                        diff=diff, chart=chart, layout=layout)
            try:
                if self._mode == "cardkit" and not self._dead:
                    await self.transport.cardkit_finalize(self._card_id, card, self._sequence)
                elif self._mode == "patch" and self._message_id:
                    await self.transport.patch_message(self._message_id, card)
            except Exception:
                pass  # footer refresh is best-effort; result already delivered
            if self.pin_final and self._message_id:
                pin = getattr(self.transport, "pin_message", None)
                if pin is not None:
                    try:
                        await pin(self._message_id)
                    except Exception:
                        pass
        await self._persist(state, final_text=text, timings=timings)
        return spilled
