"""Engine protocol. An engine turns a prompt into streamed text + media.

Implementations shipped:
- MockEngine: offline demo/tests, clearly labelled as mock output.
- MailBridgeEngine: the legitimate Muse route. Writes the task to an
  outbox for Muse (your-muse@example.com / Muse-side poller) and waits for a
  reply injected via POST /admin/tasks/{id}/reply. Asynchronous by design.
- OfficialAPIEngine: calls the USER's own OpenAI-compatible provider with
  the user's own key. It is not Muse and never claims to be.

Deliberately NOT shipped: any Chromium-CDP automation of muse.ai, session
cookie import, account pooling, proxy rotation or quota hedging. Muse has
no public CLI/API for third-party bridges; automating its web UI with
harvested cookies would bypass product controls and risk account bans.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Awaitable, Callable

Emit = Callable[[str], Awaitable[None]]


@dataclass
class EngineResult:
    text: str = ""
    media: list[dict] = field(default_factory=list)  # {kind, path, name, mime}
    engine_id: str = ""
    suggestions: list[str] = field(default_factory=list)  # next-step buttons
    done: bool = False   # until-done schedules: task reports completion
    alert: bool = False  # silent schedules: deliver despite silence
    diff: str = ""       # v16 send --diff: unified diff rendered in card
    chart: dict | None = None  # v16 send --chart: {title, data:[{label,value}]}
    urgent: str = ""     # v16 send --urgent: app|sms|phone
    layout: str = ""     # v16 send --layout: compact|full


class EngineError(Exception):
    pass


class EngineRefusal(EngineError):
    """Engine explicitly refused: stop, do not retry on another engine."""


class Engine:
    engine_id = "base"

    async def run(self, *, prompt: str, mode: str, attachments: list[dict],
                  stop_event: asyncio.Event, emit: Emit,
                  aspect_ratio: str = "", duration: int = 0) -> EngineResult:
        raise NotImplementedError

    async def health(self) -> dict:
        return {"engine_id": self.engine_id, "ok": True}
