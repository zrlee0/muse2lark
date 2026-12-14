"""Official-API engine: calls the user's OWN OpenAI-compatible provider
with the user's own API key (env only, never logged). This is a generic
LLM backend for the Feishu gateway; it is not Muse.
"""
from __future__ import annotations

import asyncio
import json
import urllib.request

from ..security import validate_public_url
from .base import Engine, EngineError, EngineResult


class OfficialAPIEngine(Engine):
    engine_id = "official"

    def __init__(self, base_url: str, api_key: str, model: str, timeout: int = 300):
        self.base_url = (base_url or "").rstrip("/")
        self.api_key = api_key or ""
        self.model = model or ""
        self.timeout = timeout

    def _open_stream(self, prompt: str):
        if not self.base_url or not self.api_key or not self.model:
            raise EngineError("official engine not configured (base_url/api_key/model)")
        ok, reason = validate_public_url(self.base_url)
        if not ok:
            raise EngineError(f"engine base_url rejected: {reason}")
        body = json.dumps({
            "model": self.model,
            "messages": [{"role": "user", "content": prompt}],
            "stream": True,
        }).encode("utf-8")
        req = urllib.request.Request(
            self.base_url + "/chat/completions", data=body, method="POST",
            headers={"Content-Type": "application/json",
                     "Authorization": f"Bearer {self.api_key}"})
        return urllib.request.urlopen(req, timeout=self.timeout)

    @staticmethod
    def parse_sse_line(line: str) -> str | None:
        """Return text delta from one SSE line, '' for keepalive, None for [DONE]."""
        line = line.strip()
        if not line.startswith("data:"):
            return ""
        payload = line[5:].strip()
        if payload == "[DONE]":
            return None
        try:
            data = json.loads(payload)
            return data["choices"][0]["delta"].get("content") or ""
        except (ValueError, KeyError, IndexError, TypeError):
            return ""

    async def run(self, *, prompt, mode, attachments, stop_event, emit,
                  aspect_ratio="", duration=0):
        if mode in ("image", "video"):
            raise EngineError("official engine supports chat only in this build; "
                              "use mail_bridge for Muse multimodal tasks")
        await emit("正在调用你配置的官方 API…")
        resp = await asyncio.to_thread(self._open_stream, prompt)
        acc = ""
        try:
            while True:
                if stop_event.is_set():
                    return EngineResult(text=acc, engine_id=self.engine_id)
                raw = await asyncio.to_thread(resp.readline)
                if not raw:
                    break
                delta = self.parse_sse_line(raw.decode("utf-8", errors="ignore"))
                if delta is None:
                    break
                if delta:
                    acc += delta
                    await emit(acc)  # true token streaming into the Feishu card
        finally:
            resp.close()
        if not acc:
            raise EngineError("provider returned an empty stream")
        return EngineResult(text=acc, engine_id=self.engine_id)

    async def health(self) -> dict:
        return {"engine_id": self.engine_id,
                "ok": bool(self.base_url and self.api_key and self.model),
                "model": self.model, "base_url": self.base_url}
