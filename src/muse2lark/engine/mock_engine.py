"""Offline mock engine for demos and tests. Output is labelled [mock]."""
from __future__ import annotations

import asyncio
from pathlib import Path

from .base import Engine, EngineResult

_SVG = """<svg xmlns="http://www.w3.org/2000/svg" width="640" height="640">
<rect width="640" height="640" fill="#123"/>
<text x="50%" y="48%" fill="#9fd" font-size="28" text-anchor="middle">muse2lark mock image</text>
<text x="50%" y="56%" fill="#9fd" font-size="16" text-anchor="middle">{label}</text>
</svg>"""


class MockEngine(Engine):
    engine_id = "mock"

    def __init__(self, media_dir: Path, chunk_delay: float = 0.02):
        self.media_dir = Path(media_dir)
        self.media_dir.mkdir(parents=True, exist_ok=True)
        self.chunk_delay = chunk_delay

    async def run(self, *, prompt, mode, attachments, stop_event, emit,
                  aspect_ratio="", duration=0):
        if mode == "image":
            await emit("[mock] 正在生成图片…")
            path = self.media_dir / "mock_image.svg"
            label = (prompt or "image")[:40].replace("<", "").replace(">", "")
            path.write_text(_SVG.format(label=label), encoding="utf-8")
            text = f"[mock] 已生成图片（画幅 {aspect_ratio or '1:1'}）：{prompt[:80]}"
            await emit(text)
            return EngineResult(text=text, engine_id=self.engine_id,
                                media=[{"kind": "image", "path": str(path),
                                        "name": "mock_image.svg", "mime": "image/svg+xml"}])
        if mode == "video":
            text = f"[mock] 已生成视频占位（{aspect_ratio or '16:9'} / {duration or 6}s）：{prompt[:80]}"
            await emit(text)
            return EngineResult(text=text, engine_id=self.engine_id)
        reply = f"[mock] 收到：{prompt[-200:]}"
        acc = ""
        for i in range(0, len(reply), 8):
            if stop_event.is_set():
                return EngineResult(text=acc, engine_id=self.engine_id)
            acc += reply[i:i + 8]
            await emit(acc)
            if self.chunk_delay:
                await asyncio.sleep(self.chunk_delay)
        return EngineResult(text=reply, engine_id=self.engine_id)
