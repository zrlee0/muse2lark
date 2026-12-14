"""Attachment validation: count/size caps, MIME sniffing, pure-Python
video-duration parsing (MP4/MOV mvhd, WebM EBML Duration). No FFmpeg needed.
"""
from __future__ import annotations

import struct
from pathlib import Path

MAX_ATTACHMENTS = 10
MAX_FILE_BYTES = 40 * 1024 * 1024
MAX_TOTAL_BYTES = 100 * 1024 * 1024
MAX_VIDEO_SECONDS = 120

_MIME_BY_MAGIC = [
    (b"\xff\xd8\xff", "image/jpeg"),
    (b"\x89PNG\r\n\x1a\n", "image/png"),
    (b"GIF8", "image/gif"),
    (b"%PDF", "application/pdf"),
    (b"OggS", "audio/ogg"),
]


def sniff_mime(data: bytes, declared: str = "") -> str:
    for magic, mime in _MIME_BY_MAGIC:
        if data.startswith(magic):
            return mime
    if len(data) >= 12 and data[4:8] == b"ftyp":
        brand = data[8:12]
        return "video/quicktime" if brand in (b"qt  ",) else "video/mp4"
    if data[:4] == b"\x1a\x45\xdf\xa3":
        return "video/webm"
    if data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "image/webp"
    if data[:2] == b"PK":
        return "application/zip"  # docx/xlsx etc.; caller maps by extension
    return declared or "application/octet-stream"


def _mp4_duration(data: bytes) -> float | None:
    """Parse mvhd timescale/duration from MP4/MOV bytes."""
    idx = data.find(b"mvhd")
    if idx < 0 or idx + 32 > len(data):
        return None
    version = data[idx + 4]
    try:
        if version == 1:
            timescale = struct.unpack(">I", data[idx + 24: idx + 28])[0]
            duration = struct.unpack(">Q", data[idx + 28: idx + 36])[0]
        else:
            timescale = struct.unpack(">I", data[idx + 16: idx + 20])[0]
            duration = struct.unpack(">I", data[idx + 20: idx + 24])[0]
    except struct.error:
        return None
    if not timescale:
        return None
    return duration / timescale


def _webm_duration(data: bytes) -> float | None:
    """Best-effort WebM Duration (EBML id 0x4489, float)."""
    idx = data.find(b"\x44\x89")
    if idx < 0 or idx + 4 > len(data):
        return None
    size_byte = data[idx + 2]
    size = size_byte & 0x7F
    start = idx + 3
    try:
        if size == 4:
            seconds = struct.unpack(">f", data[start: start + 4])[0]
        elif size == 8:
            seconds = struct.unpack(">d", data[start: start + 8])[0]
        else:
            return None
    except struct.error:
        return None
    # WebM Duration is in TimecodeScale units (default 1ms) -> treat >10000 as ms
    return seconds / 1000.0 if seconds > 10000 else seconds


def video_duration_seconds(data: bytes, mime: str) -> float | None:
    if mime in ("video/mp4", "video/quicktime"):
        return _mp4_duration(data)
    if mime == "video/webm":
        return _webm_duration(data)
    return None


def validate_attachments(items: list[dict]) -> tuple[bool, str]:
    """items: [{name, data(bytes) or size, mime}]. Returns (ok, reason)."""
    if len(items) > MAX_ATTACHMENTS:
        return False, f"素材最多 {MAX_ATTACHMENTS} 个"
    total = 0
    for it in items:
        data = it.get("data") or b""
        size = it.get("size", len(data))
        total += size
        if size > MAX_FILE_BYTES:
            return False, f"单个文件超过 40 MiB：{it.get('name', '')}"
        mime = sniff_mime(data, it.get("mime", "")) if data else it.get("mime", "")
        it["mime"] = mime
        if mime.startswith("video/"):
            dur = video_duration_seconds(data, mime) if data else it.get("duration")
            if dur is None:
                return False, f"无法读取视频时长，已拒绝：{it.get('name', '')}"
            if dur > MAX_VIDEO_SECONDS:
                return False, f"视频时长 {dur:.0f}s 超过 {MAX_VIDEO_SECONDS}s"
            it["duration"] = dur
    if total > MAX_TOTAL_BYTES:
        return False, "素材总大小超过 100 MiB"
    return True, "ok"


class MediaPathError(ValueError):
    """A reply media entry could not be resolved to an existing file.

    Carries only the entry name/index for API responses; candidate paths
    stay in server logs, never in user-facing messages.
    """

    def __init__(self, reason: str, *, name: str = ""):
        super().__init__(reason)
        self.reason = reason
        self.name = name


def resolve_media_entry(entry: dict, media_dir: Path) -> dict:
    """Normalize one reply media entry to an existing file under media_dir.

    Accepts an absolute path inside media_dir, a relative path, or a bare
    filename (resolved against media_dir, falling back to the entry's
    ``name``). Returns a copy of the entry with ``path`` set to the
    resolved absolute path. Raises MediaPathError otherwise. This is the
    single normalization point: callers must not re-implement path logic.
    """
    media_dir = Path(media_dir).resolve()
    raw = str(entry.get("path") or "")
    name = str(entry.get("name") or Path(raw).name or "")
    candidates: list[Path] = []
    if raw:
        rp = Path(raw)
        if rp.is_absolute():
            candidates.append(rp)
        else:
            candidates.append(media_dir / rp)
            candidates.append(media_dir / rp.name)
    if name:
        candidates.append(media_dir / Path(name).name)
    seen: set[Path] = set()
    for cand in candidates:
        try:
            resolved = cand.resolve()
        except OSError:
            continue
        if resolved in seen:
            continue
        seen.add(resolved)
        if media_dir not in resolved.parents:
            raise MediaPathError("media path escapes the media directory", name=name)
        if resolved.is_file():
            out = dict(entry)
            out["path"] = str(resolved)
            out.setdefault("name", resolved.name)
            return out
    raise MediaPathError("media file not found", name=name)


def resolve_media_entries(entries, media_dir: Path) -> list[dict]:
    """Normalize all entries; raises MediaPathError with ``index`` set."""
    out = []
    for i, entry in enumerate(entries or []):
        try:
            out.append(resolve_media_entry(entry, media_dir))
        except MediaPathError as exc:
            exc.index = i  # type: ignore[attr-defined]
            raise
    return out
