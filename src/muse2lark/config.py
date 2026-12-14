"""Configuration loading for muse2lark (stdlib only).

Priority: CLI args > environment / .env > SQLite settings (tuning only) > defaults.
Secrets are never logged; see security.redact_secrets.
"""
from __future__ import annotations

import os
import secrets
from dataclasses import dataclass, field
from pathlib import Path


def _load_dotenv(path: Path) -> None:
    if not path.is_file():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        os.environ.setdefault(key, value)


def _int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, "") or default)
    except ValueError:
        return default


def _bool(name: str, default: bool = False) -> bool:
    v = os.environ.get(name)
    if v is None:
        return default
    return v.strip().lower() in ("1", "true", "yes", "on")


@dataclass
class Config:
    host: str = "127.0.0.1"
    port: int = 18610
    data_dir: Path = field(default_factory=lambda: Path("./data"))
    api_key: str = ""
    public_base: str = ""
    cors_origins: tuple[str, ...] = ("https://muse.ai", "https://www.muse.ai")
    concurrency: int = 2
    chat_timeout: int = 300
    image_timeout: int = 240
    video_timeout: int = 600
    mail_bridge_timeout: int = 3600
    media_ttl_hours: int = 168
    max_history_turns: int = 12
    queue_limit: int = 3
    # Engine selection: mock | mail_bridge | official
    engine_mode: str = "mock"
    engine_base_url: str = ""          # user-owned OpenAI-compatible endpoint (official mode)
    engine_api_key: str = ""           # user's own provider key; never a Muse session cookie
    engine_model: str = ""
    muse_mail_address: str = "your-muse@example.com"
    # Single-bot bootstrap (optional; multi-bot lives in SQLite)
    feishu_app_id: str = ""
    feishu_app_secret: str = ""
    feishu_brand: str = "feishu"
    feishu_allowed_users: tuple[str, ...] = ()
    feishu_admin_users: tuple[str, ...] = ()
    # Safety deviation from the original spec: a bridge to a personal agent
    # must be owner-only by default. allow_all must be opted into explicitly.
    feishu_allow_all: bool = False

    @property
    def db_path(self) -> Path:
        return self.data_dir / "muse2lark.sqlite3"

    @property
    def outbox_dir(self) -> Path:
        return self.data_dir / "outbox"

    @property
    def media_dir(self) -> Path:
        return self.data_dir / "media"

    def ensure_dirs(self) -> None:
        for d in (self.data_dir, self.outbox_dir, self.media_dir):
            d.mkdir(parents=True, exist_ok=True)
            try:
                os.chmod(d, 0o700)
            except OSError:
                pass
        if not self.api_key:
            key_file = self.data_dir / "api_key.txt"
            if key_file.is_file():
                self.api_key = key_file.read_text(encoding="utf-8").strip()
            if not self.api_key:
                self.api_key = "m2l_" + secrets.token_urlsafe(24)
                key_file.write_text(self.api_key + "\n", encoding="utf-8")
                try:
                    os.chmod(key_file, 0o600)
                except OSError:
                    pass


def _csv(name: str) -> tuple[str, ...]:
    raw = os.environ.get(name, "")
    return tuple(x.strip() for x in raw.split(",") if x.strip())


def load_config(env_file: str | None = None) -> Config:
    _load_dotenv(Path(env_file) if env_file else Path(".env"))
    cfg = Config(
        host=os.environ.get("MUSE2LARK_HOST", "127.0.0.1"),
        port=_int("MUSE2LARK_PORT", 18610),
        data_dir=Path(os.environ.get("MUSE2LARK_DATA_DIR", "./data")),
        api_key=os.environ.get("MUSE2LARK_API_KEY") or os.environ.get("MUSE2LARK_KEY", ""),
        public_base=os.environ.get("MUSE2LARK_PUBLIC_BASE", ""),
        cors_origins=_csv("MUSE2LARK_CORS_ORIGINS") or ("https://muse.ai", "https://www.muse.ai"),
        concurrency=max(1, _int("MUSE2LARK_CONCURRENCY", 3)),
        chat_timeout=_int("MUSE2LARK_CHAT_TIMEOUT", 300),
        image_timeout=_int("MUSE2LARK_IMAGE_TIMEOUT", 240),
        video_timeout=_int("MUSE2LARK_VIDEO_TIMEOUT", 600),
        mail_bridge_timeout=_int("MUSE2LARK_MAIL_BRIDGE_TIMEOUT", 3600),
        media_ttl_hours=_int("MUSE2LARK_MEDIA_TTL_HOURS", 168),
        max_history_turns=_int("MUSE2LARK_MAX_HISTORY_TURNS", 12),
        queue_limit=max(1, _int("MUSE2LARK_QUEUE_LIMIT", 3)),
        engine_mode=os.environ.get("MUSE2LARK_ENGINE_MODE", "mock").strip().lower(),
        engine_base_url=os.environ.get("MUSE2LARK_ENGINE_BASE_URL", "").rstrip("/"),
        engine_api_key=os.environ.get("MUSE2LARK_ENGINE_API_KEY", ""),
        engine_model=os.environ.get("MUSE2LARK_ENGINE_MODEL", ""),
        muse_mail_address=os.environ.get("MUSE2LARK_MUSE_MAIL", "your-muse@example.com"),
        feishu_app_id=os.environ.get("FEISHU_APP_ID", ""),
        feishu_app_secret=os.environ.get("FEISHU_APP_SECRET", ""),
        feishu_brand=os.environ.get("FEISHU_BRAND", "feishu").strip().lower(),
        feishu_allowed_users=_csv("FEISHU_ALLOWED_USERS"),
        feishu_admin_users=_csv("FEISHU_ADMIN_USERS"),
        feishu_allow_all=_bool("FEISHU_ALLOW_ALL", False),
    )
    if cfg.engine_mode not in ("mock", "mail_bridge", "official"):
        cfg.engine_mode = "mock"
    return cfg
