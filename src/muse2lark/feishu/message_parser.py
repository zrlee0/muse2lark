"""Parse Feishu im.message.receive_v1 events (text/post/image/media/audio/file).

Trigger rules:
- p2p: always (subject to allowlist, checked by caller)
- group: explicit @Bot, reply to Bot message, or active-topic follow-up.
  @_all never counts as @Bot.
Unsupported types get a friendly reply instead of being silently dropped.
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, field

SUPPORTED = {"text", "post", "image", "media", "audio", "file", "merge_forward",
             "slash_command"}


@dataclass
class ParsedMessage:
    bot_id: str = ""
    message_id: str = ""
    chat_id: str = ""
    chat_type: str = ""          # p2p | group
    sender_open_id: str = ""
    sender_union_id: str = ""
    sender_type: str = ""
    msg_type: str = ""
    text: str = ""
    parent_id: str = ""
    root_id: str = ""
    mentions_bot: bool = False
    mentions_all: bool = False
    mentions: list[str] = field(default_factory=list)  # mentioned user open_ids
    attachments: list[dict] = field(default_factory=list)  # {kind, file_key, name}
    supported: bool = True
    create_time_ms: int = 0        # Feishu message create_time (epoch ms)
    needs_fetch: bool = False      # merge_forward: content lives behind Get Message

    @property
    def anchor_id(self) -> str:
        if self.chat_type == "p2p":
            return self.sender_open_id or self.chat_id
        # Group: a Feishu topic is a session. In-topic replies carry
        # root_id (the topic root); a fresh top-level message starts a
        # new topic anchored at its own message_id (replies in that
        # topic carry root_id == this message_id). Falling back to
        # chat_id here merged every topic into one session, so a new
        # topic's first message steered into another topic's running
        # turn (2026-12-07). Quote-replies anchor at the replied-to
        # message; replies to bot cards are re-resolved to the card's
        # session by the caller via cards.message_id.
        return self.root_id or self.parent_id or self.message_id or self.chat_id

    @property
    def session_key(self) -> str:
        return f"{self.bot_id}:{self.chat_id}:{self.anchor_id}"


def _parse_post(content: dict) -> tuple[str, list[dict]]:
    texts, atts = [], []
    title = content.get("title", "")
    if title:
        texts.append(title)
    for row in content.get("content", []) or []:
        for node in row or []:
            tag = node.get("tag")
            if tag == "text":
                texts.append(node.get("text", ""))
            elif tag == "a":
                texts.append(node.get("text", ""))
            elif tag == "img":
                atts.append({"kind": "image", "file_key": node.get("image_key", ""), "name": "image"})
            elif tag == "media":
                atts.append({"kind": "video", "file_key": node.get("file_key", ""), "name": "video"})
    return "\n".join(t for t in texts if t), atts


def render_merge_forward(items: list[dict], bot_open_id: str = "") -> str:
    """Render Get-Message items of a merged forward as a transcript.

    Sub-messages carry upper_message_id; media inside a merged forward
    cannot be downloaded (Feishu 234043), so they become text markers.
    """
    subs = [it for it in items if it.get("upper_message_id")]
    if not subs:
        subs = items[1:] if len(items) > 1 else items
    labels: dict[str, str] = {}
    lines = []
    for it in subs[:50]:
        sender = it.get("sender") or {}
        sid = sender.get("id", "")
        if sender.get("sender_type") == "app" or (bot_open_id and sid == bot_open_id):
            who = "Muse"
        else:
            if sid not in labels:
                labels[sid] = f"参与者{len(labels) + 1}"
            who = labels[sid]
        lines.append(f"{who}：{_render_sub_message(it)}")
    header = f"[合并转发，共 {len(subs)} 条消息]"
    if len(subs) > 50:
        header += "（仅展开前 50 条）"
    body = "\n".join(lines)
    if len(body) > 6000:
        body = body[:6000] + "\n…（转发内容过长，已截断）"
    return header + "\n" + body


def _render_sub_message(it: dict) -> str:
    mtype = it.get("msg_type", "")
    raw = (it.get("body") or {}).get("content", "")
    try:
        content = json.loads(raw) if raw else {}
    except (ValueError, TypeError):
        content = {}
    if mtype == "text":
        text = content.get("text", "")
        for m in it.get("mentions") or []:
            if m.get("key") and m.get("name"):
                text = text.replace(m["key"], "@" + m["name"])
        return re.sub(r"@_user_\d+\s*", "", text).strip() or "[空消息]"
    if mtype == "post":
        text, _ = _parse_post(content)
        return text.strip() or "[富文本]"
    if mtype == "image":
        return "[图片]"
    if mtype == "file":
        return f"[文件：{content.get('file_name', 'file')}]"
    if mtype == "audio":
        return "[语音]"
    if mtype == "media":
        return "[视频]"
    if mtype == "merge_forward":
        return "[合并转发]"
    if mtype == "interactive":
        return "[卡片]"
    return f"[{mtype or '消息'}]"


def parse_event(event: dict, bot_id: str, bot_open_id: str = "") -> ParsedMessage:
    msg = event.get("message", {}) or {}
    sender = event.get("sender", {}) or {}
    sid = sender.get("sender_id", {}) or {}
    p = ParsedMessage(
        bot_id=bot_id,
        message_id=msg.get("message_id", ""),
        chat_id=msg.get("chat_id", ""),
        chat_type=msg.get("chat_type", ""),
        sender_open_id=sid.get("open_id", ""),
        sender_union_id=sid.get("union_id", ""),
        sender_type=sender.get("sender_type", ""),
        msg_type=msg.get("message_type", ""),
        parent_id=msg.get("parent_id", "") or "",
        root_id=msg.get("root_id", "") or "",
    )
    try:
        p.create_time_ms = int(msg.get("create_time") or 0)
    except (TypeError, ValueError):
        p.create_time_ms = 0
    mentions = msg.get("mentions", []) or []
    for m in mentions:
        key = m.get("key", "")
        mid = (m.get("id", {}) or {}).get("open_id", "")
        if key == "@_all":
            p.mentions_all = True
        if bot_open_id and mid == bot_open_id:
            p.mentions_bot = True
        elif mid:
            p.mentions.append(mid)
    try:
        content = json.loads(msg.get("content", "") or "{}")
    except (ValueError, TypeError):
        content = {}
    if p.msg_type == "slash_command" or content.get("command"):
        # Native Feishu slash-command panel (application:app_slash_command):
        # map onto the same text-command pipeline.
        command = str(content.get("command") or "").strip().lstrip("/")
        args = str(content.get("args") or content.get("text") or "").strip()
        p.text = ("/" + command + (" " + args if args else "")).strip()
        p.supported = True
    elif p.msg_type == "text":
        p.text = content.get("text", "")
    elif p.msg_type == "post":
        p.text, p.attachments = _parse_post(content)
    elif p.msg_type == "image":
        p.attachments.append({"kind": "image", "file_key": content.get("image_key", ""), "name": "image"})
    elif p.msg_type == "media":
        p.attachments.append({"kind": "video", "file_key": content.get("file_key", ""), "name": "video"})
    elif p.msg_type == "audio":
        p.attachments.append({"kind": "audio", "file_key": content.get("file_key", ""), "name": "audio.opus"})
    elif p.msg_type == "file":
        p.attachments.append({"kind": "file", "file_key": content.get("file_key", ""),
                              "name": content.get("file_name", "file")})
    elif p.msg_type == "merge_forward":
        # The event carries only a placeholder; sub-messages come from
        # GET /im/v1/messages/{id} (needs im:message:readonly).
        p.needs_fetch = True
    else:
        p.supported = p.msg_type in SUPPORTED
    # Strip @Bot placeholders like @_user_1
    p.text = re.sub(r"@_user_\d+\s*", "", p.text).strip()
    return p


def should_trigger(p: ParsedMessage, *, topic_is_active: bool = False,
                   topic_follow_without_at: bool = True,
                   parent_is_bot_message: bool = False,
                   mention_mode: str = "") -> bool:
    """mention_mode (per-chat, botmux parity): always|topic|never|ambient.
    Empty keeps the legacy behavior (bot topic_follow_without_at)."""
    if p.sender_type == "app":
        return False
    if p.chat_type == "p2p":
        return True
    if mention_mode == "never":
        return True
    if mention_mode == "ambient":
        return not p.mentions_all
    if p.mentions_bot or parent_is_bot_message:
        return True
    if mention_mode == "always":
        return False
    # "topic" or legacy: follow active topics without @
    if topic_is_active and topic_follow_without_at and p.root_id:
        return True
    return False


UNSUPPORTED_REPLY = "这个消息类型我暂时处理不了（支持文本、富文本、图片、视频、语音和文件），换一种发法试试。"
