"""Slash-command parsing and authorization.

Admin commands (/engine, /quota, /allow) are ALWAYS fail-closed:
an empty admin list rejects every admin command.
Trigger permission: allow_all OR user in allowed_users. With neither,
nobody triggers (owner-only default for a personal-agent bridge).
"""
from __future__ import annotations

import re
from dataclasses import dataclass

ADMIN_COMMANDS = {"engine", "account", "quota", "allow", "schedule",
                  "mention-mode", "reply-mode", "role", "webhook", "preset",
                  # v16 admin surface (botmux remainder)
                  "grant", "revoke", "botconfig", "cot", "context-sharing",
                  "tabs", "chat", "assistant", "workflow", "watch-comment",
                  "whiteboard", "top-notice", "group", "setup", "upgrade",
                  "clone", "lang", "suspend", "unsuspend", "reindex",
                  "observe", "relay", "history", "commands"}
CONTROL_COMMANDS = {"stop", "status", "help", "sessions", "search", "insight",
                    "dashboard", "rename", "mention-mode", "reply-mode", "role",
                    "close", "resume", "retry", "webhook", "dismiss", "card",
                    "board", "preset",
                    # v16: bypass the generation queue
                    "forklist", "rewind", "compact", "memory", "tag", "topics",
                    "cot", "lang", "suspend", "unsuspend", "grant", "revoke",
                    "botconfig", "context-sharing", "workflow", "observe",
                    "reindex", "assistant", "chat", "tabs", "whiteboard",
                    "top-notice", "watch-comment", "setup", "upgrade",
                    "clone", "login", "logout", "history", "commands",
                    "t", "th", "tw", "relay", "group"}
ASPECT_RATIOS = {"1:1", "16:9", "9:16", "4:3", "3:4"}
DURATIONS = {5, 6, 8, 10}
MODES = {"auto", "chat", "image", "video"}


@dataclass
class Command:
    name: str = ""            # '' = plain message
    text: str = ""            # payload text (for /chat /img /vid or plain)
    mode: str = ""            # forced mode override
    aspect_ratio: str = ""
    duration: int = 0
    args: tuple[str, ...] = ()

    @property
    def is_admin(self) -> bool:
        return self.name in ADMIN_COMMANDS

    @property
    def is_control(self) -> bool:
        return self.name in CONTROL_COMMANDS


def parse_command(raw: str) -> Command:
    text = (raw or "").strip()
    if not text.startswith("/"):
        return Command(text=text)
    m = re.match(r"/([\w-]+)\s*(.*)", text, re.S)
    if not m:
        return Command(text=text)
    name, rest = m.group(1).lower(), m.group(2).strip()
    if name == "reset":
        name = "new"
    if name == "chat":
        return Command(name="chat", text=rest, mode="chat")
    if name in ("img", "vid"):
        mode = "image" if name == "img" else "video"
        ar, dur = "", 0
        rest2 = rest
        for flag in re.finditer(r"--(ar|dur)\s+(\S+)", rest):
            if flag.group(1) == "ar" and flag.group(2) in ASPECT_RATIOS:
                ar = flag.group(2)
            if flag.group(1) == "dur":
                try:
                    d = int(flag.group(2))
                    if d in DURATIONS:
                        dur = d
                except ValueError:
                    pass
        rest2 = re.sub(r"--(ar|dur)\s+\S+", "", rest).strip()
        return Command(name=name, text=rest2, mode=mode, aspect_ratio=ar, duration=dur)
    if name == "mode":
        arg = rest.split()[0].lower() if rest.split() else ""
        return Command(name="mode", args=(arg,) if arg in MODES else ())
    if name == "ar":
        arg = rest.split()[0] if rest.split() else ""
        return Command(name="ar", aspect_ratio=arg if arg in ASPECT_RATIOS else "")
    if name == "dur":
        try:
            d = int(rest.split()[0]) if rest.split() else 0
        except ValueError:
            d = 0
        return Command(name="dur", duration=d if d in DURATIONS else 0)
    if name in ("help", "new", "stop", "status", "quota", "summary"):
        return Command(name=name)
    if name in ("engine", "account", "allow"):
        return Command(name=name, args=tuple(rest.split()))
    if name == "schedule":
        return Command(name="schedule", text=rest)
    if name in ("close", "sessions", "retry", "insight"):
        return Command(name=name)
    if name in ("rename", "search", "quote", "fork", "queue", "resume",
                "dashboard", "mention-mode", "reply-mode", "role", "webhook",
                "btw", "preset",
                # v16 commands all carry their payload as text
                "dismiss", "card", "board", "cot", "lang", "grant", "revoke",
                "botconfig", "context-sharing", "workflow", "memory", "tag",
                "topics", "reindex", "observe", "assistant", "chat", "tabs",
                "whiteboard", "top-notice", "watch-comment", "setup",
                "upgrade", "clone", "login", "logout", "history", "commands",
                "t", "th", "tw", "relay", "group", "forklist", "rewind",
                "compact", "suspend", "unsuspend"):
        return Command(name=name, text=rest)
    return Command(name="unknown", text=rest)


def can_trigger(bot: dict, user_open_id: str, union_id: str = "") -> bool:
    if bot.get("allow_all"):
        return True
    allowed = set(bot.get("allowed_users") or [])
    admins = set(bot.get("admin_users") or [])
    return user_open_id in allowed or user_open_id in admins or (bool(union_id) and union_id in allowed)


def is_admin(bot: dict, user_open_id: str) -> bool:
    admins = set(bot.get("admin_users") or [])
    return bool(admins) and user_open_id in admins  # empty list => nobody (fail-closed)


def authorize(cmd: Command, bot: dict, user_open_id: str, union_id: str = "") -> tuple[bool, str]:
    if not can_trigger(bot, user_open_id, union_id):
        return False, "你不在本机器人的可用名单内。"
    if cmd.is_admin and not is_admin(bot, user_open_id):
        return False, "该命令仅管理员可用（管理员名单为空时默认拒绝所有管理命令）。"
    return True, ""


HELP_TEXT = """可用命令：
/help 指令说明
/new 新话题（清空当前会话）
/stop 停止当前回合
/status 查看连接状态/任务/上下文
/sessions 列出所有会话状态
/close 关闭当前会话（可恢复）｜/resume 恢复已关闭会话
/rename <标题> 给当前会话起名
/retry 重试最近失败的一轮
/queue <消息> 排队成独立一轮（不插话）
/fork <任务> 带着当前上下文开新话题做这件事
/btw <问题> 插问一句（独立小会话回答，不打扰当前话题上下文）
/quote 引用另一个话题的内容进当前会话
/card 重发上一轮结果卡
/board 管家看板（需要你/运行中/失败汇总）
/dismiss 解除「需要你」标记并停止当前回合
/preset save|list|apply|del <名> 群预设（角色+@策略+回复模式一键切换）
/search <词> 搜索历史对话
/insight 本会话数据洞察
/dashboard 看板总览（会话/定时/统计）
/summary 话题小结（结论+待办）
/schedule daily 09:00 <内容> 定时任务（list/del/pause/resume/run/done，支持 cron/--workday/--silent/--until-done；trigger <关键词> <内容> 关键词触发）
/mode auto|chat|image|video 设置默认模式
/ar 1:1|16:9|9:16|4:3|3:4 设置画幅
/dur 5|6|8|10 设置视频时长
/chat <文本> 纯文本对话
/img [--ar 比例] <提示词> 生图
/vid [--ar 比例] [--dur 秒] <提示词> 生视频
管理员：/engine、/quota、/allow、/mention-mode、/reply-mode、/role、/webhook
— v16 新增 —
/cot on|off 思维步骤显示开关｜/card on|off|pin 卡片模式
/forklist 查看本会话的分身｜/fork --create <任务> 建群分身
/rewind 回退到之前的提问（undo 可恢复）｜/compact 立即压缩上下文
/memory list|clear 长期记忆｜/tag add|del|list 标签｜/topics 话题索引
/t <标题> | <任务> 新话题派活（/th 带上下文，/tw 完成通知）
/board add <标题>|<详情> 决策条目（set/done/del/attach/pending/history）
/suspend 暂停会话｜/unsuspend 恢复
管理员：/grant 临时授权、/botconfig 机器人配置、/context-sharing 群背景、
/workflow 工作流、/setup check 权限自检、/observe 运行快照、/clone 克隆机器人、
/upgrade 升级、/group 建群、/chat rename|manager、/assistant claim 群归属、
/tabs 群标签页、/whiteboard 白板、/top-notice 群公告、/watch-comment 文档评论监听、
/history <n> 拉群历史、/login|/logout 用户授权、/lang zh|en 语言"""

HELP_TEXT_EN = """Commands:
/help this help
/new new topic (clear session)
/stop stop current turn
/status connection / task / context status
/sessions list sessions
/close close session (recoverable) | /resume restore
/rename <title> name this session
/retry retry last failed turn
/queue <msg> queue as its own turn (no steering)
/fork <task> branch with current context
/btw <q> side question (isolated, does not pollute context)
/quote pull another topic into this session
/card resend last result card | /card on|off|pin card mode
/board owner board + decision entries (add/set/done/del/attach/pending/history)
/dismiss clear "needs you" and stop turn (all/dissolve: admin)
/preset save|list|apply|del <name> chat presets (export/import: admin API)
/search <kw> search history (tag:<tag> filters by tag)
/insight session insight
/dashboard overview|sessions|schedules|stats|groups|settings
/summary topic summary
/schedule daily 09:00 <task> (list/del/pause/resume/run/done/update; cron, --workday/--silent/--until-done/--notify/--follow-active/--new-topic/--top-level; trigger <kw> <task>; --on-message-from <open_id>)
/cot on|off show/hide thinking steps
/forklist list branches of this session
/rewind roll back to an earlier question (undo restores)
/compact compress context now
/memory list|clear long-term memory notes
/tag add|del|list [tag] session tags | /topics topic index
/t <title> | <task> new-topic task (/th with context, /tw notify on done)
/suspend pause session | /unsuspend resume
/mode auto|chat|image|video | /ar ratio | /dur seconds
/chat <text> | /img <prompt> | /vid <prompt>
Admin: /engine /quota /allow /mention-mode /reply-mode /role /webhook
/grant /revoke temp access, /botconfig bot config, /context-sharing group background,
/workflow DAG workflows, /setup check scope self-test, /observe runtime snapshot,
/clone clone bot, /upgrade self-upgrade, /group create group,
/chat rename|manager, /assistant claim|owner|release,
/tabs chat tabs, /whiteboard, /top-notice announcement,
/watch-comment doc comment watch, /history <n>, /login /logout, /lang zh|en"""


def help_text(lang: str = "") -> str:
    return HELP_TEXT_EN if (lang or "").lower().startswith("en") else HELP_TEXT


STRINGS = {
    "unknown_command": {"zh": "不认识这个命令，发 /help 看看。",
                        "en": "Unknown command. Send /help."},
    "not_allowed": {"zh": "你不在本机器人的可用名单内。",
                    "en": "You are not on this bot's allowlist."},
    "admin_only": {"zh": "该命令仅管理员可用（管理员名单为空时默认拒绝所有管理命令）。",
                   "en": "Admin-only command (empty admin list rejects all admin commands)."},
    "suspended": {"zh": "会话已暂停，发 /unsuspend 恢复后再派活。",
                  "en": "Session is suspended. Send /unsuspend to resume."},
    "new_done": {"zh": "已开启新话题，历史已清空。",
                 "en": "New topic started; history cleared."},
}


def t(key: str, lang: str = "") -> str:
    entry = STRINGS.get(key) or {}
    code = "en" if (lang or "").lower().startswith("en") else "zh"
    return entry.get(code) or entry.get("zh") or key
