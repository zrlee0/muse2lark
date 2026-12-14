"""Feishu-side scheduled tasks: parse /schedule args and compute next runs.

Times are Asia/Shanghai (the owner's timezone). Supported forms:
  daily 09:00 <prompt>          / 每天 9:00 <prompt> / 每天9点 <prompt>
  weekly mon 09:00 <prompt>     / 每周一 9:00 <prompt>
  once 2026-12-08 09:00 <prompt>
  every 2h <prompt>             / 每2小时 <prompt> / 每30分钟 <prompt>
  list | del <id> | pause <id> | resume <id> | run <id>
"""
from __future__ import annotations

import re
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

TZ = ZoneInfo("Asia/Shanghai")

USAGE = (
    "用法：\n"
    "/schedule daily 09:00 <任务内容>（每天）\n"
    "/schedule weekly mon 09:00 <任务内容>（每周，mon/tue/wed/thu/fri/sat/sun）\n"
    "/schedule once 2026-12-08 09:00 <任务内容>（一次性）\n"
    "/schedule every 2h <任务内容>（每 2 小时；也支持 30m）\n"
    "/schedule cron 0 9 * * 1-5 <任务内容>（cron 五段表达式）\n"
    "/schedule trigger <关键词> <任务内容>（本群消息含关键词时触发）\n"
    "任务内容末尾可加：--workday（仅工作日）--silent（静默，异常才报）"
    "--until-done --deadline 2026-12-20 --retry-every 1d（直到完成）"
    "--notify（完成时通知）--follow-active（落最近活跃话题）"
    "--new-topic（新开话题）--top-level（落主流程）"
    "--on-message-from <open_id>（该用户发言时触发，配 trigger 用）\n"
    "/schedule list｜del <id>｜pause <id>｜resume <id>｜run <id>｜done <id>｜update <id> <新规格>\n"
    "中文写法也行：/schedule 每天9点 总结昨天进展"
)

_WEEKDAYS = {
    "mon": 0, "tue": 1, "wed": 2, "thu": 3, "fri": 4, "sat": 5, "sun": 6,
    "一": 0, "二": 1, "三": 2, "四": 3, "五": 4, "六": 5, "日": 6, "天": 6,
}
_TIME_RE = re.compile(r"(\d{1,2})\s*[:：点]\s*(\d{1,2}|半)?\s*分?")
_DATE_RE = re.compile(r"(\d{4})-(\d{1,2})-(\d{1,2})")


def _parse_hhmm(text: str) -> tuple[str, str] | None:
    """Returns (hhmm, rest) if text starts with a time."""
    m = _TIME_RE.match(text.strip())
    if not m:
        return None
    hh = int(m.group(1))
    mm = 30 if m.group(2) == "半" else int(m.group(2) or 0)
    if hh > 23 or mm > 59:
        return None
    return f"{hh:02d}:{mm:02d}", text.strip()[m.end():].strip()


def parse_schedule_args(raw: str) -> dict:
    """Parse the text after /schedule. Returns {action, ...} or {error}."""
    text = (raw or "").strip()
    if not text:
        return {"error": USAGE}
    low = text.lower()
    for action in ("list", "del", "delete", "pause", "resume", "run", "done"):
        if low == action or low.startswith(action + " "):
            arg = text[len(action):].strip()
            if action == "delete":
                action = "del"
            if action != "list" and not arg:
                return {"error": f"用法：/schedule {action} <id>（/schedule list 查看 id）"}
            return {"action": action, "id": arg}
    if text in ("列表",):
        return {"action": "list"}
    # update: update <id> <new spec> — re-parse the spec as a create.
    m = re.match(r"update\s+(\S+)\s+(.*)", text, re.I | re.S)
    if m:
        spec = parse_schedule_args(m.group(2).strip())
        if spec.get("error") or spec.get("action") != "create":
            return {"error": "用法：/schedule update <id> <新规格>，新规格同创建写法"
                             "（如 daily 10:00 新任务内容）。"}
        spec["action"] = "update"
        spec["id"] = m.group(1)
        return spec

    # interval: every 2h / every 30m / 每2小时 / 每30分钟
    m = re.match(r"(?:every|每)\s*(\d+)\s*(h|m|小时|分钟|分)\s*(.*)", text, re.I | re.S)
    if m:
        n, unit, prompt = int(m.group(1)), m.group(2).lower(), m.group(3).strip()
        sec = n * 3600 if unit in ("h", "小时") else n * 60
        if sec < 300:
            return {"error": "间隔至少 5 分钟。"}
        if not prompt:
            return {"error": "缺少任务内容。" + "\n" + USAGE}
        return {"action": "create", "kind": "interval", "interval_sec": sec,
                "prompt": prompt}

    # daily: daily 09:00 / 每天 9:00 / 每天9点
    m = re.match(r"(?:daily|每天)\s*(.*)", text, re.I | re.S)
    if m:
        parsed = _parse_hhmm(m.group(1))
        if not parsed or not parsed[1]:
            return {"error": "用法：/schedule daily 09:00 <任务内容>"}
        return {"action": "create", "kind": "daily", "time_hhmm": parsed[0],
                "prompt": parsed[1]}

    # weekly: weekly mon 09:00 / 每周一 9:00
    m = re.match(r"(?:weekly|每周)\s*([a-z]{3}|[一二三四五六日天])\s*(.*)", text, re.I | re.S)
    if m:
        wd = _WEEKDAYS.get(m.group(1).lower())
        parsed = _parse_hhmm(m.group(2))
        if wd is None or not parsed or not parsed[1]:
            return {"error": "用法：/schedule weekly mon 09:00 <任务内容>"}
        return {"action": "create", "kind": "weekly", "weekday": wd,
                "time_hhmm": parsed[0], "prompt": parsed[1]}

    # once: once 2026-12-08 09:00 / 2026-12-08 09:00
    m = re.match(r"(?:once\s*)?(\d{4}-\d{1,2}-\d{1,2})\s+(.*)", text, re.I | re.S)
    if m:
        parsed = _parse_hhmm(m.group(2))
        if not parsed or not parsed[1]:
            return {"error": "用法：/schedule once 2026-12-08 09:00 <任务内容>"}
        return {"action": "create", "kind": "once", "date": m.group(1),
                "time_hhmm": parsed[0], "prompt": parsed[1]}

    # trigger: trigger <keyword> <prompt> / 触发 <关键词> <prompt>
    m = re.match(r"(?:trigger|触发)\s+(\S+)\s+(.*)", text, re.I | re.S)
    if m:
        keyword, prompt = m.group(1).strip(), m.group(2).strip()
        if not prompt:
            return {"error": "用法：/schedule trigger <关键词> <任务内容>"}
        if len(keyword) > 40:
            return {"error": "触发关键词太长（最多 40 字）。"}
        return {"action": "create", "kind": "trigger",
                "trigger_keyword": keyword, "prompt": prompt}

    # cron: cron 0 9 * * 1-5 <prompt>  (5 fields: min hour dom mon dow)
    m = re.match(r"cron\s+(\S+\s+\S+\s+\S+\s+\S+\s+\S+)\s+(.*)", text, re.I | re.S)
    if m:
        expr, prompt = m.group(1), m.group(2).strip()
        if parse_cron(expr) is None:
            return {"error": "cron 表达式无效（5 段：分 时 日 月 周，支持 *、*/n、a-b、a,b）。"}
        if not prompt:
            return {"error": "缺少任务内容。\n" + USAGE}
        return {"action": "create", "kind": "cron", "cron_expr": expr, "prompt": prompt}

    return {"error": USAGE}


def _cron_field(field: str, lo: int, hi: int) -> set[int] | None:
    out: set[int] = set()
    for part in field.split(","):
        part = part.strip()
        if not part:
            return None
        step = 1
        if "/" in part:
            part, step_s = part.split("/", 1)
            if not step_s.isdigit() or int(step_s) < 1:
                return None
            step = int(step_s)
        if part == "*":
            rng = range(lo, hi + 1)
        elif "-" in part:
            a, b = part.split("-", 1)
            if not (a.isdigit() and b.isdigit()):
                return None
            rng = range(int(a), int(b) + 1)
        elif part.isdigit():
            rng = range(int(part), int(part) + 1)
        else:
            return None
        for v in rng:
            if lo <= v <= hi and (v - lo) % step == 0:
                out.add(v)
    return out or None


def parse_cron(expr: str) -> tuple[set[int], ...] | None:
    parts = expr.split()
    if len(parts) != 5:
        return None
    fields = [_cron_field(parts[0], 0, 59), _cron_field(parts[1], 0, 23),
              _cron_field(parts[2], 1, 31), _cron_field(parts[3], 1, 12),
              _cron_field(parts[4], 0, 7)]
    if any(f is None for f in fields):
        return None
    dow = {0 if d == 7 else d for d in fields[4]}  # cron dow: 0/7 = Sunday
    return (fields[0], fields[1], fields[2], fields[3], dow)


def cron_next(expr: str, now: float) -> float:
    parsed = parse_cron(expr)
    if parsed is None:
        return 0.0
    mins, hours, doms, months, dows = parsed
    dt = datetime.fromtimestamp(now, TZ).replace(second=0, microsecond=0) + timedelta(minutes=1)
    for _ in range(60 * 24 * 366):  # at most a year of minutes
        cron_dow = (dt.weekday() + 1) % 7
        if (dt.minute in mins and dt.hour in hours and dt.day in doms
                and dt.month in months and cron_dow in dows):
            return dt.timestamp()
        dt += timedelta(minutes=1)
    return 0.0


def parse_schedule_flags(prompt: str) -> tuple[str, dict]:
    """Strip trailing flags from a create prompt: --silent --workday
    --until-done --deadline <YYYY-MM-DD|Nd> --retry-every <Nh|Nm|Nd>."""
    flags: dict = {}
    text = prompt
    m = re.search(r"--deadline\s+(\d{4}-\d{1,2}-\d{1,2}|\d+d)\b", text)
    if m:
        val = m.group(1)
        if val.endswith("d"):
            flags["deadline_at"] = time.time() + int(val[:-1]) * 86400
        else:
            dm = _DATE_RE.match(val)
            flags["deadline_at"] = datetime(
                int(dm.group(1)), int(dm.group(2)), int(dm.group(3)),
                23, 59, tzinfo=TZ).timestamp()
        text = text.replace(m.group(0), " ")
    m = re.search(r"--retry-every\s+(\d+)\s*([hmd])\b", text)
    if m:
        flags["retry_every_s"] = int(m.group(1)) * {"h": 3600, "m": 60, "d": 86400}[m.group(2)]
        text = text.replace(m.group(0), " ")
    for flag, key, val in (("--silent", "silent", 1), ("--workday", "calendar", "workday"),
                           ("--until-done", "until_done", 1),
                           ("--notify", "notify", 1),
                           ("--follow-active", "target_mode", "follow-active"),
                           ("--new-topic", "target_mode", "new-topic"),
                           ("--top-level", "target_mode", "top-level")):
        if flag in text:
            flags[key] = val
            text = text.replace(flag, " ")
    m = re.search(r"--on-message-from\s+(\S+)", text)
    if m:
        flags["trigger_from"] = m.group(1)
        text = text.replace(m.group(0), " ")
    return re.sub(r"\s+", " ", text).strip(), flags


def _at(hhmm: str, base: datetime) -> datetime:
    hh, mm = (int(x) for x in hhmm.split(":"))
    return base.replace(hour=hh, minute=mm, second=0, microsecond=0)


def compute_next_run(sched: dict, now: float | None = None) -> float:
    """Next run epoch for a schedule dict; 0 means never (past once)."""
    now = time.time() if now is None else now
    kind = sched.get("kind", "daily")
    if kind == "interval":
        return now + int(sched.get("interval_sec") or 3600)
    dt_now = datetime.fromtimestamp(now, TZ)
    if kind == "daily":
        cand = _at(sched["time_hhmm"], dt_now)
        if cand.timestamp() <= now:
            cand += timedelta(days=1)
        return cand.timestamp()
    if kind == "weekly":
        cand = _at(sched["time_hhmm"], dt_now)
        delta = (int(sched["weekday"]) - dt_now.weekday()) % 7
        cand += timedelta(days=delta)
        if cand.timestamp() <= now:
            cand += timedelta(days=7)
        return cand.timestamp()
    if kind == "cron":
        return cron_next(sched.get("cron_expr", ""), now)
    if kind == "once":
        dm = _DATE_RE.match(sched.get("date", ""))
        if not dm:
            return 0.0
        base = datetime(int(dm.group(1)), int(dm.group(2)), int(dm.group(3)),
                        tzinfo=TZ)
        cand = _at(sched["time_hhmm"], base)
        return cand.timestamp() if cand.timestamp() > now else 0.0
    return 0.0


def describe(sched: dict) -> str:
    kind = sched.get("kind", "")
    if kind == "daily":
        when = f"每天 {sched.get('time_hhmm')}"
    elif kind == "weekly":
        names = ["周一", "周二", "周三", "周四", "周五", "周六", "周日"]
        when = f"每{names[int(sched.get('weekday', 0))]} {sched.get('time_hhmm')}"
    elif kind == "interval":
        sec = int(sched.get("interval_sec") or 0)
        when = f"每 {sec // 3600} 小时" if sec % 3600 == 0 else f"每 {sec // 60} 分钟"
    elif kind == "once":
        ts = sched.get("next_run_at") or sched.get("last_run_at") or 0
        when = ("一次性 " + datetime.fromtimestamp(ts, TZ).strftime("%Y-%m-%d %H:%M")
                if ts else "一次性（已过期）")
    elif kind == "cron":
        when = f"cron {sched.get('cron_expr', '')}"
    elif kind == "trigger":
        bits = []
        if sched.get("trigger_keyword"):
            bits.append(f"关键词「{sched['trigger_keyword']}」")
        if sched.get("trigger_from"):
            bits.append(f"用户 {sched['trigger_from'][:16]}…发言")
        when = ("、".join(bits) or "消息") + "触发"
    else:
        when = kind
    extras = []
    if sched.get("calendar") == "workday":
        extras.append("仅工作日")
    if sched.get("silent"):
        extras.append("静默")
    if sched.get("until_done"):
        extras.append("直到完成")
    if sched.get("notify"):
        extras.append("完成通知")
    if sched.get("target_mode"):
        extras.append({"follow-active": "落最近话题", "new-topic": "新开话题",
                       "top-level": "落主流程"}.get(sched["target_mode"],
                                                     sched["target_mode"]))
    if extras:
        when += "（" + "、".join(extras) + "）"
    nxt = sched.get("next_run_at") or 0
    nxt_s = (datetime.fromtimestamp(nxt, TZ).strftime("%m-%d %H:%M")
             if nxt else "—")
    state = "启用" if sched.get("enabled") else "已暂停"
    return (f"{sched.get('id')}｜{when}｜下次 {nxt_s}｜{state}｜"
            f"{(sched.get('prompt') or '')[:40]}")
