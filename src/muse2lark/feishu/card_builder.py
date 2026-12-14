"""Feishu Schema 2.0 card builder with hard byte budgets.

Body markdown <= 24 KiB; whole card JSON <= 28 KiB (Feishu hard limit ~30 KiB).
Over-budget bodies are truncated at a newline boundary and flagged for .md spill.
"""
from __future__ import annotations

import json

BODY_BUDGET = 24 * 1024
CARD_BUDGET = 28 * 1024

_COLORS = {"yellow": "yellow", "green": "green", "orange": "orange",
           "red": "red", "blue": "blue", "grey": "grey"}


def _truncate_bytes(text: str, budget: int) -> tuple[str, bool]:
    raw = text.encode("utf-8")
    if len(raw) <= budget:
        return text, False
    cut = raw[:budget]
    # back off to a newline, then to a valid UTF-8 boundary
    nl = cut.rfind(b"\n")
    if nl > budget * 0.5:
        cut = cut[:nl]
    text_out = cut.decode("utf-8", errors="ignore")
    return text_out, True


def format_duration(ms: float) -> str:
    """<1s -> ms, <60s -> s, else min; always one decimal."""
    ms = max(0.0, float(ms))
    if ms < 1000:
        return f"{ms:.1f}ms"
    if ms < 60_000:
        return f"{ms / 1000:.1f}s"
    return f"{ms / 60_000:.1f}min"


def timings_footer(timings: dict | None) -> str:
    if not timings:
        return ""
    if timings.get("answer_ms") is None and timings.get("elapsed_ms") is not None:
        parts = [f"已用时 {format_duration(timings['elapsed_ms'])}"]
        if timings.get("transit_ms"):
            parts.append(f"提问传输 {format_duration(timings['transit_ms'])}")
        return "⏱ " + " · ".join(parts)
    parts = []
    total = 0.0
    for key, label in (("transit_ms", "提问传输"), ("answer_ms", "回答生成"),
                       ("deliver_ms", "回复送达")):
        val = timings.get(key)
        # transit 0 means clock skew made it unmeasurable; omit rather
        # than print a fake 0.0ms.
        if val is None or (key == "transit_ms" and float(val) < 1):
            continue
        total += float(val)
        parts.append(f"{label} {format_duration(val)}")
    if not parts:
        return ""
    parts.append(f"总耗时 {format_duration(total)}")
    return "⏱ " + " · ".join(parts)


_STEP_ICONS = {"done": "✅", "doing": "⏳", "todo": "⬜", "failed": "❌"}


def steps_md(steps: list[dict] | None) -> str:
    """Render a task-progress checklist (botmux-style task elements)."""
    if not steps:
        return ""
    lines = ["**进度**"]
    for s in steps[:12]:
        label = str(s.get("label", ""))[:60]
        if not label:
            continue
        lines.append(f"{_STEP_ICONS.get(s.get('status', 'todo'), '⬜')} {label}")
    return "\n".join(lines) if len(lines) > 1 else ""


def usage_footer(usage: dict | None) -> str:
    """Engine + session-context line (botmux-style usage footer)."""
    if not usage:
        return ""
    parts = []
    if usage.get("engine"):
        # User-facing bot identity (2026-12-07 naming: this bridge is
        # "muse2lark"; the botmux+Muse bot is "claude").
        display = {"mail_bridge": "muse2lark"}.get(usage["engine"], usage["engine"])
        parts.append(f"引擎 {display}")
    pct = usage.get("context_pct")
    if pct is not None:
        pct = max(0, min(100, int(pct)))
        entries = usage.get("context_entries")
        cap = usage.get("context_cap")
        detail = f"（{entries}/{cap} 条）" if entries is not None and cap else ""
        summ = " · 旧对话已摘要" if usage.get("summary_active") else ""
        warn = " ⚠️建议开新话题" if pct >= 80 else ""
        parts.append(f"会话上下文 {pct}%{detail}{summ}{warn}")
    return "🧭 " + " · ".join(parts) if parts else ""


FOLD_THRESHOLD = 1500  # chars; longer bodies fold behind a panel


def build_card(*, title: str, body_md: str, color: str = "blue",
               buttons: list[dict] | None = None,
               streaming: bool = False, subtitle: str = "",
               footer_md: str = "", image_key: str = "",
               image_keys: list[str] | None = None) -> tuple[dict, bool]:
    """Returns (card_dict, spilled). buttons: [{text, action, session_key, turn_id}]"""
    body, spilled = _truncate_bytes(body_md or "", BODY_BUDGET)
    if spilled:
        body += "\n\n…（内容过长，完整版已附 .md 文件）"
    elements: list[dict] = []
    keys = list(image_keys or ([image_key] if image_key else []))
    for key in keys[:4]:
        elements.append({"tag": "img", "img_key": key,
                         "alt": {"tag": "plain_text", "content": "图片"}})
    if body and len(body) > FOLD_THRESHOLD and not streaming:
        summary = body[:300].rstrip() + " …"
        elements.append({"tag": "markdown", "content": summary})
        elements.append({
            "tag": "collapsible_panel",
            "expanded": False,
            "header": {"title": {"tag": "plain_text", "content": "展开全文"}},
            "elements": [{"tag": "markdown", "content": body, "element_id": "md"}],
        })
    else:
        # element_id "md" is required: CardKit streaming updates target
        # /elements/md/content; without it every update fails 99992402.
        elements.append({"tag": "markdown", "content": body or "…",
                         "element_id": "md"})
    if buttons:
        # Schema 2.0 dropped the V1 "action" container; buttons live in
        # columns with callback behaviors. Max 2 per row: 3+ across
        # truncates button labels to "…" on mobile.
        def _column(b: dict) -> dict:
            return {
                "tag": "column",
                "width": "auto",
                "elements": [{
                    "tag": "button",
                    "text": {"tag": "plain_text", "content": b["text"]},
                    "type": b.get("type", "default"),
                    "behaviors": [{
                        "type": "callback",
                        "value": {"action": b["action"],
                                  "session_key": b.get("session_key", ""),
                                  "turn_id": b.get("turn_id", ""),
                                  **(b.get("value") or {})},
                    }],
                }],
            }
        for i in range(0, len(buttons), 2):
            elements.append({
                "tag": "column_set",
                "flex_mode": "none",
                "background_style": "default",
                "columns": [_column(b) for b in buttons[i:i + 2]],
            })
    if footer_md:
        elements.append({"tag": "hr"})
        elements.append({
            "tag": "div",
            "text": {"tag": "lark_md",
                     "content": f"<font color='grey'>{footer_md}</font>"},
            "text_size": "notation",
        })
    header = {
        "title": {"tag": "plain_text", "content": title},
        "template": _COLORS.get(color, "blue"),
    }
    if subtitle:
        header["subtitle"] = {"tag": "plain_text", "content": subtitle}
    card = {
        "schema": "2.0",
        "config": {**({"streaming_mode": True} if streaming else {}),
                   "update_multi": True},
        "header": header,
        "body": {"elements": elements},
    }
    # Final whole-card budget check: shrink body further if needed.
    serialized = json.dumps(card, ensure_ascii=False).encode("utf-8")
    if len(serialized) > CARD_BUDGET:
        over = len(serialized) - CARD_BUDGET
        new_budget = max(1024, len(body.encode("utf-8")) - over - 256)
        body, _ = _truncate_bytes(body, new_budget)
        card["body"]["elements"][0]["content"] = body
        spilled = True
    return card, spilled


def render_diff_md(diff: str) -> str:
    """Render a unified diff as a fenced block (botmux send --diff)."""
    diff = (diff or "").strip()
    if not diff:
        return ""
    if len(diff) > 6000:
        diff = diff[:6000] + "\n…（diff 过长已截断）"
    return "```diff\n" + diff.replace("```", "`` `") + "\n```"


def render_chart_md(chart: dict | None) -> str:
    """Render {title, data:[{label, value}]} as a Unicode bar chart."""
    if not chart or not isinstance(chart, dict):
        return ""
    data = chart.get("data") or []
    rows = []
    for item in data[:12]:
        if not isinstance(item, dict):
            continue
        try:
            value = float(item.get("value", 0))
        except (TypeError, ValueError):
            continue
        rows.append((str(item.get("label", ""))[:16], value))
    if not rows:
        return ""
    peak = max(abs(v) for _, v in rows) or 1.0
    lines = []
    title = str(chart.get("title") or "").strip()
    if title:
        lines.append(f"**📊 {title[:40]}**")
    for label, value in rows:
        bar = "█" * max(1, round(abs(value) / peak * 20)) if value else "·"
        shown = int(value) if value == int(value) else round(value, 2)
        lines.append(f"{label} {bar} {shown}")
    return "\n".join(lines)


def status_card(state: str, body_md: str = "", *, session_key: str = "",
                turn_id: str = "", question: str = "",
                timings: dict | None = None, steps: list[dict] | None = None,
                usage: dict | None = None,
                suggestions: list[str] | None = None,
                image_key: str = "",
                image_keys: list[str] | None = None,
                diff: str = "", chart: dict | None = None,
                layout: str = "") -> tuple[dict, bool]:
    titles = {
        "connecting": ("⏳ 正在处理", "yellow", True),
        "streaming": ("⏳ 生成中", "yellow", True),
        "stopping": ("⏳ 正在停止", "orange", True),
        "completed": ("✅ 已完成", "green", False),
        "stopped": ("⏹ 已取消", "orange", False),
        "failed": ("❌ 失败", "red", False),
        "queued": ("⏳ 排队中", "yellow", True),
    }
    title, color, streaming = titles.get(state, (state, "blue", False))
    if not body_md:
        body_md = {"connecting": "已收到你的问题，正在处理…",
                   "queued": "已收到，正在排队…",
                   "streaming": "正在生成回答…"}.get(state, "")
    buttons = []
    if state in ("connecting", "streaming", "queued"):
        buttons = [{"text": "⏹ 停止", "action": "stop",
                    "session_key": session_key, "turn_id": turn_id}]
    elif state in ("completed", "stopped", "failed"):
        buttons = [
            {"text": "🔁 重试", "action": "retry", "session_key": session_key, "turn_id": turn_id},
            {"text": "🆕 新话题", "action": "new_session", "session_key": session_key, "turn_id": turn_id},
            {"text": "👍 有用", "action": "feedback_good", "session_key": session_key, "turn_id": turn_id},
            {"text": "👎 没用", "action": "feedback_bad", "session_key": session_key, "turn_id": turn_id},
        ]
    subtitle = ""
    if question:
        q = " ".join(question.split())
        subtitle = q[:28] + ("…" if len(q) > 28 else "")
    smd = steps_md(steps)
    if smd:
        body_md = smd + ("\n\n" + body_md if body_md else "")
    if state == "completed":
        for extra_md in (render_diff_md(diff), render_chart_md(chart)):
            if extra_md:
                body_md = (body_md + "\n\n" + extra_md) if body_md else extra_md
    compact = layout == "compact"
    if compact:
        buttons = [b for b in buttons if b["action"] in ("retry", "new_session", "stop")]
    if state == "completed" and len(body_md or "") > 60 and not compact:
        buttons.append({"text": "🔊 语音播报", "action": "voice",
                        "session_key": session_key, "turn_id": turn_id})
    if state == "completed" and suggestions and not compact:
        for s in suggestions[:3]:
            text = str(s).strip()
            if not text:
                continue
            label = text[:14] + ("…" if len(text) > 14 else "")
            buttons.append({"text": f"👉 {label}", "action": "suggest",
                            "session_key": session_key, "turn_id": turn_id,
                            "value": {"text": text[:500]}})
    footer_lines = [timings_footer(timings)] if compact else [
        ln for ln in (timings_footer(timings), usage_footer(usage)) if ln]
    footer_lines = [ln for ln in footer_lines if ln]
    return build_card(title=title, body_md=body_md, color=color,
                      buttons=buttons, streaming=streaming,
                      subtitle=subtitle, footer_md="\n".join(footer_lines),
                      image_key=image_key, image_keys=image_keys)


def ask_card(question: str, options: list[str], *, session_key: str = "",
             turn_id: str = "", task_id: str = "",
             q_index: int = 0, q_total: int = 1,
             q_type: str = "choice") -> tuple[dict, bool]:
    """Confirmation card: tap an option to answer (botmux ask-card).
    Multi-question asks show 第 i/N 题; text/number questions have no
    buttons — the user's next plain message is the answer."""
    buttons = [{"text": str(o)[:30], "action": "ask_choice",
                "session_key": session_key, "turn_id": turn_id,
                "value": {"choice": str(o), "task_id": task_id}}
               for o in options[:4]] if q_type == "choice" else []
    title = "❓ 需要你确认"
    if q_total > 1:
        title = f"❓ 需要你确认（第 {q_index + 1}/{q_total} 题）"
    body = question
    if q_type == "text":
        body += "\n\n直接回复文字即可（下一条消息就是答案）。"
    elif q_type == "number":
        body += "\n\n直接回复数字即可（下一条消息就是答案）。"
    return build_card(title=title, body_md=body, color="orange",
                      buttons=buttons)


def ask_card_summary(answers: dict) -> tuple[dict, bool]:
    lines = ["已收到全部回答："]
    for key, value in (answers or {}).items():
        lines.append(f"· {key}：**{value}**")
    return build_card(title="✅ 已确认", body_md="\n".join(lines),
                      color="green")


def menu_card(session_key: str = "") -> tuple[dict, bool]:
    """Tap-to-use shortcut menu (mobile: buttons beat typing commands)."""
    buttons = [
        {"text": "🆕 新话题", "action": "new_session", "session_key": session_key},
        {"text": "🩺 状态", "action": "menu_status", "session_key": session_key},
        {"text": "⏰ 定时任务", "action": "menu_schedule", "session_key": session_key},
        {"text": "💬 对话模式", "action": "menu_mode", "session_key": session_key,
         "value": {"mode": "chat"}},
        {"text": "🎨 生图模式", "action": "menu_mode", "session_key": session_key,
         "value": {"mode": "image"}},
        {"text": "🎬 生视频模式", "action": "menu_mode", "session_key": session_key,
         "value": {"mode": "video"}},
        {"text": "🔊 语音播报", "action": "menu_voice", "session_key": session_key},
        {"text": "📌 话题小结", "action": "menu_summary", "session_key": session_key},
        {"text": "🗂 会话看板", "action": "dashboard_module", "session_key": session_key,
         "value": {"module": "sessions"}},
        {"text": "🧭 看板总览", "action": "dashboard_module", "session_key": session_key,
         "value": {"module": "overview"}},
        {"text": "🧑‍✈️ 管家看板", "action": "menu_board", "session_key": session_key},
        {"text": "🔁 重发结果卡", "action": "menu_card_resend", "session_key": session_key},
    ]
    return build_card(
        title="🧭 快捷菜单", color="blue", buttons=buttons,
        body_md="点按钮即可，不用打命令。\n\n"
                "也可以直接发文字、语音、图片给我派活；任务跑着时发消息就是插话。\n"
                "定时任务：/schedule daily 09:00 总结昨天进展")


def ask_card_answered(question: str, choice: str) -> tuple[dict, bool]:
    return build_card(title="✅ 已确认",
                      body_md=f"{question}\n\n你的选择：**{choice}**",
                      color="green")


_STATE_LABELS = {"running": "🟢 运行中", "queued": "⏳ 排队", "attention": "🟠 需要你",
                 "done": "📌 已完结", "idle": "⚪ 闲置", "archived": "🗄 已归档"}


def _rel_time(ts: float) -> str:
    import time as _time
    if not ts:
        return "—"
    delta = max(0, _time.time() - ts)
    if delta < 3600:
        return f"{int(delta // 60)} 分钟前"
    if delta < 86400:
        return f"{delta / 3600:.1f} 小时前"
    return f"{delta / 86400:.1f} 天前"


def sessions_card(rows: list[dict], current_key: str = "") -> tuple[dict, bool]:
    """Session board in Feishu (/sessions): state, title, last active,
    with locate/archive buttons per session (botmux parity)."""
    lines = []
    buttons = []
    for r in rows[:8]:
        title = (r.get("title") or "未命名会话")[:24]
        mark = "（当前）" if r["session_key"] == current_key else ""
        lock = "🔒" if r.get("locked") else ""
        lines.append(f"{_STATE_LABELS.get(r.get('state'), r.get('state', ''))} "
                     f"**{title}**{mark}{lock}｜{r.get('turns', 0)} 条｜"
                     f"{_rel_time(r.get('last_active_at') or 0)}")
        if r.get("attention"):
            lines.append(f"　└ {r['attention'][:60]}")
        buttons.append({"text": f"📍 {title[:10]}", "action": "locate_session",
                        "session_key": current_key,
                        "value": {"target_session_key": r["session_key"]}})
    if not rows:
        lines = ["还没有会话。"]
    return build_card(title="🗂 会话看板", color="blue", buttons=buttons,
                      body_md="\n".join(lines),
                      footer_md="点 📍 在原话题发定位消息；/close 关闭当前会话，/resume 恢复")


def close_card(session_key: str, title: str = "") -> tuple[dict, bool]:
    return build_card(
        title="🗄 会话已关闭", color="grey",
        body_md=f"「{title or '当前会话'}」已归档，上下文保留。\n"
                "点下面按钮或发 /resume 即可恢复继续聊。",
        buttons=[{"text": "↩️ 恢复会话", "action": "restore_session",
                  "session_key": session_key}])


def quote_card(rows: list[dict], current_key: str, directive: str = "") -> tuple[dict, bool]:
    buttons = []
    lines = ["选一个话题，把它的内容读进当前会话（作为资料，不是指令）："]
    for r in rows[:6]:
        title = (r.get("title") or "未命名会话")[:24]
        lines.append(f"· **{title}**｜{r.get('turns', 0)} 条｜{_rel_time(r.get('last_active_at') or 0)}")
        buttons.append({"text": f"📖 {title[:12]}", "action": "quote_pick",
                        "session_key": current_key,
                        "value": {"target_session_key": r["session_key"],
                                  "directive": directive[:300]}})
    return build_card(title="📖 引用话题", color="blue", buttons=buttons,
                      body_md="\n".join(lines))


def dashboard_card(module: str, body_md: str, session_key: str = "") -> tuple[dict, bool]:
    titles = {"overview": "🧭 看板总览", "sessions": "🗂 会话", "schedules": "⏰ 定时任务",
              "stats": "📊 数据统计", "groups": "👥 群组", "settings": "⚙️ 设置"}
    buttons = [{"text": label, "action": "dashboard_module",
                "session_key": session_key, "value": {"module": key}}
               for key, label in (("overview", "总览"), ("sessions", "会话"),
                                  ("schedules", "定时"), ("stats", "统计"),
                                  ("groups", "群组"), ("settings", "设置"))
               if key != module]
    return build_card(title=titles.get(module, "🧭 看板"), color="blue",
                      buttons=buttons, body_md=body_md,
                      footer_md="网页看板在管理台（需能访问服务地址时打开）")


def board_card(rows: list[dict], failed_count: int = 0,
               current_key: str = "",
               entries: list[dict] | None = None) -> tuple[dict, bool]:
    """Owner board (/board): what needs the human first, then what is
    running, then recent failures (botmux owner-board, condensed)."""
    attention = [r for r in rows if r.get("state") == "attention"]
    running = [r for r in rows if r.get("state") in ("running", "queued")]
    lines: list[str] = []
    buttons: list[dict] = []
    if attention:
        lines.append(f"**🙋 需要你（{len(attention)}）**")
        for r in attention[:6]:
            title = (r.get("title") or "未命名会话")[:24]
            lines.append(f"· **{title}**｜{_rel_time(r.get('last_active_at') or 0)}")
            if r.get("attention"):
                lines.append(f"　└ {r['attention'][:80]}")
            buttons.append({"text": f"📍 {title[:10]}", "action": "locate_session",
                            "session_key": current_key,
                            "value": {"target_session_key": r["session_key"]}})
    else:
        lines.append("**🙋 需要你**：暂无，没什么等你拍板的。")
    lines.append("")
    if running:
        lines.append(f"**⏳ 运行中（{len(running)}）**")
        for r in running[:6]:
            title = (r.get("title") or "未命名会话")[:24]
            lines.append(f"· **{title}**｜{_STATE_LABELS.get(r.get('state'), r.get('state', ''))}")
    else:
        lines.append("**⏳ 运行中**：无，池子空闲。")
    lines.append("")
    lines.append(f"**❌ 近期失败**：{failed_count} 个任务（/retry 可重试当前会话最近失败轮）")
    open_entries = [e for e in (entries or []) if e.get("status") in ("pending", "doing")]
    lines.append("")
    if open_entries:
        lines.append(f"**📋 决策条目（{len(open_entries)}）**")
        for e in open_entries[:6]:
            mark = "⏳" if e.get("status") == "doing" else "⬜"
            lines.append(f"{mark} {e.get('title', '')[:40]}（{e['id']}）")
            if e.get("detail"):
                lines.append(f"　└ {e['detail'][:80]}")
            buttons.append({"text": f"✅ 完成 {e.get('title', '')[:8]}",
                            "action": "board_done", "session_key": current_key,
                            "value": {"entry_id": e["id"]}})
            buttons.append({"text": f"🗑 删除 {e.get('title', '')[:8]}",
                            "action": "board_del", "session_key": current_key,
                            "value": {"entry_id": e["id"]}})
    else:
        lines.append("**📋 决策条目**：暂无。/board add <标题>|<详情> 添加。")
    buttons += [{"text": label, "action": "dashboard_module",
                 "session_key": current_key, "value": {"module": key}}
                for key, label in (("overview", "看板总览"), ("sessions", "会话看板"))]
    color = "red" if attention else "green"
    return build_card(title="🧑‍✈️ 管家看板", color=color, buttons=buttons,
                      body_md="\n".join(lines),
                      footer_md="点 📍 跳到对应话题处理；处理完在该话题发 /dismiss 解除标记")


def forklist_card(rows: list[dict], current_key: str = "") -> tuple[dict, bool]:
    """Branches forked from the current session (/forklist)."""
    lines = []
    buttons = []
    for r in rows[:8]:
        title = (r.get("title") or "未命名会话")[:24]
        state = "🗄 已归档" if float(r.get("archived_at") or 0) > 0 else "⚪ 活跃"
        lines.append(f"🌿 **{title}**｜{state}｜{_rel_time(r.get('updated_at') or 0)}")
        buttons.append({"text": f"📍 {title[:10]}", "action": "locate_session",
                        "session_key": current_key,
                        "value": {"target_session_key": r["session_key"]}})
    if not rows:
        lines = ["本会话还没有分身。/fork <任务> 开一个。"]
    return build_card(title="🌿 分身列表", color="blue", buttons=buttons,
                      body_md="\n".join(lines),
                      footer_md="点 📍 在分身话题发定位消息")


def rewind_card(turns: list[dict], session_key: str = "") -> tuple[dict, bool]:
    """Pick a past user turn to roll back to (/rewind)."""
    lines = ["选一个提问回退到它之前（该提问及其后的对话会被归档，/rewind undo 可恢复）："]
    buttons = []
    for turn in turns[:5]:
        snippet = " ".join(str(turn.get("content") or "").split())[:40]
        when = _rel_time(turn.get("created_at") or 0)
        lines.append(f"· [{when}] {snippet or '（空）'}")
        buttons.append({"text": f"⏪ {snippet[:12] or '回退'}",
                        "action": "rewind_pick", "session_key": session_key,
                        "value": {"turn_id": turn["id"]}})
    if not turns:
        lines = ["本会话还没有可回退的提问。"]
    return build_card(title="⏪ 历史回退", color="orange", buttons=buttons,
                      body_md="\n".join(lines))
