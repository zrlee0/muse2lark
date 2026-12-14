"""Prompt assembly. History only on fresh context; hot continuation sends latest only."""
from __future__ import annotations

VOICE_PROMPT = ("[语音播报] 把你上一条回复生成语音版：用 spoken_audio 技能合成音频，"
                "以 audio 媒体回复；文字回复只写一句「🔊 语音版在下面」。")
TOPIC_SUMMARY_PROMPT = ("[话题小结] 用一句话总结这个话题目前的结论，再列出待办事项"
                        "（如有，没有就写「待办：无」）。只输出小结本身，格式："
                        "📌 结论：…\\n待办：…")


def build_prompt(latest, history=None, quoted="", mode="auto", aspect_ratio="", duration=0, attachments=None, fresh_context=True, summary=""):
    parts = []
    if fresh_context and summary:
        parts.append("[会话摘要]\n" + summary)
    if fresh_context and history:
        lines = []
        for h in history:
            who = "user" if h.get("role") == "user" else "assistant"
            lines.append(who + ": " + str(h.get("content", "")))
        if lines:
            parts.append("[history]\n" + "\n".join(lines))
    if quoted:
        parts.append("[quoted]\n" + quoted)
    hints = []
    if mode == "image" and aspect_ratio:
        hints.append("aspect " + aspect_ratio)
    if mode == "video":
        if aspect_ratio:
            hints.append("aspect " + aspect_ratio)
        if duration:
            hints.append("duration " + str(duration) + "s")
    if attachments:
        names = ", ".join(a.get("name", a.get("kind", "file")) for a in attachments)
        hints.append("attachments: " + names)
        if any(a.get("kind") == "audio" for a in attachments):
            hints.append("audio attachment present: transcribe it first, "
                         "open your reply by restating the transcript "
                         "(🎤 转写：…) so the user can verify, then answer; "
                         "also attach a TTS audio version of your answer "
                         "(spoken_audio skill) as an audio media reply so "
                         "the user can listen instead of reading")
    if hints:
        parts.append("[requirements] " + "; ".join(hints))
    parts.append(latest)
    return "\n\n".join(x for x in parts if x)
