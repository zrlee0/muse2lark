# 邮件桥：飞书 ↔ Muse 的合法路线

Muse 没有公开 CLI/API 给第三方桥接，官方消息渠道只有 WhatsApp。
唯一自研可达的真 Muse 路线是它的邮箱 **your-muse@example.com**：

```
飞书用户 ──@机器人──▶ muse2lark（本服务）
                        │ 校验白名单 → 建 task → 写 outbox/<task_id>.json
                        ▼
                   Muse 侧轮询（定时任务读 outbox）
                        │ Muse 亲自处理任务（带完整工具与记忆）
                        ▼
                   POST /admin/tasks/{id}/reply  {text, media}
                        │
                        ▼
                   muse2lark 更新飞书卡片为 ✅ 已完成
```

## 特性与代价（先说清）

- **异步、分钟级**：卡片会显示「已投递，等待回复」，不是流式打字机。
- **能力完整**：Muse 侧处理时带它全部工具（查资料、做文件、跑构建），回复可附媒体路径。
- **审批保留**：涉及发消息/购买等需用户确认的动作，Muse 仍走正常审批，不会因飞书来源绕过。
- **白名单前置**：只有 allowed_users 内的 open_id 能建任务；群里其他人 @ 机器人不会投递。

## Muse 侧唤醒（部署在本机时）

服务部署在 Muse 这台机器上时，主力是 **Hook 事件唤醒**而非轮询：
轻量脚本每 10 秒查一次本地 SQLite（约 90ms/次），发现 pending 任务立刻
唤醒 Muse 处理者。处理者先 `POST /admin/tasks/{id}/claim` 原子认领
（与 10 分钟兜底 Cron 并发时只有一人胜出，杜绝重复回复），再用
`/progress` 发里程碑更新飞书卡片，完成后 `/reply` 回最终结果。

实测（2026-12-07）：模拟 @机器人 事件全程 28.3s（任务创建 2s →
认领回里程碑 20s → 完成），简单问答约半分钟。10 分钟 Cron 保留为
健康兜底：服务挂了负责重启，Hook 漏检时补处理。架构对比见
[HYBRID_ARCHITECTURE.md](HYBRID_ARCHITECTURE.md)。

## 服务部署在用户自己的机器时

outbox 仍可工作：把 outbox JSON 作为邮件正文发到 your-muse@example.com
（主题保留 `[muse2lark:<task_id>]`），Muse 回信到用户邮箱后，
由用户或一个小脚本把回复 POST 回 `/admin/tasks/{id}/reply`。
延迟更高，但不需要服务跑在 Muse 机器上。
