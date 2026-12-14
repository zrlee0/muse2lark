# 参考仓库映射：借鉴了什么、拒绝了什么

核查日期：2026-12-07（GitHub 页面只读核查，未运行两仓库任何代码）

## deepcoldy/botmux（MIT，约 2,335 stars）

定位：把飞书/Lark 消息桥接到**本机安装的 AI 编程 CLI**（Claude Code、Codex 等），
每个私聊/群/话题拉起一个实时流式 CLI 会话；扫码向导自动建应用与权限；卡片边干活边更新，
可追问与打断；多话题并行、多机器人协作、Web 终端接力。

本实现借鉴（设计层，代码为独立重写）：
- 私聊/群聊/话题各自独立会话（`session_key = bot:chat:anchor`，话题以 root_id 锚定）
- 流式卡片边生成边更新 + 停止/重试/新话题按钮（卡片回调契约与幂等去重）
- 机器人注册表与管理台（多 Bot、启停、白名单/管理员）
- 会话接力思想 → 本实现的会话持久化 + 历史注入（SQLite turns）

未采用：本地 CLI / tmux / pty / 文件沙盒体系（规范非目标；Muse 不是本地 CLI，
桥的 Muse 侧没有 CLI 落点，这正是 2026-11-29 与 2026-12-06 两次调查的结论）。

### v14 功能对齐（2026-12-07 晚，基于 botmux 3.64.0 本地 --help 与官方文档逐项核对）

已对齐（适用部分全部落地）：
- Dashboard 看板：工作台统计、会话看板（需要你/运行中/排队/闲置/已完结/已归档分列+表格视图）、
  会话定位/归档/恢复/锁定/清理空闲、会话洞察、数据统计、反馈分析、监控、全局搜索
- 会话生命周期：/close 关闭+恢复卡、/resume 恢复（跨群复制上下文）、闲置 7 天自动归档
  （锁定与「需要你」会话豁免）、归档 30 天清理原文（保留摘要）、会话自动标题+/rename
- 并行：全局并发 3 + 3 个热备处理者并行接单（认领防重复）；并行完成聚合通知
- 插话与排队：steer 插话、/queue 强制排队成独立一轮、/retry 重试最近失败轮（10 秒冷却）
- /fork 分叉新话题（继承摘要+最近对话）、/quote 引用其他话题内容、/search 历史搜索、/insight
- /dashboard 飞书内看板卡（总览/会话/定时/统计）、/sessions 会话看板卡
- 定时任务增强：cron 五段表达式、--workday 工作日历、--silent 静默（异常才报）、
  --until-done+--deadline+--retry-every（处理者 reply 带 done 标记完成）、连续失败 3 次告警
- @ 策略 /mention-mode（always/topic/never/ambient）、回复模式 /reply-mode
  （chat/chat-topic/new-topic/shared）、群角色 /role（每群角色设定注入 prompt）
- 流式卡片群内自动置顶（pin，权限不足自动降级）、「需要你」attention 标记
  （处理者 progress 带 attention → 看板「需要你」列，用户回复后自动撤下）
- Webhook 接入点（/webhook/<token> 触发指定会话一轮）、媒体 TTL 真清理

不适用（CLI 宿主专属，Muse 不是本地 CLI，结构上无落点）：
tmux/PTY/Web 终端、/repo /cd /cli /models 模型与工作目录切换、worktree、
文件沙盒、插件体系、多 CLI 编排（dispatch/assign）、企业微信、
会议智能体、群标签页、预设分享、开机自启（由巡检 cron 覆盖）。

### v15 补齐（2026-12-08，用户要求「靠 botmux 的可以实现一下」）

- /btw 插问：独立临时会话回答，不污染当前话题上下文与队列，答完自动归档
- /preset 群预设：把当前群的角色/@策略/回复模式存成命名预设，一键 apply 切换
- /dismiss：解除「需要你」标记并停止当前回合
- /card：重发本会话上一轮结果卡（菜单卡同步加「重发结果卡」按钮）
- /board 管家看板：需要你（带定位按钮）/运行中/近期失败一卡汇总（菜单卡同步加按钮）
- 关键词触发定时：/schedule trigger <关键词> <任务>，本群普通消息含关键词时触发
  （斜杠命令不触发、定时运行不走消息通道，结构上无循环）

仍未做（结构或权限原因）：workflow DAG 多步编排（单引擎 mail_bridge 下收益低、
复杂度高，列为下一阶段候选）、/rewind 历史回退（改写历史风险高，暂缓）、
建群/项目群（需 im:chat:create 等 用户 尚未授予的 scope）、token/device 账号管理
（无账号池）、替身/授权继承（单用户桥无此概念）。

### v16 全量补齐（2026-12-09，用户 要求「能做的全部补上」）

2026-12-09 先做 1:1 对照（botmux 3.64.0 --help + 官方斜杠命令页 vs v15 代码
逐项核查），用户 回复后把全部可做缺口实现（含此前暂缓的 workflow DAG 与
/rewind），108 项离线测试全过。新增：

- 显示与会话：/cot 思维步骤开关、/card on|off|pin 群级卡片模式、
  /forklist 分身列表（fork 关系落库）、/rewind 历史回退（软归档+undo）、
  /compact 立即压缩、/suspend|/unsuspend 会话暂停、/dismiss all|dissolve
  （解散群 best-effort）、/fork --create 与 /relay --create 建群分身、
  /group 建群、/t /th /tw 指令头开话题派活、/quote <指令> 选完直达执行。
- 记忆与索引：摘要/话题小结/compact 写长期记忆（memory_notes + 文件），
  后续回合注入 [长期记忆]；/memory list|add|clear；/tag 标签、
  /search tag: 前缀、/topics 话题索引、/reindex 重建索引；
  /history 拉飞书原生群历史（需 group_msg scope）。
- 角色与授权：/role team 团队默认角色、cap 能力标签、profile 角色档案；
  /grant|/revoke 临时授权（额度+期限，回合开始扣额度）；
  /assistant claim|owner|release 群归属、/chat manager 群管理员
  （owner/manager 在本群拥有管理命令权）、/chat rename 改群名。
- 决策看板 CRUD：/board add|set|done|del|attach|pending|history，
  看板卡带条目段与完成/删除按钮，变更留 board_history。
- 定时扩展：/schedule update 原地改规格、--notify 完成通知、
  --follow-active/--new-topic/--top-level 落点策略、
  --on-message-from 指定发送者触发；任务与 schedule_id 落库关联。
- 工作流：/workflow add|list|run|status|del，DAG 校验（唯一 id/needs/无环），
  按拓扑顺序执行（同会话串行，前置输出喂后续步骤），步骤状态与输出落库，
  服务重启时未完成运行标记 failed。
- ask 多题表单：questions[]（choice/text/number），逐题推进，
  text/number 题以用户下一条纯文本为答案，answers 落 ask_json 供处理者读；
  旧单题协议兼容。
- send 扩展（reply 端点）：urgent（app/sms/phone 加急）、diff（卡片内
  diff 代码块）、chart（Unicode 条形图）、layout compact 精简卡、
  dry_run 只校验不发送。
- 群背景与文档：/context-sharing 旁听群消息作背景（需 group_msg scope，
  开完自动生效）；/watch-comment 文档评论监听（sweeper 轮询、新评论发群提醒，
  缺权限时说明并停用）；/tabs 群标签页、/whiteboard 白板、/top-notice 群公告
  （均为 best-effort，失败报缺权限）。
- 管理面：/botconfig（并发热调/媒体保留/默认策略/公网回调/名单）、
  /dashboard groups|settings 模块、/observe 运行快照、/setup check 权限自检、
  /clone 克隆机器人配置、/upgrade（暂存区跑全量测试、全过才替换并重启）、
  /lang zh|en（/help 与核心回复双语）、preset export/import（文件与 API）、
  原生命令面板（服务端已识别 slash_command 事件；/commands 给注册清单，
  需 用户 在开放平台配命令并开 application:app_slash_command）。
- 自动化 API：POST /admin/sessions 建会话、POST /admin/sessions/{key}/run
  触发一轮、GET /admin/tasks/{id}/result、GET /admin/tasks/{id}/wait 长轮询、
  GET /admin/observe、GET/POST /admin/botconfig、preset 导出/导入、
  POST /admin/bots/clone、POST /admin/upgrade。
- /login|/logout 用户 OAuth：需公网回调（/botconfig set public_base），
  回调 /oauth/callback 换 token 存 user_tokens（只存不回显）。

仍受 scope 卡住、开完即生效（/setup check 逐项列）：im:message.group_msg
（群背景/拉历史）、im:chat:create（建群类）、置顶 pins、群公告、群标签页、
白板、drive 评论、消息加急、application:app_slash_command（命令面板）。
结构不适用不变：CLI 宿主专属、token/device 账号池、替身模式。

## czg86389-hub/muse2api（MIT，约 1,981 stars）

定位（其 README 自述）：把 muse.ai **逆向封装**为 OpenAI 兼容接口——无头浏览器
CDP 穿透、Chrome 扩展提取 HttpOnly 登录 Cookie（如 hatch_sess）导入账号池、
多账号亲和轮转与故障转移、每账号独立代理、`/api/session` + `/api/hatch/vm/wake`
保活续期、`/v1/*` 对话/生图/生视频端点、深色运维面板。

本实现借鉴（设计层）：
- 模块边界：config / store / engine / media safety / thumbnails / web console 分离
- 排队与生成分开计时、任务异步轮询（tasks 表 queue_elapsed / elapsed）
- SSRF 私网拦截（参考图只允许公网、逐跳复查）、密钥不进 URL（其 README 亦警告 ?key= 会进日志）
- 媒体库按需缩略图、任务进度回放的管理台形态

**明确拒绝实现**（规范里对应 muse_engine/CDP/账号池部分）：
- Chromium CDP 自动化 muse.ai DOM（`[data-testid^="hatch-chat-attachment-..."]` 等选择器）
- Chrome 扩展/油猴导号、Cookie 提取与合并、账号池轮转与 Video Hedge 双号竞速
- 每账号代理中继与故障转移换号（额度/过载规避）
- 调用 Muse 内部端点 `/api/hatch/vm/wake`、`/api/session` 做保活续期
- 对外暴露冒充 Muse 的 `/v1/*` OpenAI 兼容端点

原因：Muse 没有供第三方桥接的公开 CLI/API（官方消息渠道仅 WhatsApp）；
用导出的会话 Cookie 自动化其网页、池化账号与代理轮转，属于绕过产品访问与额度控制，
且有封号风险。本实现用三条合法引擎替代：`mock`（离线演示）、`mail_bridge`
（经 Muse 邮箱 your-muse@example.com 的异步桥，唯一自研可达的真 Muse 路线）、
`official`（用户自己的官方 API Key 与端点，不冒充 Muse）。

## 与原规范的差异（有意为之）

| 规范 | 本实现 | 理由 |
|---|---|---|
| allowed_users 空 = 允许全部 | 空 = 无人可触发（allow_all 需显式开启） | 桥接的是个人 Agent，默认必须 owner-only |
| muse_engine CDP + 账号池 + 保活 | Engine 协议 + mock/mail_bridge/official | 见上 |
| `/v1/*` OpenAI 兼容 | 不提供；仅 `/api/chat`（自有引擎，需鉴权） | 不冒充 Muse 转售 |
| FastAPI + lark-oapi 强依赖 | 核心零依赖（stdlib），lark-oapi 为可选 live 网关 | 本机可直接部署、离线测试确定性 |
| `/account` 账号池命令 | `/engine`、`/quota` 显示引擎健康（仍 fail-closed） | 无账号池 |
| 远程自更新 | 不实现（规范 YAGNI 一致） | 供应链安全 |
