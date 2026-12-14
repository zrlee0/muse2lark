# muse2lark

把飞书 / Lark 接到 AI Agent 的开源桥：长连接网关、会话持久化、每会话 FIFO
队列、Schema 2.0 流式卡片、Web 管理台。核心零第三方依赖（Python ≥ 3.11），
飞书长连接需可选依赖 `lark-oapi`。

> **English summary:** muse2lark is an open-source Feishu/Lark gateway for AI
> agents — long-connection event intake, persistent per-topic sessions with
> FIFO queues, streaming Schema 2.0 cards, slash commands, schedules, and a
> web console, in a single Python service with zero core dependencies.
> Engines are pluggable: an offline `mock`, an asynchronous mail bridge to
> your own Muse mailbox, or your own OpenAI-compatible API key with true
> SSE streaming. It deliberately contains **no** muse.ai browser
> automation, cookie import, account pooling, or API impersonation endpoints.

> 本项目为社区开源项目，与 Meta / Muse 官方无关（not affiliated with Meta）。

## 为什么做这个

个人 AI Agent 往往没有飞书渠道，而很多人的工作流在飞书里。muse2lark 用
飞书官方开放平台的长连接把消息接进来，再通过**合规路线**交给 Agent：
要么经 Agent 自己的邮箱异步桥，要么用你自己的官方 API Key。不逆向、
不导号、不冒充。

## 功能

- **飞书长连接网关**：私聊 / 群聊 / 话题各自独立会话，@ 触发策略可配
- **流式卡片**：Schema 2.0 卡片边生成边更新（CardKit 优先、自动降级），带停止 / 重试 / 新话题按钮
- **会话管理**：SQLite 持久化、历史注入、/close /resume /fork /quote /search /insight、闲置自动归档
- **并行与排队**：全局并发 + 热备处理者、steer 插话、/queue 排队
- **定时任务**：cron 五段表达式、工作日历、静默模式（异常才报）
- **Web 管理台**：机器人注册表、会话看板、数据统计、全局搜索
- **安全默认**：仅监听 127.0.0.1、白名单为空 = 无人可触发、管理命令 fail-closed、密钥脱敏、SSRF 防护、素材大小上限

## 引擎三选一（`MUSE2LARK_ENGINE_MODE`）

| 引擎 | 说明 |
|---|---|
| `mock` | 离线演示，输出带 `[mock]` 标记 |
| `mail_bridge` | 经你自己的 Muse 邮箱（`MUSE2LARK_MUSE_MAIL`）的异步桥，分钟级延迟 |
| `official` | 你自己的 OpenAI 兼容官方 API（你的 Key、你的端点），真 SSE 流式 |

## 快速开始

```bash
git clone <your-fork-url> muse2lark && cd muse2lark
cp .env.example .env        # 按需修改；引擎先用 mock 试跑
PYTHONPATH=src python3 -m muse2lark.main doctor
PYTHONPATH=src python3 -m muse2lark.main serve
# 打开 http://127.0.0.1:18610 ，用 data/api_key.txt 里的 Key 登录
```

接真飞书：`pip install 'muse2lark[feishu]'`（或 `pip install lark-oapi`），
按 [docs/FEISHU_SETUP.md](docs/FEISHU_SETUP.md) 建应用后在管理台添加机器人。
邮件桥机制见 [docs/MAIL_BRIDGE.md](docs/MAIL_BRIDGE.md)，架构见
[docs/HYBRID_ARCHITECTURE.md](docs/HYBRID_ARCHITECTURE.md)，与参考项目的
关系（借鉴了什么、拒绝了什么）见 [docs/REFERENCE_MAPPING.md](docs/REFERENCE_MAPPING.md)。

Docker：`docker compose up -d`（见 `docker-compose.yml`）。

## 测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -v   # 108 项，全部离线
```

## 明确不包含

muse.ai 的 CDP 自动化、Cookie 导号、账号池、代理轮转、内部保活
端点调用与 `/v1/*` 冒充端点。这些路线有封号与合规风险，本项目只走
官方开放平台与用户自己的凭据。

## 贡献

欢迎 Issue / PR。提交前请跑离线测试全绿；不要把真实 Secret 写进仓库
（用 `.env`，已被 .gitignore 排除）。

## License

[MIT](LICENSE)
