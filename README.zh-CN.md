<p align="center">
  <img alt="Grok2API" src="./frontend/public/grok2api.png" width="720" />
</p>

<p align="center">
  <strong>面向 Grok Build、Grok Web 与 Grok Console 的多账号 API 网关</strong>
</p>

<p align="center">
  <a href="./README.md">English</a> | 简体中文
</p>

<p align="center">
  <a href="./backend/go.mod"><img alt="Go" src="https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white" /></a>
  <a href="./frontend/package.json"><img alt="React" src="https://img.shields.io/badge/React-19-61DAFB?logo=react&logoColor=111827" /></a>
  <a href="https://github.com/chenyme/grok2api/pkgs/container/grok2api"><img alt="Docker" src="https://img.shields.io/badge/Docker-amd64%20%7C%20arm64-2496ED?logo=docker&logoColor=white" /></a>
</p>

<p align="center">
  <a href="https://trendshift.io/repositories/19868?utm_source=repository-badge&amp;utm_medium=badge&amp;utm_campaign=badge-repository-19868" target="_blank" rel="noopener noreferrer"><img src="https://trendshift.io/api/badge/repositories/19868" alt="chenyme%2Fgrok2api | Trendshift" width="250" height="55"/></a>
</p>

> [!TIP]
> 推荐个人新项目 [DEEIX-AI / DEEIX-Chat](https://github.com/DEEIX-AI/DEEIX-Chat)：面向多模型路由、对话、文件、工具、计费与运维的一体化轻量 AI 平台。

> [!NOTE]
> 本项目仅供技术研究与学习交流。使用时请务必遵循 Grok 官方的使用条款及当地法律法规，否则一切后果自负！

## 赞助商

> [希望赞助这个项目？](mailto:chenyme03@gmail.com)

<table>

<tr>
<td width="200" align="center" valign="middle"><a href="https://www.packyapi.com/register"><img src="frontend/public/sponner/packycode.png" alt="PackyCode" width="180"></a></td>
<td valign="middle">PackyCode 是稳定专业的 API 中转服务商，支持 Claude Code、Codex、Gemini 及多种国模，提供统一高速入口、全栈可观测、风控与弹性扩容。<a href="https://www.packyapi.com/register">点此注册</a>，轻松将大模型接入业务流程。</td>
</tr>
<tr>
<td width="200" align="center" valign="middle"><a href="https://github.com/DEEIX-AI/DEEIX-Chat"><img src="frontend/public/sponner/deeix-chat_deeix-ai.png" alt="DEEIX AI / DEEIX Chat" width="160"></a></td>
<td valign="middle">DEEIX-Chat 是一款开源可部署的 AI Chat 平台，面向需要长期、稳定、统一使用多模型能力的个人、团队与企业，将模型、对话、文件、工具调用与后台管理整合为一套可部署、可扩展的系统。点击 <a href="https://github.com/DEEIX-AI/DEEIX-Chat">此处</a> 开始部署！</td>
</tr>
<tr>
<td width="200" align="center" valign="middle"><a href="https://www.right.codes/register"><img src="frontend/public/sponner/rightcode.jpg" alt="RightCode" width="160"></a></td>
<td valign="middle">Right Code 是一个企业级 AI Agent 分发平台，主要提供稳定的 Claude Code、Codex、Gemini 等模型的中转服务。充值即可开票，企业、团队用户一对一对接。感谢 Right Code 提供的 Tokens 支持，点击 <a href="https://www.right.codes/register">此处</a> 注册并开始使用！</td>
</tr>
</table>

<br>

## 项目简介

Grok2API 是一个内置 React 管理端的 Go 网关。它分别管理 Grok Build、Grok Web 和 Grok Console 账号池，并对外提供统一的 OpenAI 与 Anthropic 兼容接口。

### 项目架构

```mermaid
flowchart LR
    %% 颜色定义
    classDef access fill:#e1f5fe,stroke:#01579b
    classDef core fill:#fff3e0,stroke:#e65100
    classDef providers fill:#f3e5f5,stroke:#4a148c
    classDef infra fill:#e8f5e9,stroke:#1b5e20
    classDef upstream fill:#fce4ec,stroke:#880e4f

    subgraph Access["接入域"]
        direction LR
        Clients["API 客户端"]
        Admin["React 管理端"]
    end

    subgraph Core["网关核心域"]
        direction LR
        Management["管理服务<br/>账号 · 模型 · 密钥 · 设置"]
        Sync["账号同步<br/>凭据 · 额度 · 模型"]
        Gateway["网关服务<br/>协议 · 路由 · 选号 · 重试"]
        Audit["审计服务<br/>用量 · 客户端计费"]
        Management --> Sync
        Gateway -.-> Audit
    end

    subgraph Providers["Provider 渠道域"]
        direction LR
        Registry["Provider 注册表"]
        Build["Grok Build<br/>OAuth · 动态模型 · Billing"]
        Web["Grok Web<br/>SSO · 远端额度 · 媒体"]
        Console["Grok Console<br/>SSO · 本地窗口 · 无状态"]
        Registry --> Build
        Registry --> Web
        Registry --> Console
    end

    subgraph Infra["共享基础设施域"]
        direction LR
        Egress["出口管理器<br/>作用域 · 代理池 · 回退 · Clearance"]
        Database[("SQLite / PostgreSQL")]
        Runtime[("Memory / Redis")]
    end

    Upstream["🌐 Grok 上游"]

    %% 跨域调用
    Clients --> Gateway
    Admin --> Management
    Gateway --> Registry
    Sync --> Registry
    Build -->|grok_build| Egress
    Web -->|grok_web / asset| Egress
    Console -->|grok_console| Egress
    Egress --> Upstream
    Management --> Database
    Audit --> Database
    Gateway <--> Runtime

    %% 应用样式
    class Clients,Admin access
    class Management,Sync,Gateway,Audit core
    class Registry,Build,Web,Console providers
    class Egress,Database,Runtime infra
    class Upstream upstream
```

网关通过 Provider 注册表分发请求，账号同步负责刷新凭据、额度和模型。三个渠道独立维护账号状态并使用隔离的出口作用域；请求结束后统一结算用量、审计和客户端计费。

### 核心能力

| 模块 | 能力 |
| :-- | :-- |
| 接口 | Responses、Chat Completions、Anthropic Messages、Images 与异步 Videos |
| 客户端 | Codex、Claude Code，以及 OpenAI/Anthropic 兼容 SDK |
| 账号 | 批量导入导出、额度同步、凭据续期、转换、账号工具与清理 |
| 路由 | 模型发现、Provider 限定、会话粘滞、额度/并发门禁和有界切换 |
| 会话 | stored response、compact、Prompt Cache 亲和与可选 reasoning replay |
| 媒体 | 图片生成与编辑、视频任务、本地归档及 URL/Base64/SSE 输出 |
| 出口 | HTTP/SOCKS/Resin 与 Trojan/VLESS/Shadowsocks/VMess 隧道、订阅、探测、代理池、调配、回退与 FlareSolverr |
| 运维 | Dashboard、模型路由、客户端密钥、审计、运行设置和媒体库 |

### Provider 边界

| Provider | 认证 | 模型 | 主要能力 |
| :-- | :-- | :-- | :-- |
| Grok Build | OAuth / 设备授权 | 按账号动态发现 | Responses、Chat、Messages、compact、stored response、付费账号视频 |
| Grok Web | SSO | 内置并按等级过滤 | Responses、Chat、Messages、stored response、图片、图片编辑、视频 |
| Grok Console | SSO | 内置 | 无状态 Responses、Chat、Messages、图片、图片编辑、视频、TTS、STT、Realtime |

三个 Provider 独立维护凭据、额度、健康、冷却、并发与模型能力。单条路由的账号重试始终留在当前 Provider；当同一对外模型名主动聚合了多条路由时，网关可选择另一条可调度路由，但不会跨 Provider 混用账号状态。

## 快速部署

官方镜像支持 `linux/amd64` 和 `linux/arm64`。

```bash
git clone https://github.com/chenyme/grok2api.git
cd grok2api
cp config.example.yaml config.yaml
```

生成密钥并写入 `config.yaml`：

```bash
openssl rand -hex 32
openssl rand -base64 32
```

```yaml
secrets:
  jwtSecret: "替换为生成的 Hex 密钥"
  credentialEncryptionKey: "替换为生成的 Base64 密钥"

bootstrapAdmin:
  username: "admin"
  password: "替换为强密码"
```

启动服务：

```bash
docker compose pull
docker compose up -d
docker compose logs -f grok2api
```

访问 `http://127.0.0.1:8000`。镜像已包含前端，SQLite 数据库与本地媒体保存在 Compose 数据卷中。

### 源码运行

```bash
cp config.example.yaml config.yaml
make run
```

单独运行前端开发服务：

```bash
cd frontend
pnpm install
pnpm dev
```

## 初始化网关

1. 使用初始管理员登录。
2. 接入 Build、Web 或 Console 账号。
3. 等待额度和模型能力同步完成。
4. 在“模型路由”中确认公开模型。
5. 在“客户端密钥”中创建密钥。
6. 使用该密钥调用 `/v1/*`。

首次登录后请修改管理员密码，并从配置中删除 `bootstrapAdmin`。账号写入后不要更换 `credentialEncryptionKey`。

### 账号操作

| Provider | 接入或导入 | 导出 |
| :-- | :-- | :-- |
| Build | 设备授权、JSON/JSONL | 可重新导入的账号文件 |
| Web | 粘贴/TXT SSO、JSON/JSONL | 可重新导入的账号文件 |
| Console | 粘贴/TXT SSO、JSON/JSONL | 可重新导入的账号文件 |

导入兼容 UTF-8 BOM。批量额度同步、Build 凭据续期、Web→Build/Console 转换、账号工具和账号清理均显示实时进度。

账号页的套餐和共享周额度来自个人 Dashboard。使用「同步 Dashboard 额度」后，确认合并的账号及其关联渠道显示同一份快照；没有有效快照则显示「待同步」。刷新优先使用关联的 Web SSO；没有 Web 关联的 Console 使用自身 SSO。该操作不会清理旧数据或修改选号与限流。

Build Refresh Token 在续期时可能发生轮换。请勿让 grok2api、官方 CLI、其他网关或独立客户端同时使用同一份 Build 凭据，否则其中一个客户端可能消费另一个客户端仍在保存的旧 Token。建议为每个活跃客户端分别授权；如需迁移凭据，应先停止旧客户端继续使用。

Web 账号工具支持接受协议、设置对应 20–40 岁的随机生日和开启 NSFW；已完成步骤会记录并在后续执行时跳过。

系统支持自动删除长期处于 `reauthRequired` 的账号，默认关闭；存在活动推理租约或视频任务的账号不会被删除。

> [!TIP]
> 从 Python 版迁移时，请将 Grok Web SSO 导出为 TXT，再导入“Grok Web”。旧数据库和号池元数据不兼容。

### 账号巡检

在配置文件中将 `continuationCheck` 设为 `verify`（观察）或 `cooldown`（允许模型冷却），重启后可在「运行设置 → 账号巡检」开启。主动巡检默认关闭。管理端保存的巡检配置优先于 YAML。关闭巡检会取消本实例的在途巡检，不解除已有冷却。

**交付前检查** 覆盖 Build 和 Console 的 `grok-4.7`，包括 Responses、Chat Completions 和 Messages 的普通对话与工具调用。启动配置 `blockZeroReasoning` 默认关闭，包括 `cooldown` 模式。省略或设为 `false` 时，网关保留真实用量，不会仅因推理计数为 0 而暂存、拦截或重试回复。`cooldown` 仍会后台复核可疑工具续接。

**会话续接** 优先沿用有效绑定。无状态原生 Responses 请求缺少绑定时，网关可用同一客户端密钥最近一次成功交付的加密推理项指纹，优先选择仍可调度的原账号。每个实例最多保留 2,048 条指纹映射，有效期 15 分钟，重启后清空。映射只用于选路。适配器仍会逐项核对归属，无法确认的加密内容不会跨账号转发。

转发日志中的 `filtered_reasoning` 是本次过滤的加密推理项总数，`filtered_tool_reasoning` 是其中出现在最后一次工具回执之前的数量。过滤过历史的请求不计入账号质量复核，仍检查连接故障。独立巡检照常进行。用户输入 token 数和累计工具调用数不决定是否复核。

**短答复核**  明确要求推理的无状态流式请求若只返回正文，没有可见推理或工具调用，网关会比较最终用量和正文到达时间。总输出至少 800 个 token，扣除推理后只剩 1–16 个，且从首段正文到完成不超过 200 毫秒，记为一次信号。同一实例上同一账号在 15 分钟内出现两条不同的此类回复，才可触发 `short_reasoned_text` 后台复核。回复照常交付。整轮暂存的请求跳过这项统计。

在 `cooldown` 模式下，业务触发的后台复核超时（`review_timeout`）会暂停该账号的 `grok-4.7` 调度，最早 15 分钟后复测。超时不增加答错次数。首次确认答错后等 1 小时再测，连续答错后依次等 6 小时、24 小时，之后每次等 24 小时。复测通过才恢复调度。主动巡检超时不触发这项暂停。

设为 `blockZeroReasoningBurst: true` 并重启，可单独检查明确要求推理的流式请求，覆盖全部推理档位。网关从收到首段正文或客户端工具调用开始计时。若在 1 毫秒内收到完整结束事件，且最终用量明确报告推理为 0，则触发 `zero_reasoning_burst`。仅在结束事件中出现的输出按 0 毫秒处理。网关收到实时推理摘要、超过观察窗口或暂存超过 96 KiB 时继续透传。该规则默认关闭，可能拦下正确的短回复。它衡量到达时间，不能证明模型的实际生成速度。

显式设为 `blockZeroReasoning: true` 并重启可启用严格检查，优先于集中输出检查。最终用量明确报告推理为 0 时触发 `zero_reasoning`，即使短回复或工具参数正确也会被拦截。用量字段缺失、请求关闭推理、内部探测、上下文压缩均不按零推理拦截。

零推理检查会在内存中暂存最多 8 MiB 的原始响应，等到结束事件再交付正文和工具参数。原生 Responses 流在未启用请求质量重试时，可以实时显示正文和工具调用之前的公开推理摘要。首字时间从请求开始算到首次发出摘要或其他生成内容。已发出摘要后若检查失败，网关会在同一条流中返回 `response.failed`，不会自动补试。没有公开摘要、遇到无法识别的事件或使用 Chat Completions、Messages 时，客户端可能仍需等到检查结束。超限返回 `response_guard_limit`。流式等待期间每 15 秒发送一次 SSE 注释保活。

**拦截后的自动补试** 仅适用于完整结束且尚未交付的回复。每次拦截零推理回复后，网关优先切换到同渠道、同模型下本次请求还没试过的可用账号。最多补试 4 次，受本次请求剩余路由次数限制。通过检查后立即交付。

如果适配器已过滤掉工具回执之前的全部加密推理项，且请求没有其他账号绑定，网关允许换号。每次调用都按目标账号重新核对历史归属，保留工具调用和回执。仍在使用加密历史、带有文件引用或找不到新的可用账号时，网关在当前账号补试。

存储会话、托管工具、响应中断或超限时不触发这项补试。补试保留客户端已有工具回执，已执行的操作不会撤销。补试可能增加等待时间和上游用量。被拦截的尝试单独记录在审计中，不向客户端计费。若最终仍被拦截，通常返回 HTTP 422。已发送心跳或摘要时 HTTP 状态保持 200，错误通过流式协议返回。

**工具调用与任务验收** 网关依据协议中的工具声明、调用事件和客户端显式设置处理工具请求。使用 `tool_choice: "auto"` 时，模型可以只返回文字。用户说“调用某工具”、模型承诺执行操作、回复中出现工具示例，或工具回执中写着“请重试”，均不会单独触发补试、拦截或账号复核。测试结果和文件修改由客户端或项目的验收流程核实。

- Responses 通过 `/responses/compact` 或 `input` 中的 `compaction_trigger` 识别压缩请求。仅靠提示词要求总结的请求按普通对话处理。
- Build 的 Messages 请求沿用客户端声明的会话标识。回放历史推理时，还需匹配助手消息或工具记录。上游未提供搜索词时，Messages 的搜索参数 `query` 留空。
- Grok Web 通过文本模拟客户端工具调用。只有独立、完整且匹配已声明工具的调用才会转交客户端。流式响应中，疑似调用的 XML 会等到文本结束后再解析，夹在说明文字或 Markdown 代码块里的示例按原文返回。

流中断后，客户端重发相同输入时，网关可以参考原请求的停滞记录选路。追加“继续”与追加其他新消息的处理方式相同。

- 仅检查可用的 Build 和 Console 账号，使用生成的两轮历史和三个只读工具核对 `grok-4.7` 续接参数。首测每张表 48 行，明确失败后默认隔 2 小时用 650 行长题复查。若同次检测还出现输入计量由高转低，提前至 15 分钟后优先复查。连续两次明确失败才会在冷却模式下进入已有的模型复核流程。限流、超时、断流和缺少推理摘要均不计错。
- 默认通过一次保留健康记录 24 小时，连续通过两次保留 48 小时。冷却会中断连续通过计数。恢复成功从一次通过重新累计。近期有计量、流式摘要和实际工具调用的长上下文续接可暂缓常规巡检，不清除错题。
- 冷却模式下，参与巡检排序的请求优先使用近期通过的账号，优先期最长为复查周期的四分之一。业务触发复核时，下一次扫描会暂时取消该账号的健康加分。观察模式不改变选号顺序。
- 在冷却模式下，公共 `grok-4.7` 普通新会话优先使用近期巡检通过、尚未到复查时间的 Console 账号。已有会话优先原账号，指定渠道、存储会话和服务端工具仍遵守各自的路由限制。
- 业务空闲时，每个实例最多用一个巡检名额，对基础巡检仍有效的 Build 和 Console 账号进行编程复核。复核提供模拟的 Lua 模块读取结果，核对修复工具的 12 个参数，包括测试报告能证明哪些检查已通过。题目不含前序推理项，无法衡量多轮推理的连续性。复核共用每日预算，不实际执行工具。默认成绩保留 24 小时，答错后最早 2 小时可再测，超时和限流保留原成绩。
- Responses、Chat Completions 和 Messages 请求的审计列表仅在响应明确报告推理用量为零时显示 `0`。字段缺失、旧记录无法确认的零值均显示 `—`。上游未提供推理用量时，Chat 和 Messages 转换也会省略对应的推理明细。单看推理用量无法判断回答或工具参数是否正确。
- 冷却模式下，声明原生 `apply_patch`、`local_shell` 或本地 `shell` 工具的新会话优先使用编程复核通过的账号。自定义函数的名称和描述不参与这项判断。答错只取消编程请求的巡检加分，不触发冷却。编程复核尚无结论时，保留基础巡检的有效性和新鲜度，不因连续通过普通工具题而额外加分。同等条件下，编程和长工具请求优先选缓存中剩余额度比例较高的账号。客户端无需等待复核。
- 对 Build 原生流式 Responses，明确要求调用已声明的函数却只返回文字时，短输入和未请求摘要的响应也可触发独立复核。若上游明确报告 `max_output_tokens`，须有最终用量和至少 256 个正文字符，且未出现工具、拒答或混合输出。单次截断不会触发模型冷却。复核使用新生成的题目，三个工具的参数均需严格符合声明，包括字段名、唯一性和整数类型。
- 仅对内置的两种三工具题，按渠道和题长识别最终输入 Token 档位。高档答对后默认 1 小时可抽查，6 小时内连续两次高档答对，最近一次通过后最多 2 小时享受最高优先级。低档答对保留健康资格，默认 2 小时可抽查。高档转低档答对，15 分钟后优先复查。旧记录和未识别的计量沿用常规排序。普通请求的 Token 数不会改变档位，档位不能单独触发冷却，也不能证明实际模型。
- 如果正常候选中有健康账号，且到期的额度探测均为免费额度，工具续接优先走正常候选。正常候选均不可用时，再尝试免费额度探测。普通请求和付费额度探测维持原有顺序。
- 常规任务排队时，每 8 个巡检名额可抽出 1 个提前抽查。两渠道轮换，交替优先确认首次高档和抽查较早通过的账号。常规队列空闲时可单独抽查。每次通过后最多提前抽查一次，实际执行取决于预算、负载和可用名额。自动生成的巡检题如果完整重复某一历史批次的三个工具及全部参数，计为明确失败。部分匹配仍待判断。普通业务请求不使用这条判定规则。
- 默认每 15 秒调度。业务并发为 0、1–3、4–9、10 及以上时，巡检并发上限分别为 5、3、1、0。健康占比低于 10% 时缩短调度间隔，达到 30% 时并发减半向上取整，达到 50% 或更高的目标占比时最多并发 1。
- 每个 UTC 日默认最多发起 1,200 次主动巡检，消耗上游额度。多个实例共享预算、租约和暂停时间。遇到 402 时，仅该账号延后至少 24 小时再检。遇到 429 时，Build 和 Console 一起暂停至少 15 分钟。两者均遵守更长的 Retry-After。业务触发的后台复核独立运行。它和冷却恢复均不计入主动巡检预算。
- 管理端 `GET /api/admin/v1/settings/pool-inspection` 返回最近一次扫描和本实例运行状态。优秀账号已计入健康储备。可用数扣除冷却、模型不支持和已知额度耗尽的账号，发送前还会检查凭据及可用并发。
- 开启巡检时，常驻和借用名额的冷却复核均遵守共享暂停，重启后也生效。暂停结束后首分钟仅恢复单并发主动巡检。冷却模式下若近期通过的 Console 账号不足 3 个，恢复首分钟优先用长题复测到期的 Console 账号，之后每轮扫描在已用次数为 8 的倍数时也可优先复测 1 个。首次答错仍需确认。冷却复核遇到 402 或 429 时遵守上述规则，失败档位不变。收到 429 的账号至少 1 小时后再复核。
- 冷却到期后，常驻复核任务会优先检查等待最久的账号。开启巡检时，到期复核最多再借用 4 个巡检空位，至少留出 1 个名额用于常规巡检。主动预算耗尽后仍可复核。高负载或限流暂停期间不再借用新名额。管理页展示上次扫描时已到期但尚未领取的任务数，以及本机当前执行的复核数。

## 模型与路由

Build 模型根据每个账号的实际能力动态发现；Web、Console 使用内置目录。管理端“模型路由”展示 Provider 前缀、接口能力和支持账号数；客户端应以 `GET /v1/models` 返回的当前可服务模型为准。

### Grok Build

Build 不使用全局固定模型清单。账号同步会读取上游 `/models`，不同账号、订阅等级或灰度批次可能返回不同模型，网关按账号能力参与调度，不会用单个账号覆盖全局目录。

| 模型 | 类型 | 可用条件 | 网关接口能力 |
| :-- | :-- | :-- | :-- |
| 上游 `/models` 返回的对话模型（例如 `grok-4.5`） | 对话 | 当前账号实际返回 | Chat Completions、Responses、Messages、compact、stored response |
| `grok-composer-2.5-fast` | 对话 | Grok Build OAuth 账号 | Chat Completions、Responses、Messages；即使上游稀疏目录暂未列出，网关也会按 OAuth 会话能力补齐 |
| `grok-imagine-video-1.5` | 视频 | Super/付费 Build 账号 | Videos；Free 或能力未知账号不会获得该路由 |

对话请求会转换到 Build Responses 协议，并保留 Codex、Claude Code 所需的工具、推理、多轮与 Prompt Cache 兼容逻辑。Build 当前不提供图片生成和图片编辑路由。

### Grok Web

Web 使用内置目录并按账号等级过滤；更高等级继承低等级模型。

| 模型 | 类型 | 最低等级 | 网关接口能力 |
| :-- | :-- | :-- | :-- |
| `grok-chat-fast` | 对话 | Basic | Chat Completions、Responses、Messages |
| `grok-chat-auto` | 对话 | Super | Chat Completions、Responses、Messages |
| `grok-chat-expert` | 对话 | Super | Chat Completions、Responses、Messages |
| `grok-chat-heavy` | 对话 | Heavy | Chat Completions、Responses、Messages |
| `grok-imagine-image-lite` | 图像 | Basic | Images Generations |
| `grok-imagine-image-quality-lite` | 图像 | Basic | Images Generations |
| `grok-imagine-image-edit` | 图像编辑 | Super | Images Edits |
| `grok-imagine-video` | 视频 | Super | Videos |

### Grok Console

Console 使用当前版本内置目录。对话为无状态转发；图片、视频和语音使用 xAI 标准资源接口。
Console 推理访问 `console.x.ai`，账号身份与额度同步访问 `grok.com`；两者都遵循 Console 账号的出口绑定。

| 模型 | 类型 | 网关接口能力 |
| :-- | :-- | :-- |
| `grok-4.20-0309-non-reasoning` | 对话 | Chat Completions、Responses、Messages |
| `grok-4.20-0309-reasoning` | 对话 | Chat Completions、Responses、Messages；模型会推理，但上游不接受可配置 `reasoningEffort` |
| `grok-4.20-multi-agent-0309` | 对话 | Chat Completions、Responses、Messages |
| `grok-4.5` | 对话 | Chat Completions、Responses、Messages |
| `grok-4.7` | 对话 | Chat Completions、Responses、Messages |
| `grok-4.3` | 对话 | Chat Completions、Responses、Messages |
| `grok-build-0.1` | 对话 | Chat Completions、Responses、Messages |
| `grok-imagine-image` | 图像、图像编辑 | Images Generations、Images Edits |
| `grok-imagine-image-quality` | 图像、图像编辑 | Images Generations、Images Edits |
| `grok-imagine-image-2.0` | 图像、图像编辑 | Images Generations、Images Edits |
| `grok-imagine-video` | 视频 | Videos |
| `grok-imagine-video-1.5` | 视频 | 视频生成，包括 Free Console 账号 |
| `grok-voice-latest`、`grok-voice-think-fast-2.0`、`grok-voice-think-fast-1.0` | 语音 | TTS 和 Realtime WebSocket 代理 |
| `grok-stt` | 语音 | STT 和 OpenAI 兼容的音频转录 |

同一个 Console 图片模型的生成与编辑能力会聚合展示为一条逻辑模型，不需要创建 `-edit` 模型副本。

公开模型名通常不带 Provider。内部路由使用 `Build/`、`Web/` 或 `Console/` 前缀；带前缀名称可显式限定来源。

Web 可与对应的 Build、Console 建立一对一弱关联。关联只共享匿名出口身份和来源展示，不合并凭据、额度、健康、冷却、并发、模型能力或计费。

### Codex、Claude Code 与 Prompt Cache

Responses 与 Messages 支持流式、工具、推理、多轮会话和 compact。客户端会话信号会保持稳定，用于 Grok Build Prompt Cache 亲和；实际命中仍要求上游账号兼容且请求前缀未变化。同一网关实例内，仍可解密的 `g2a_compact_v1` 摘要在 session / PromptCacheKey 漂移后也会展开；带该前缀但无法解码的 blob 会返回 400。其他 compact blob 作为上游原始状态转发时会保留原始 `encrypted_content`；若 Build 拒绝，该错误会原样返回客户端。

Responses 与 Chat Completions 按 OpenAI 语义报告输入总量；Messages 按 Anthropic 语义分开报告未缓存输入和缓存读取。审计保留输入总量与缓存部分，用于计费对账。

**会话绑定与推理复用**  Build 和 Console 在续接时优先使用原账号，前提是该账号仍然可用。建议每段会话使用独立且稳定的 `prompt_cache_key`。缺少会话标识时，首句相同的独立新请求可以重新选号。

加密推理按上游端点和团队隔离，缺少团队 ID 时按账号隔离。对于客户端回传的推理，每个进程只保存最近 32,768 个不同的归属指纹。换号、进程重启或指纹过期后，网关会跳过无法确认归属的加密推理，保留普通消息、工具调用和工具结果。对于这些被跳过的推理，最后一条客户端工具结果之前的摘要不会再转成助手消息。其后的可读摘要和无工具结果时的可读摘要仍会保留。`reasoning_history_filtered` 日志中的 `tool_summaries_skipped` 和 `tool_summary_bytes_skipped` 分别记录省略的旧摘要条数和文本字节数。

Build 处理纯摘要或在上游拒绝加密推理后重试时，也会跳过最后一条客户端工具结果之前的旧摘要。启用推理复用后，如果同一 `call_id` 对应的工具类型、名称或参数发生冲突，Build 会跳过这组缓存。只有工具结果时，仍可用匹配的调用 ID 补回缺失的调用。若对应位置已有不同的加密推理，或仅凭重复的助手文本无法确定轮次，Build 会保留客户端历史，跳过该组回放。

Build 的 Responses、Chat 和 Messages 只为网关选定交付且上游已完成的回复写入推理缓存。被拦下的回复不会进入重试历史。关闭 `routing.reasoningReplayEnabled` 会同时停用原生回放和 Chat、Messages 的工具推理缓存，客户端自行提供的历史仍按归属规则处理。

## API

推理接口使用客户端密钥：

```http
Authorization: Bearer g2a_xxx_xxx
```

| 方法 | 路径 | 用途 |
| :-- | :-- | :-- |
| `GET` | `/healthz`、`/readyz` | 存活与就绪检查 |
| `GET` | `/v1/models` | 当前可服务模型 |
| `POST` | `/v1/responses` | Responses JSON/SSE |
| `POST` | `/v1/responses/compact` | 压缩支持的 Response 会话 |
| `GET`、`DELETE` | `/v1/responses/{id}` | 查询或删除 stored response |
| `POST` | `/v1/chat/completions` | Chat Completions JSON/SSE |
| `POST` | `/v1/messages` | Anthropic Messages JSON/SSE |
| `POST` | `/v1/images/generations`、`/v1/images/edits` | 生成或编辑图片 |
| `POST`、`GET` | `/v1/videos/*` | 创建和查询视频任务 |
| `POST` | `/v1/tts`、`/v1/audio/speech`、`/v1/audio/tasks` | 语音合成 |
| `POST` | `/v1/stt`、`/v1/audio/transcriptions` | 音频转录 |
| `GET` | `/v1/stt`、`/v1/realtime` | 代理语音 WebSocket 会话 |
| `GET` | `/v1/media/images/{asset_id}`、`/v1/media/videos/{asset_id}` | 读取归档媒体 |

stored response 和 compact 取决于最终 Provider。登录管理端后可在 `/docs` 查看当前模型与调用示例；仅在 `server.swaggerEnabled: true` 时提供 Swagger。

`/v1/audio/transcriptions` 支持 `json`（默认）、`verbose_json` 和 `text`。视频编辑与延长按实际路由校验 Console `grok-imagine-video`，对外模型名仍可自定义。金额计费以网关能够可靠测量的官方计价单位为准：TTS 按输入字符数预留并结算，REST 与流式 STT 按成功响应返回的实际音频时长结算。STT 时长只能在请求完成后获得，因此并发中的请求可能使有限额 Key 短暂超过金额上限。Realtime、视频编辑与延长，以及未收录官方定价的自定义路由当前记录为“未计费”，保持可调用且不消耗金额额度。

客户端密钥支持模型白名单，以及可选的 RPM、并发、用量和截止日期限制。

```bash
curl http://127.0.0.1:8000/v1/responses \
  -H "Authorization: Bearer g2a_xxx_xxx" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "your-model",
    "input": "用三句话解释量子隧穿。",
    "stream": true
  }'
```

## 出口与 Cloudflare

出口节点按 Build、Web、Console 或 Web 资源隔离。管理端支持：

- HTTP、HTTPS、SOCKS4/4A、SOCKS5/5H、Resin、Trojan、VLESS、Shadowsocks 与 VMess
- 隧道协议支持 TCP、WebSocket 和 TLS，未实现的传输形态会在导入时拒绝
- 订阅和文本/Base64 导入
- 批量探测、筛选、删除、分配与均衡
- 按作用域配置无回退、直连或固定节点
- 代理池模式，单次连接失败不会触发全局冷却
- 固定代理传输失败后立即复测；同节点复测自动合并，后续绑定请求限时等待并在恢复后快速重试
- 可选的[出口质量守护程序](./tools/egress-quality-guard/README.zh-CN.md)，支持逐节点模型探测、防误杀隔离和自动恢复；通过内置的 `quality-guard` Compose profile 按需启用
- 代理用户名包含 `{account}` 的节点会被识别为租约级节点：被动审计异常只会临时移出对应的账号租约，冷却后固定使用同一账号和节点复测，复测异常会续期；若 sidecar 不可用，已到期的隔离不会继续阻断路由，避免孤儿状态永久卡住账号。共享节点始终不会因此停用，也不会暴露渲染后的代理身份。普通固定 sticky 会话仍可按独立节点管理

Hysteria 与 TUIC 暂未支持。FlareSolverr 仅接受 HTTP/SOCKS 代理地址，因此自动刷新 Clearance 暂不能直接使用隧道分享链接。

首次启用时只需在 `config.yaml` 中增加 `qualityGuard` 并启动 profile。主程序会自动创建并稳定复用不可导出的系统探测身份：

```yaml
qualityGuard:
  enabled: true
  model: "grok-4.6"
  # 结合非空推理文本、摘要或达标的密文判断，单看正数推理用量不足以放行。
  # 已结束的流如果只有用量、没有可交付内容，会在允许重试时换账号。
  requestRetry:
    enabled: true
    maxAttempts: 6
    retryBudget: 45s
    holdTimeout: 30s
    minOutputTokens: 8
    lateTextMinOutputTokens: 4
    onExhausted: fail_closed # fail_open | fail_closed
    # 首次确认缺 thinking 或吞吐降智（soft/hard/burst）时立即禁用账号。
    autoDisable: true
    accountCooldown: 12h
    idleAccountCooldown: 15m
```

`requestRetry` 在网关处理请求时生效，独立于 sidecar 的探测和隔离。开启 `enabled` 或 `autoDisable` 都会启用请求内质量检测，两项默认关闭。当正文达到 `minOutputTokens` 且缺少推理证据时，网关会在可安全重试的情况下换账号。尝试耗尽时，`onExhausted` 决定返回 `503 quality_degraded` 或交付暂存的有效内容。只有用量的空回复不能作为回退结果。

**重试时间预算**  对启用质量检测的流式请求，网关用本次请求已耗时除以已发起的尝试次数，估算再试一次需要多久。预计总耗时超过 `retryBudget`（默认 45 秒）时，网关停止换号和同账号工具补试，记录 `quality_retry_budget_exhausted`，沿用原有的尝试耗尽处理。首轮和已开始的生成会继续，实际等待可能超过 45 秒。前两次共用 24 秒时，预计第三次需要 12 秒，仍可重试。若第一次就用了 40 秒，网关会跳过下一次尝试。设为 `0s` 可关闭时间估算。次数限制和质量检查仍然生效。

**推理证据与正文速度**  纯文本流的密文默认至少需要 `max(256, reasoning_tokens × 4)` 字节。只有正数用量时，正文达到 `minOutputTokens` 或推理达到 80 个 token 会触发复核。低于门槛的非空密文也会触发复核。仅在完整结束、推理至少 80 个 token、正文估算或扣除推理后的输出达到 `minOutputTokens` 时才判断异常速度。首段到末段正文不足 2 秒，且只有密文证据，或有可见推理且推理占总输出至少 80%，会触发复核。有非空推理文本或摘要的回复在正文持续输出满 2 秒后可以提前交付。

**仅有密文证据的纯文本回复**  网关先暂存流式事件，等上游结束后再用最终报告的推理 token 数核对密文长度。中途上报的用量、正文持续 2 秒或达到 `holdTimeout` 都不会单独触发放行。密文不足时在交付前按原规则决定是否换号重试。通过检查后原样交付，客户端看到首段正文的时间会推迟。实际工具调用和混合输出保留原有交付策略。缓冲超过 4 MiB 时，默认的 `fail_closed` 会拦下本次尝试。显式配置 `fail_open` 时允许提前交付，后续继续复核账号。

**Build 账号复核**  命中上述规则的完整回复在交付前沿用安全重试策略。网关先将账号移出候选池，至少 1 分钟后由后台复核，即使开启 `autoDisable` 也不会仅凭这些信号停用。后台每分钟最多取 4 个到期账号，每个账号最多发两次独立的 `grok-4.7` 请求，消耗该账号额度。先核对随机算术题答案，再核对非空推理证据、唯一的 `add` 调用和两个参数。两次检查固定使用同一账号，不携带用户历史，也不执行工具。两项都通过才恢复。答错或工具校验失败按 `accountCooldown` 冷却，无法判定时通常 3 分钟后再试，已有上游限制优先。可查 `quality_verification_requested`、`thinking_verification` 和 `thinking_recovery_restored`。通过探测不能证明实际模型身份或任意用户任务的正确性。

**Console 账号冷却**  标记为缺少推理的 Console 账号按原冷却时间到期，届时可重新参与普通选号和绑定原账号的续接，不进入 Build 复核队列。下一次请求成功后清除过期标记。已停用的账号仍保持停用，认证、额度和模型限制继续生效。

开启请求内质量检测后，原生 Responses 的各个有效推理档位都检查纯文本短回复和纯客户端工具调用。即使首段正文很早就到达，网关也会等待本次响应的推理证据或最终用量。如果上游明确报告零推理，输出达到 `lateTextMinOutputTokens` 且低于 `minOutputTokens`（默认 4–7 个 token），网关在允许重放时最多换一个账号。这条规则保留账号资格。再次命中时，`fail_closed` 返回 503，`fail_open` 允许交付短回复。用请求 ID 查询应用日志中的 `quality_short_response_delivered`，可以查看这类 200 响应的判定规则。

启用请求内质量检测时，若 Build 工具续接未过滤加密推理历史，因明确零推理而被拦截的账号会在下一次转发前立即按 `accountCooldown` 冷却，包括最后一次失败的账号。开启 `autoDisable` 时会直接停用。后续账号成功或请求中断都不会撤销已生效的处理。默认情况下，三个不同账号确认失败后停止本次续接，尝试预算更小时提前停止。可用 `quality_continuation_failure` 查看累计失败账号数，用 `quality_degraded_cooldown` 核对冷却时长。

**限制相同工具结果的重复提交**  启用请求内质量检测时，若同一次 Build 流式 Responses 工具续接中至少两个不同账号被判定为零推理或观察超时，且最终因此拒绝交付，网关会暂停相同请求 3 分钟。仅适用于有明确会话、允许跨账号重试且末尾为工具结果的请求。客户端收到 `503 quality_degraded` 和 `Retry-After`。重复提交不会延长暂停，也不会使用其他账号。观察超时仍沿用原有账号短暂暂停规则。

每个进程最多保存 2,048 条记录，按客户端密钥、上游模型、会话和完整 JSON 正文区分。更换请求 ID 不影响判定。提交新工具结果、修改输入或开启新会话即可继续。日志 `quality_continuation_pause_started` 对应首次暂停，`quality_continuation_paused` 对应本地拦截。多实例之间不共享记录，重启后清空。

排查 Build 原生 Responses 流式工具调用时，按 `request_id`、`account_id` 和 `quality_attempt` 对照 `responses_output_shape` 与 `quality_degraded_retry`、`quality_degraded_rejected` 或 `quality_retry_delivered`。首次成功也会记录输出。上游返回结束事件时 `output_terminal=true`，即使网关在读到 EOF 前关闭了流。推理用量 `output_reasoning_tokens` 为 `null` 表示没有可用计数，只有数值 `0` 表示明确零推理。

`tool_checks` 检查兼容转换前的函数调用，使用实际发给上游的工具声明。新增字段不记录工具名、参数值、调用 ID 或工具结果。

- 同一请求中，相同的非零 `batch_group` 表示按顺序比较的函数名和 JSON 参数相同。比较忽略调用 ID、空白和对象字段顺序，保留数字写法。`0` 或缺失表示未分组。`repeated_history_calls` 统计历史中已有工具返回的相同调用。
- `invalid_arguments` 统计无法解析为 JSON 对象的参数。`undeclared` 统计未声明的函数。`schemas_checked` 记录参与顶层检查的调用数。检查项包括必填字段、额外字段、简单类型和标量枚举或固定值。`partial=true` 表示调用信息不完整，`request_inspected=false` 表示没有比对请求。
- `last_result_matches` 统计 `last_result_compared` 个顶层数字或单个词元字符串中，有多少在最近一次函数返回的文本中独立出现。命中可能只是巧合，计算得到的正确值也可能从未出现。这些统计只供排查，不参与交付、重试或账号冷却。

管理页面的“自动停用降智账号”控制 `autoDisable`。开启后，首次确认缺少推理或命中异常速度规则就会禁用账号。有推理证据的回复豁免速度惩罚。上下文压缩豁免两类惩罚，图像和视频请求、指定出口的探测会跳过请求内质量检测。绑定账号的后续请求和声明服务端工具的请求不能跨账号重试。Grok TUI 客户端工具调用在所有推理档位都检测显式零推理结果。

```bash
docker compose --profile quality-guard up -d --build
```

曾使用预览版 `clientKeyID` 配置的现有部署可以直接升级：该字段会被兼容读取但不再使用，可安全删除；原来手工创建的探测 Key 不会被程序擅自删除。

后续修改该配置时，执行 `docker compose --profile quality-guard restart grok2api egress-quality-guard` 使基础配置重新加载；管理页面中的策略调整仍支持热加载。

普通的 `docker compose up -d` 不会启动守护程序，也不会产生主动探测流量。sidecar 只从主程序获得权限受限的内部凭据，不保存或使用管理员密码。启用自动隔离前请先阅读上面的详细说明。

Resin 用户名支持 `{account}`：

```text
socks5h://Default.{account}:RESIN_PROXY_TOKEN@resin:2260
```

占位符会替换为稳定的匿名身份。已关联的 Web、Build、Console 可共享该身份，不直接使用 Token 或 Email。

如需自动维护 Web/Console Cloudflare Clearance：

```bash
docker compose --profile flaresolverr up -d
```

随后在 **运行设置 → 媒体与网络 → Clearance** 填写 `http://flaresolverr:8191`，并选择一种托管模式：

- `FlareSolverr` 按配置周期主动刷新固定出口中过期的 Clearance。
- `按需刷新` 不按时间淘汰最后一次成功的 Clearance，只在上游明确拒绝并将其标记失效后重新求解；后台定时任务不会在该模式下启动浏览器。

`手动维护` 始终不会调用 FlareSolverr。按需模式允许首次请求不携带托管 Clearance；若被 Cloudflare 拒绝，下一次租约会执行一次经过并发去重的求解。

Web、Console、手动刷新和定时维护共用一个浏览器任务名额。连接同一 Redis 运行时的网关副本也共用这个名额。名额占用时，其他出口可沿用仍然可用的缓存，必须新开浏览器的推理请求会返回 503。浏览器刷新失败后退避 30 秒。如果请求中断且无法确认远端已结束，名额会保留到本次刷新超时再加 30 秒。

宿主机出现磁盘拥堵时，可先切到 **手动维护** 来停止新的浏览器任务。已在运行的任务仍由 FlareSolverr 管理。可选 Compose 示例为该容器设置了 1 核 CPU 和 256 个进程／线程的上限。独立部署的 FlareSolverr 需要在其自身的 Compose 服务中设置并重新部署才会生效。

出口层只重试可以确认发生在请求提交前的连接故障，不会重放已经提交的生成请求、认证失败、额度耗尽或上游限流。

固定代理进入冷却后会立即触发一次独立连通性复测。同一节点的并发故障只启动一个探针；后续绑定请求最多等待 5 秒，复测健康后重新读取节点状态并继续，不健康则保持原冷却。代理池每次获取新隧道，单个旋转出口失败不会让整个池进入冷却。完整设计与安全边界见[即时故障复测与限时重试](./backend/internal/infra/egress/FAILURE_RETRY.md)。

## 配置与部署

`config.yaml` 保存启动配置；Provider 和运维参数由管理端维护，未标记“重启生效”的设置支持热加载。

**Build 工具续接只返回文字时重试一次**

启用 `qualityGuard.requestRetry.enabled` 并使用支持推理的模型。这项功能独立于上面的历史格式实验。仅当客户端确定还需要调用函数时，才在本轮流式 `POST /v1/responses` 请求中加入以下字段。允许用文字收尾时，省略重试标记。

```json
{
  "stream": true,
  "store": false,
  "tool_choice": "auto",
  "client_metadata": { "grok2api_tool_retry": "auto" }
}
```

`tools` 只声明客户端函数，`input` 提供完整历史，末尾为已配对的 `function_call_output`。服务端保存的会话和托管工具不参与重试。符合条件的请求不会自动补入搜索工具。

| `client_metadata.grok2api_tool_retry` | 纯文字回复的处理 |
| --- | --- |
| 省略或未知值 | 关闭此项补试。仅设置顶层 `tool_choice` 为 `"auto"` 不会启用补试。 |
| `"auto"` | 沿用原始请求正文和工具选择策略补试一次。 |
| `"required"` | 仅在补试时将 `tool_choice` 改为 `"required"`。 |

首发在交付前完整结束、推理 token 大于零且只有一条助手文字消息时，网关可在剩余预算内用同一账号和会话补试一次。它使用新幂等键，不把首发文字追加到请求中。已出现工具事件、协议级拒绝或超出 `holdTimeout` 时跳过此项补试。首发用量以 `tool_choice_retry` 记录，同名日志中的 `retry_tool_choice` 标明策略。

等待首发完成会延迟输出，补试会额外消耗额度。网关按协议事件判断，普通文字中的拒绝、完成声明或模拟调用都可能被视作文字。补试仍可能返回文字、重复旧任务或给出错误参数。客户端应在执行前核对待办任务、调用 ID 和参数，只执行通过校验的原生调用。

| 场景 | 数据库 | 运行态 | 媒体 |
| :-- | :-- | :-- | :-- |
| 单实例 | SQLite | Memory | 本地目录 |
| 多实例 | PostgreSQL | Redis | 共享且可读写的目录 |

多实例需要为每个副本设置唯一的 `deployment.instanceID`，统一使用同一个 `clusterID`；只有媒体目录已正确共享时才设置 `sharedMedia: true`。

PostgreSQL 凭据可以通过环境变量注入，无需写入 `config.yaml`：

```bash
GROK2API_DATABASE_URL='postgresql://user:password@host:5432/grok2api?sslmode=require' docker compose up -d
```

非空的 `GROK2API_DATABASE_URL` 会覆盖 `database.postgres.dsn` 并自动选择 `postgres`；空值不会覆盖 YAML。支持 `postgres://` 和 `postgresql://`，SQLAlchemy 的 `postgresql+asyncpg://` 会返回格式迁移提示。程序不会隐式读取通用的 `DATABASE_URL`；平台只提供该变量时，可在部署清单中显式映射为 `GROK2API_DATABASE_URL: "${DATABASE_URL}"`。数据库配置优先级为：内置默认值 < `config.yaml` < `GROK2API_DATABASE_URL`。当前 CLI 没有数据库覆盖参数。

### 反向代理后的客户端 IP

请求审计会记录规范化的客户端 IPv4 或 IPv6 地址。客户端直连 grok2api 时无需额外配置；经过 Nginx 等反向代理时，需要同时配置代理和 grok2api：

1. 在 Nginx 中转发标准客户端 IP 请求头：

```nginx
location / {
    proxy_pass http://127.0.0.1:8000;

    proxy_set_header Host $host;
    proxy_set_header X-Real-IP $remote_addr;
    proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
    proxy_set_header X-Forwarded-Proto $scheme;
}
```

2. 在 `config.yaml` 中仅信任 Nginx 的实际地址或隔离网络：

```yaml
server:
  trustedProxies:
    - "127.0.0.1"
```

使用 Docker 时，grok2api 看到的对端可能是网桥网关或另一个容器，而不是 `127.0.0.1`。配置前可查询 Compose 网络：

```bash
docker network inspect grok2api_default \
  --format '{{(index .IPAM.Config 0).Subnet}}'
```

例如隔离网络返回 `172.20.0.0/16` 时，可以将该 CIDR 配置为可信代理。不要使用 `0.0.0.0/0` 或 `::/0`；grok2api 会拒绝不受限的可信代理范围。未配置 `trustedProxies` 时，所有转发头都会被忽略，审计记录 TCP 直连对端地址，从而避免客户端伪造 `X-Forwarded-For`。

如果 Nginx 前还有 Cloudflare，应先使用 Cloudflare 官方代理网段和 `CF-Connecting-IP` 正确配置 Nginx real-IP 模块，不要信任任意来源提供的 `CF-Connecting-IP`。修改 `server.trustedProxies` 后需要重启 grok2api；修改 Nginx 配置后需要重新加载 Nginx。

重要的可选设置：

- `audit.ledgerMode`：`observe` 仅报告账本故障；`enforce` 可暂停新推理以保护计费准确性。
- `routing.accountIsolatedConnections`：为外部 L4 或按连接哈希的负载均衡器按账号拆分出站 TCP/HTTP 连接池。默认关闭，因为会增加连接数、TLS 握手、内存和文件描述符占用。
- `routing.segmentedSelectorEnabled`：默认对至少 3000 个可用账号的大号池启用，限制动态并发读取规模，同时保留额度/等级优先级、会话粘性、完整选号回退与原子门禁。
- `routing.autoAssignMaxNodeShare` / `routing.autoAssignMaxMigrationShare`：可选的大号池保护。`0`（默认）保持历史行为：不健康节点上的 auto 账号会一次性迁走，容量/再均衡仍最多 200 次。仅在隔离一个节点会把大量账号压到最后几个健康出口时，才设为 `0.05`–`1`。环境变量 `GROK2API_AUTO_ASSIGN_MAX_NODE_SHARE` 与 `GROK2API_AUTO_ASSIGN_MAX_MIGRATION_SHARE` 可覆盖 YAML。
- Build 响应头超时和精确匹配的 403 失效规则支持热加载。
- “同步最新版本”会填入网关当前版本已验证的 [Unified Grok Build CLI](https://docs.grok.com/build/whats-new) 版本和 User-Agent，保存后生效。升级网关不会覆盖已有设置。

## 生产检查

- 使用 HTTPS，并启用 `auth.secureCookies`。
- 公网部署保持 Swagger 关闭。
- 使用强密钥并妥善备份；不要提交凭据、Cookie、账号导出或数据库。
- 备份 `config.yaml`、数据库和媒体目录。
- 多实例同时使用 PostgreSQL、Redis 与共享媒体。
- 公网服务前置反向代理与访问控制。

## 开发验证

```bash
cd backend
go test ./...
go test -race ./...
go vet ./...
go build ./cmd/grok2api
```

```bash
cd frontend
pnpm install --frozen-lockfile
pnpm lint
pnpm build
```

修改公开 API 注释后重新生成 Swagger：

```bash
make swagger
```

## 相关文档

- [English README](./README.md)
- [后端说明](./backend/README.md)
- [前端说明](./frontend/README.md)
