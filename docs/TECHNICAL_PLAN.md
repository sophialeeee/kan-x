# 多账号群组消息平台：技术方案

> 状态：已评审通过，作为当前实现基线。实现过程中如发现题面协议冲突或重要边界缺失，会同步修订本文。
>
> 用户已要求覆盖全题。本方案覆盖 A、B、C1、C2、C3；C2 提供可选 Claude 适配器，只有显式设置数据外发开关并配置 API Key 才会调用 Anthropic。外部协议缺少幂等能力的操作无法承诺“任意崩溃点都自动 exactly-once 恢复”；这些边界与范围取舍列在第 11、12 节。
>
> 当前代码覆盖和已跑验收场景见 [REQUIREMENTS_COVERAGE.md](REQUIREMENTS_COVERAGE.md)。本地 Mock 已提供入站重复、限流、504 延迟落地、Agent 协议响应与审计 verdict 控制；其他尚未提供的故障注入场景在覆盖清单中明确列出。

## 1. 项目目标与范围

实现一个本地可启动、可重复演示、服务重启后能恢复工作的全栈系统，包含：

- 服务账号状态、登录权限、群和成员管理。
- 网关 HTTP/SSE 接入、可靠消息时间线、实时 WebSocket 推送。
- 异步建群、退群、消息发送、限流恢复和未知结果对账。
- Agent 工具调用循环、审计、幂等、运行明细和中断恢复。
- 定时消息序列、变量预检、步骤排期和运行恢复。
- React 控制台页面 1–5。
- 本地消息网关与 Agent 模拟服务，具备持久事件、正常闭环和主要故障注入；未实现的 Mock 故障场景列于覆盖清单。

当前实现覆盖 A、B 和 C1/C2/C3。C2 的 Claude 服务与 Mock Agent 协议一致；本地 Mock 仍为默认实现，外发必须在运行环境中明确开启。

## 2. 技术决策

| 层                  | 选择                                          | 用途                                                             |
| ------------------- | --------------------------------------------- | ---------------------------------------------------------------- |
| monorepo / 包管理   | pnpm workspaces                               | 共享类型与 schema，统一开发命令                                  |
| API / worker        | Node.js LTS、TypeScript、Fastify              | API 提供 REST/WebSocket；独立 worker 执行持久任务与 SSE consumer |
| 校验                | Zod                                           | HTTP 入参、Agent 协议和环境变量校验                              |
| 数据库              | PostgreSQL                                    | 唯一事实来源、事务、任务队列、事件历史                           |
| DB 访问 / migration | Kysely + PostgreSQL driver、Kysely migrations | 类型化 SQL、显式事务、可重复迁移                                 |
| 实时推送            | `ws`                                          | 认证后的 WebSocket 事件与断线补发                                |
| 网关 SSE 客户端     | Node fetch + SSE parser                       | 连接、断线重连、按持久检查点补拉                                 |
| 前端                | React 18、TypeScript、Vite                    | 管理控制台                                                       |
| 前端数据层          | TanStack Query、React Router                  | API 缓存、页面路由和请求状态                                     |
| 本地环境            | Docker Compose                                | PostgreSQL 与模拟服务一键启动                                    |

第一阶段不引入 Redis、Kafka 或外部队列。任务队列、锁、事件记录和补发游标均由 PostgreSQL 承担，减少本地启动依赖，同时让任务状态天然可恢复。独立 worker 进程通过短事务、可续租的租约和 `FOR UPDATE SKIP LOCKED` 领取工作；外部 HTTP 调用不放在数据库事务中。每次领用都有递增 fencing generation，旧 worker 即使迟到也不能覆盖新 worker 已提交的状态。租约不能撤销已经发出的远程请求，因此所有非幂等操作还必须遵循第 5.5 节的对账规则。

## 3. 总体架构

```text
React 控制台
  ├─ REST：登录、查询、命令、序列和 Agent 运行详情
  └─ WebSocket：全局有序事件、断线补发
          │
Fastify API
  ├─ Auth 与权限
  ├─ Accounts、Groups、Messages、Sequences、Agent Runs
  └─ WebSocket gateway：从 PostgreSQL 事件日志补发并广播
          │
Durable Worker
  ├─ 建群、退群、发送、序列、Agent jobs
  ├─ Gateway SSE consumer（由 PostgreSQL lease 选出单一 active consumer）
  └─ 媒体下载与保留期清理（受限目录、持久重试、运行中 Agent 引用保护）
          │
PostgreSQL ── Mock Gateway（HTTP + SSE，独立持久化 schema）
          ├── Mock Agent（默认 tool-use 服务，独立持久化 schema）
          └── Claude Agent（可选 Messages API 适配器，通过 `AGENT_URL` 切换）
```

PostgreSQL 是业务状态的事实来源。HTTP 请求只负责校验权限、写入命令记录或创建任务，再返回题目规定的 `202` / `201`。worker 负责与外部服务交互并持久化每一步结果。所有外部副作用均先有本地意图记录，之后才允许发请求。

## 4. 仓库结构

```text
.
├── apps/
│   ├── api/                    # Fastify REST + WebSocket
│   ├── worker/                 # 持久任务 workers、Gateway SSE consumer
│   └── web/                    # React + Vite 控制台
├── services/
│   ├── mock-gateway/           # 题目 2.1：HTTP API、SSE、媒体接口、故障注入
│   ├── mock-agent/             # 题目 2.2：tool-use 协议、审计与故障注入
│   └── claude-agent/           # C2：Claude Messages API 协议适配
├── packages/
│   └── contracts/              # 共享 API 类型、Zod schemas、事件类型
├── db/
│   ├── migrations/             # 业务 schema 的版本化 migrations
│   └── seeds/                  # admin、viewer、服务账号和演示数据
├── docs/
│   └── TECHNICAL_PLAN.md       # 评审通过后归档的本方案
├── scripts/                    # 本地开发、演示场景、数据重置脚本
├── docker-compose.yml
├── pnpm-workspace.yaml
├── .env.example
└── README.md
```

API、worker 和两个模拟服务各自有清晰的启动入口，但共享同一开发仓库和类型包。模拟服务的数据存于独立 schema，服务重启后保留网关事件历史、消息和 Agent run session；业务 API 不直接读写这些 schema，而是像真实外部服务一样调用 HTTP/SSE。开发环境可共用一个 PostgreSQL 实例，但使用独立 schema 和连接配置。

## 5. 持久化模型与关键约束

表名为建议名，建立骨架时可按实际 migration 需要微调。

### 5.1 核心业务表

- `accounts`：状态、`platform_user_id`、`rate_limited_until`、更新时间和版本号。
- `account_transitions`：每次状态变化的来源、前后状态和时间，便于审计与恢复。
- `groups`：本地 ID、网关 ID、创建者、状态、Agent 与自动 kick 开关。
- `group_members`：群、账号（外部成员时可空）、平台用户 ID、角色、入群与离群时间。`(group_id, platform_user_id)` 唯一。
- `messages`：每个本地时间线项目一行，含网关 msg ID、client msg ID、发送者、文本、`sent_at`、接收时间、是否自有、投递状态和错误码。网关 msg ID 与 client msg ID 分别建立合适的唯一约束。
- `message_send_attempts`：发送尝试编号、意图状态、调用时间和结果；用于崩溃后识别不确定请求，不直接靠进程内状态判断是否可重试。
- `account_operations`：账号级控制操作及租约；串行化同一账号的发送队列和 connect/disconnect，disconnect 处理中阻止新发送。
- `message_versions`：消息时间线的版本快照，记录 `valid_from_seq`、排序时间、稳定本地 message ID 和本页需显示的字段，支持 `asOfSeq` 快照游标。
- `gateway_events`：原始网关事件、全局 event ID、事件类型、接收时间和处理状态；event ID 唯一。
- `gateway_checkpoints`：SSE 安全恢复游标和处理水位。

### 5.2 任务、序列和 Agent 表

- `jobs` / `job_steps`：持久化建群、退群及其他长任务；包含租约、重试时间、步骤状态和 `errors[]` 来源数据。
- `worker_leases`：SSE consumer singleton lease、lease generation 和续租时间。
- `sequences` / `sequence_steps`：序列定义和步骤模板。
- `sequence_runs` / `sequence_run_steps`：运行状态、当前步骤、变量快照、来源、排期和关联消息。
- `agent_runs`：群、状态、结束原因、summary、活跃时间预算和触发消息。
- `agent_steps`：每轮 turn、工具名与参数、结果摘要、审计结论、协议错误和截断后的原始响应。
- `agent_transcripts`：每个 run 的完整 Anthropic Messages 形状历史，用于同一 `runId` 中断续跑。
- `agent_turn_attempts`：持久化每次 turn 的请求快照、超时截止时间、响应原文和 attempt 状态；恢复时能丢弃迟到响应并把不确定 turn 按超时协议收敛。
- `agent_tool_executions`：工具调用意图、执行结果和幂等键；`(run_id, idempotency_key)` 唯一。
- `pending_agent_triggers`：正在运行时抵达的非自有消息，run 结束后合并启动下一个 run。

### 5.3 登录与实时事件表

- `users`：预置 admin、viewer，密码用 Argon2id hash 保存。
- `auth_sessions`：会话有效期、撤销时间和 refresh token 轮换状态。
- `refresh_tokens`：只保存 token hash，记录使用和替换关系，以识别重放并撤销整个会话。
- `access_tokens`：短期 opaque token 的 hash、过期和撤销状态，支持 logout 立即失效。
- `ws_events`：已提交的业务事件及全局 `seq`；用于 WebSocket 广播和 `sinceSeq` 重放。
- `ws_event_counter`：单行全局序号计数器；在每个写事务内锁行、分配 seq 并写事件，保证提交顺序与 seq 顺序一致。

### 5.4 数据不变量

1. 账号状态变更、终态副作用、相应的 `ws_events` 在同一数据库事务内提交或回滚。
2. 一个群最多一个 `running` 的 Agent run 和一个 `running` 的 sequence run；由 PostgreSQL 部分唯一索引或锁保证，多实例也有效。
3. 一个 `(group_id, gateway_msg_id)` 只对应一条时间线记录；自有消息的 `message_sent` 和 `message` 事件归并至同一行。
4. 成功或可能成功的外部调用在发送前必须有持久的执行意图。租约过期后先做外部状态对账，再决定是否重试。
5. WS 事件与对应业务变更同事务写入。`seq` 采用事务内锁定的全局计数行分配，避免并发事务提交顺序与序号顺序倒置。
6. 不把网关、Agent 或 WebSocket 客户端状态作为唯一状态来源；重启时从数据库和外部对账结果恢复。
7. 远程 HTTP 与数据库不能原子提交。仅当外部协议提供幂等键或查询/状态对账能力时，才能自动恢复可能已生效的操作；否则必须停在显式 unknown/failed 状态并报 inconsistency，不能盲目重试。

### 5.5 外部副作用恢复矩阵

| 操作                 | 恢复依据                                                   | 恢复策略                                                                          |
| -------------------- | ---------------------------------------------------------- | --------------------------------------------------------------------------------- |
| connect / disconnect | 同账号 connect 返回稳定 ID；disconnect 可重复调用          | 可重试，完成后 CAS 本地状态                                                       |
| send                 | `clientMsgId` 查询、`message_sent` / `message_failed` 事件 | 先等请求 deadline 与收敛窗口，再查询；只在确定未落地后重试一次                    |
| join                 | `ALREADY_MEMBER`、成员列表、`member_joined`                | 对账后安全重复 join；超过 10 秒失败                                               |
| leave / kick         | 网关成员列表、成员事件                                     | 先判断目标是否仍在成员列表；已移除视为成功，收敛后再决定是否重试                  |
| invite               | 新 invite 可覆盖旧 invite                                  | 可重新申请；可能留下未使用链接，不产生重复群或消息                                |
| promote              | 无角色查询接口，只有 200 / 错误响应                        | 依赖“重复 promote 无副作用且可重试”的模拟服务约定；真实协议未明确时属于待确认假设 |
| create group         | 无幂等键、无按操作 ID 查询                                 | 响应不确定时禁止自动重试，转 `CREATE_RESULT_UNKNOWN` 并人工对账                   |

这张表限定“恢复”的保证范围：只有列明可观察依据的操作才自动续跑；外部接口本身没有足够信息时，系统保留不确定状态并暴露出来，不伪称 exactly-once。

## 6. 后端模块方案

### 6.1 API 与权限

- 按题面暴露固定端点与字段名，所有时间字段返回 ISO 8601 UTC；错误统一为 `{ error: { code, message, requestId, ... } }`。
- `requestId` 由请求中间件生成并放入结构化日志和错误响应。
- 访问 token 使用随机 opaque 字符串，API 只存其 hash，有效期 15 分钟。这样每次请求可即时检查撤销状态，logout 可立即令 token 失效。
- refresh token 仅由 HttpOnly cookie 下发；每次刷新轮换。已使用 token 再次出现时，在一个事务中撤销所属会话及该会话所有 token。刷新并发由会话行锁串行化。
- cookie 使用 `SameSite`、安全属性和受限路径；写请求校验 `Origin`，避免 cookie 身份带来的跨站请求问题。
- viewer 的写权限在服务端集中校验，不能依赖前端隐藏按钮。
- migrations 可重复运行；启动时比较数据库 schema version 和代码要求版本，落后时拒绝提供服务。

### 6.2 账号状态机

状态转换表作为后端唯一的显式 allowlist。`transition` 请求必须带 `expectedFrom`；用 `UPDATE ... WHERE id=? AND status=?` 实现 CAS，更新行数为 0 返回 `CAS_CONFLICT`。禁止同状态转移。

`connect` 先登记持久操作意图、调用网关，再通过 CAS 保存稳定的 `platformUserId` 并转为 online；若请求中断可安全重试，因为网关对同一账号返回相同 ID。操作员把账号标为 `idle` 或 `disconnected` 时，先登记 pending 操作并阻止该账号新发送，再调用网关 disconnect，最后 CAS 保存目标状态；服务重启后可重试该幂等操作。账号级控制租约避免同一账号的 connect/disconnect 与出站发送互相穿插。

操作员手动标记 `suspended` / `session_expired` 是本地终态声明。网关没有“设置账号终态”的 API，因此不能由本系统强制改变平台账号状态；本地仍原子执行终态清理，并在能确认外部成员状态不一致时推送 `inconsistency`。若产品预期操作员按钮要直接终止真实平台账号，需要网关增加相应接口。

进入 `suspended` / `session_expired` 时，在同一事务内：

1. 保存终态和来源；重复进入同一终态视为已完成。
2. 移除账号在本地所有群的成员记录。
3. 将该账号排队中的消息置为 `cancelled / ACCOUNT_TERMINAL`。
4. 关联序列步骤改为 `skipped`，并更新序列进度。
5. 创建 `account_terminal` 和状态变更 WS 事件。

账号进入 `rate_limited` 时记录截止时间并保留排队消息。定时 worker 到期后以 CAS 将仍为 `rate_limited` 的账号恢复为 `online`；若状态已变化则不做转移。

### 6.3 网关事件流与断线恢复

- Worker 启动后竞争 PostgreSQL singleton lease；持有者连接 `GET /events?since=<safe checkpoint>`，续租失败立即停止消费。连接失败采用有上限的指数退避并加随机抖动，其他 worker 可在 lease 过期后接管。
- 每帧先校验结构，再以 event ID 唯一键写入 `gateway_events`，仅记录 `received_at`，暂不推进 checkpoint。重复帧不重复产生业务效果。
- 网关允许最多 1 秒乱序；consumer 对已持久化且收到超过 1.1 秒的事件按 event ID 有序应用。若进程重启，按原 `received_at` 判断等待期是否已满。event ID 不要求连续。
- 应用事件时，在同一事务里更新业务状态、标记原始事件 processed、推进 safe checkpoint 并写对应 WS 事件。任一数据库写入失败，立即停止消费并断开 SSE，不继续处理后续帧；恢复后从最后安全游标重拉。恢复后 worker 写入一条 `inconsistency` 事件，说明发生过游标回放/补偿处理。
- `account_status` 统一走账号状态状态机；`member_joined` / `member_left` 更新成员快照；消息事件按 `(groupId, msgId)` 幂等 upsert。
- `message_sent` 先到或 `message` 先到都能归并同一自有消息行。`sent` 为终态优先于迟到的 HTTP 202 更新，防止状态倒退。
- 非自有消息才会触发 Agent；自己的消息即使从网关回流也不会触发。

> 评审提示：题面只说 event ID 全局单调递增，没有明确保证连续。乱序窗口可用持久化缓冲和安全游标处理；如模拟器也不保证 event ID 连续，应在联调时验证 `since` 的重放行为。

### 6.4 出站消息与超时对账

所有手动发送、Agent 发送和序列发送汇入同一消息发送队列。

1. API 在事务内创建消息记录（`queued`）、稳定的 `clientMsgId` 和待执行任务，然后返回 `202`。
2. 同一账号同一时刻最多有一个出站请求；worker 按账号跨群 FIFO 取消息。账号限流时不调用网关并把 `run_after` 设到 `rateLimitedUntil`。账号离线/终态、账号不在群或群不可写按题面错误分类处理。
3. 调网关前写 `dispatching` 尝试意图；HTTP 202 更新为 `accepted`。`message_sent` 可独立把它置为 `sent`，迟到的 HTTP 202 不能让状态倒退。最终状态通过条件更新保护：`sent` 不得退回；已确认 `failed` / `cancelled` 也不能被迟到的受理响应覆盖；相互冲突的终态事件记录 inconsistency 并保留原始事件供排查。
4. 收到 429 时更新账号限流截止时间，队列顺延且不丢原顺序。终态错误按账号终态流程统一处理；无论同步错误还是 `message_failed` 事件报告 `GROUP_WRITE_FORBIDDEN`，都将群置为 `unreachable`、将该群其他 queued 消息置 `failed / GROUP_UNREACHABLE`，并停止关联的序列/Agent 工作。
5. 收到 504 时置为 `unknown`，不立即重发。POST send 返回 503 或调用连接中断时也按结果未知处理，除非能证明请求未发送。通过 SSE 和 by-client-id 查询对账；确认无消息且超过网关 2 秒收敛窗口后，最多重发一次。第二次仍确认未发出则失败，错误为 `NETWORK_TIMEOUT`。
6. 查询端点 503 时保持 `unknown` 并重试对账；恢复后 2 秒内确定状态。消息状态与查询结果更新通过条件更新和唯一约束处理竞态。

若 worker 在 HTTP 请求过程中崩溃、没有收到 504，恢复后不能把“尚未看到结果”当作未发送。对账器从持久化的 `attempt_started_at` 起至少等待配置的请求超时加 2 秒收敛窗口，再查 by-client-id；查到即接受/发送，查不到且过了安全窗口才允许一次重试。worker 通过 fencing generation 丢弃旧 attempt 的迟到本地响应。若 503 持续导致超过 5 秒仍无法查询，题面要求互相冲突，只能维持 `unknown` 并告警，不能安全猜测失败。

此方案不依赖网关按 `clientMsgId` 去重；只有能确认此前没有落地时才使用题面允许的一次重发。收到超时但后端随后崩溃时，任务租约恢复后仍从对账开始。`unknown` 消息占住该账号发送队列头部，避免后续消息越序。

### 6.5 建群、成员和退群任务

`POST /api/groups` 先校验全部账号 online 和成员参数，在事务内创建 job（此时尚无 group，避免暴露题目不允许的 `creating` 状态）后返回 202。job worker 保存并执行以下步骤；网关建群成功并将 groupId 持久化后，才创建本地 group 记录：

1. 调网关创建群，保存 `gatewayGroupId` 和创建者成员。
2. 申请邀请链接；`INVITE_NOT_READY` 等待 `readyAfterMs` 后重试；`INVITE_EXPIRED` 重新申请并仅重试一次。
3. 对每名成员执行 join，收到 202 后等待对应 `member_joined`；`ALREADY_MEMBER` 视为入群成功。等待超过 10 秒则记录 `JOIN_TIMEOUT` 并结束 job。
4. 所有指定成员完成后提升 `memberAccountIds[0]`；`NOT_MEMBER_YET` 允许再次确认成员并最多第二次调用 promote。建群恢复依赖 promote 可安全重复；此行为需由模拟器明确实现，且是题面未写明的协议假设。
5. 成员表只在创建者建群响应成功或收到真实入群事件后更新。job 完成或失败均可通过步骤和 `errors[]` 检查；建群之后的局部失败保留已创建的 active 群和实际成员，job 记录失败步骤。

**无法自动消除的崩溃窗口：**网关 `POST /groups` 没有幂等键，也没有按 client operation ID 查询结果。如果网关已创建群（包括请求返回 503 但服务端可能已执行），而 worker 在保存 `groupId` 前崩溃或失去响应，恢复时无法判断群是否已创建。此时不能重发以免造出第二个群；方案将 job 置 failed、错误码 `CREATE_RESULT_UNKNOWN`，推送 inconsistency 并要求人工对账。要保证这种情况下也自动续跑，必须扩展网关协议提供幂等建群或操作查询。

`leave-all` 先退所有非群主服务账号，逐个记录错误并继续；只要有失败，群主不退，job 标记 failed，保留仍在网关中的成员。非群主均成功后才让群主离群。最终从网关成员列表对账，保证本地服务账号成员与网关视图一致；只有所有服务账号确认离群后群状态才变为 `left`，部分失败则保留非 left 状态。

### 6.6 Agent run 执行与恢复

- 收到启用 Agent 的群里一条非自有消息后，在事务内申请该群唯一 running run；如果已有运行，则消息记入 `pending_agent_triggers`。
- `triggerMessages` 按 `sentAt` 排序；执行账号只从在线群成员中选，kick 还要求 creator/admin。调用工具前检查群开关和可用账号。
- Agent tools 固定为题面四个：`get_recent_messages`、`send_message`、`kick_user`、`finish`；每次 turn 都发送严格的 JSON Schema，且 `required` 覆盖全部参数。
- 每次 `/agent/turn` 的输入历史和 turn attempt 先落库；收到响应后，原始响应、解析结果、tool use ID 和结果都先落库再执行工具。非 2xx、超时、非法 JSON 或形状不符统一按 `BAD_JSON` / `TURN_TIMEOUT` 规则记协议错误。合法响应必须恰好一个块且 `stop_reason` 与块类型一致。
- 一步定义为一次 turn 往返；12 步封顶。每轮 turn 默认 12 秒可配置，60 秒预算累计运行时间，服务停机时间不计。worker lease 过期后同一个 runId 从已保存的 transcript 和步骤继续；恢复时若发现 turn 请求发出但结果未持久化，则将该 attempt 按超时协议结算为一次 `TURN_TIMEOUT`，迟到响应丢弃后继续。活跃预算按 worker heartbeat 区间累计，服务停止后的时间不计；预算状态随 run 一起持久化。
- 连续 3 次协议错误结束；任何合法响应清零计数。坏 JSON、重复 tool use ID 和超时作为协议错误文本追加，不追加伪造的 assistant tool-use 块；未知工具和参数错误保留原 tool-use 并追加 error tool result。
- send/kick 先审计；明确 `fail` 返回 `AUDIT_REJECTED`，不可明确判断最多重试 3 次，不计 turn 步数。3 次仍无结论时 run blocked，工具不执行。
- 同 run 同 idempotency key 只执行一次、不重复审计。幂等记录与副作用意图一起持久化；恢复时先查消息或成员状态再决定是否返回既有结果。kick 的结果以网关成员列表对账：目标已不在群即视为已移除；仍在群且超过网关 2 秒收敛窗口后才可重试。
- send 遇到 504 后的 Agent 重试复用 idempotency key，后端返回既有消息当前状态，不再重复发送或审计。
- 群 unreachable 或 agentEnabled 关闭时，让当前工具步骤收尾后取消 run。账号中途终态按 `SEND_FAILED` 返回，run 可继续。
- tool result 序列化后限制在 8 KB；步骤摘要不超过 200 字；raw response 保存最多 2 KB。超限时对结果做结构化截断并标记 `truncated`。
- 一个 run 结束后若有待处理触发消息，原子地创建下一 run 并清空队列。

对同一幂等键搭配不同请求内容，题面未规定行为。方案建议返回 `INVALID_INPUT`，防止意外复用旧工具结果。

### 6.7 定时序列

- 保存序列定义为 JSONB 或关系表；创建运行时先锁定群运行槽位、解析所有步骤占位符并生成最终变量快照。
- 变量从 `vars` 开始；每一步按规则应用非空 stepVars 并向后继承。`resolvedVars` 和首次来源在启动时写入步骤记录。
- 若任一步占位符未解析，事务回滚，不留下 running run 或消息，返回题面规定的 422 和 `stepIndex/key`。
- worker 只调度当前最早一个步骤。第一个步骤按启动时间加 delay；后续步骤按前一步真实 sent 时间或 skipped 时间加 delay。
- admin 账号优先选 role 为 admin 的在线成员，其次 creator；member 从 role=member 且 online 中按 accountId 字典序选。限流账号不是“无匹配账号”，等待限流结束；确实没有账号时跳过并推进。
- 服务重启后，只重新安排最早的过期步骤为“恢复时间 + 本步骤 delay”；之后仍由上一实际完成时间排期，避免恢复后集中发送。
- 唯一运行约束由数据库保证。群 unreachable 时 run stopped；账号终态时关联步骤 skipped。

### 6.8 REST、错误和 WebSocket

- API 路径和必需响应遵循题面；可选字段只增加，不改固定字段名。
- WebSocket 客户端连接后第一帧必须认证；认证成功后才接收事件。客户端带 `sinceSeq` 时从持久事件日志按 seq 补发。
- 每个写事务在提交前插入一条或多条 `ws_events`；提交后通过 PostgreSQL `NOTIFY` 唤醒各 API 实例。NOTIFY 只作提示，事件日志才是可靠来源。
- WebSocket 实例先注册 PostgreSQL `LISTEN` 并暂存新通知，再查询并发送 `sinceSeq` 之后的日志；补发完成后按 seq 去重、排空暂存区并切换实时转发。这样不会在“补发查询结束”和“开始监听”之间漏掉已提交事件。
- 客户端按 seq 去重。第一阶段不清理 `ws_events` 历史，满足任意断线游标的 B4 补发；未来若加保留期限，需要定义过期游标响应和全量刷新行为。
- 错误均有稳定业务 code、message 和 requestId；业务状态冲突用约定的 4xx，外部服务不可用有可诊断错误并保留任务重试状态。

## 7. 前端方案

五个题面页面共用登录态、权限能力和 WebSocket 连接：

1. **登录**：admin/viewer 登录；access token 内存保存，refresh cookie 由浏览器自动携带；多个 401 共用单个 refresh promise，避免并发刷新。
2. **账号列表**：状态、平台 ID、限流截止时间；根据状态转换表和角色显示合法操作。即使绕过界面，API 也强制拒绝 viewer 写入。
3. **群详情**：成员和角色、消息时间线、加载更早、自有消息投递状态、最近 Agent runs 和 blocked 醒目状态。
4. **Agent 运行详情**：步骤类型、工具、入参、结果、审计结论、错误码；协议错误显示截断后的原始响应。
5. **序列运行**：选择序列、填写 vars/stepVars、逐步预检值与来源、启动、展示步骤进度及未解析变量错误。

页面状态以 API 返回为准；WS 事件用于更新、失效查询缓存和断线后补发。对关键消息事件采用 seq 去重，并按 `sentAt` 排序显示，毫秒相同时按不可变的本地 message ID 排序。第一页读取当前 `ws_event_counter` 作为快照水位，cursor 带 `asOfSeq` 和 `(sentAt,localMessageId)`；`message_versions` 在消息插入或排序字段更新时保存该 seq 下的分页字段。后续页面只读该水位可见的版本，实时新事件通过 WS 独立追加，不会移动已翻页边界或让旧消息的 sentAt 更新造成漏页/重复。

## 8. 模拟器与演示亮点

模拟器必须支持真实题面接口和运行行为，而非只提供几个静态成功响应。

### Mock Gateway

- 账号 connect/disconnect，群、成员、角色、邀请、发送、离群、成员查询和 by-client-id 查询。
- 持久递增 eventId、SSE since 回放、重复投递和可配置 1 秒内乱序；事件历史与成员/消息状态在模拟服务重启后保留。
- 配置场景：join 不到事件、邀请未就绪/过期、send 延迟、RATE_LIMITED、504 后落地、504 后未落地、create group 已执行但响应丢失、账户终态、群不可写、kick 超时和 503。
- 提供开发专用故障注入入口或配置页；不在生产 API 路由里混入模拟逻辑。

### Mock Agent

- 符合 `/agent/turn` 和 `/agent/audit` 形状，按 runId 持久化会话并运行简单可配置策略。
- 场景包括正常工具循环、bad JSON、未知工具、错误 schema、重复 tool_use ID、重复幂等键、长时间不结束、慢响应、audit fail/500/坏响应。
- 控制界面或预置 scenario config 让评审可以快速复现行为。

### 演示主线

1. admin 登录，连接账号、建群并看到成员事件。
2. viewer 登录，确认写按钮不可见且 API 写请求 403。
3. 发送消息，观察 queued → accepted → sent 和消息时间线回流只有一行。
4. 开启 Agent，发触发消息，查看审计、工具调用、结果和最终 run。
5. 启动序列，先展示变量预检，再观察步骤排期。
6. 注入 504/重复事件/worker 重启，展示无重复发送、事件补齐和 run 恢复。
7. 注入建群响应丢失，展示任务明确失败并进入人工对账，避免重复造群。

## 9. 启动、配置和可观测性

环境变量：`PORT`、`DATABASE_URL`、`GATEWAY_URL`、`AGENT_URL`；真实 Claude 服务另用 `ANTHROPIC_API_KEY`、`ANTHROPIC_API_VERSION`、`ANTHROPIC_MODEL`、`ANTHROPIC_AUDIT_MODEL` 和 `ANTHROPIC_DATA_EXPORT_CONSENT`。`.env.example` 只包含本地开发默认配置，不存真实密钥，数据外发默认为关闭。

本地体验目标：克隆后复制环境文件、执行依赖安装、启动 Docker Compose、运行迁移/seed、启动 API/Web/模拟器，再用 README 中给出的地址和账号登录。健康端点显示当前 schema version；依赖不可用时明确返回降级状态。

结构化日志包含 requestId、jobId/runId、groupId、accountId、步骤编号、外部错误码和重试次数，不写密码、cookie、token 或完整敏感内容。页面提供一致的任务状态和可读失败原因。

## 10. 实现阶段与验收门槛

阶段依赖顺序如下；前一阶段有可运行闭环后再进入下一阶段。

| 阶段                | 内容                                                                 | 完成标准                                                 |
| ------------------- | -------------------------------------------------------------------- | -------------------------------------------------------- |
| 0. 项目骨架         | workspace、Compose、迁移/seed、健康检查、共享 contracts、README 初稿 | 新环境能启动所有进程并通过 health                        |
| 1. 登录与基础 API   | access/refresh、权限、状态机、错误格式                               | admin/viewer 行为正确；迁移重复运行；schema 落后拒绝启动 |
| 2. Gateway 与时间线 | SSE 恢复、事件去重、账号/群成员、分页、WS seq                        | 重复/乱序/断线补拉不丢消息；自己消息不重复、不触发 Agent |
| 3. 持久任务与发送   | jobs、建群/退群、发送队列、限流和 504 对账                           | S1–S4 可复现；进程重启后任务继续；发送结果不重复         |
| 4. Agent            | 协议循环、审计、执行幂等、并发限制、恢复、详情 API                   | S5–S6 和 A5 的结束条件可复现                             |
| 5. 序列             | 预检、变量来源、排期、并发锁、恢复                                   | S7–S8 和限流/跳过/重启规则正确                           |
| 6. 控制台           | 页面 1–5、权限、实时事件、恢复提示                                   | API 与五页行为一致，断线补齐不重复                       |
| 7. 收尾             | 错误场景回归、操作说明、演示数据与脚本                               | 从 README 可复现主要演示主线                             |

验证范围覆盖题目 S1–S8、状态转移、viewer 403、事件重复与恢复、分页一致性、worker 重启、Agent 审计与幂等、序列并发和浏览器主线。每项的实现与实际验收状态以覆盖清单为准，不将未运行的场景写成已通过。

## 11. 风险、边界和已确认决策

1. **建群非幂等崩溃窗口**：`POST /groups` 没有 idempotency key，也没有操作结果查询。崩溃发生在网关创建成功、数据库保存 groupId 之前，既不能安全重发也不能自动判定结果。方案采取 fail-stop + inconsistency，或需修改协议加幂等能力。
2. **网关 503 与 5 秒 UNKNOWN 上限冲突**：查询端点可整体 503，而 5 秒内确定结果依赖查询可用。持续不可用时无法同时保证两条约束；保持 unknown 并告警比猜测结果安全。
3. **人工标记账号终态**：按评审结论，控制台的 suspended/session_expired 操作为本地终态声明；网关没有设置这两种状态的 API。
4. **完整范围与 48 小时**：A5、网关恢复、B1 都很重；全量可靠实现明显超过轻量 CRUD 笔试的 48 小时。若 48 小时是本项目硬期限，需要缩减交付范围。
5. **eventId 安全游标**：题面说明单调递增和乱序窗口，但没有说 ID 连续。consumer 使用持久缓冲和乱序等待期；需由模拟器验证 since 重放行为。
6. **时间线一致快照**：为满足动态 sentAt 更新时仍不漏页，方案新增 `message_versions`。这是简单 keyset pagination 之外的额外实现量，但可把一致性规则定义清楚。
7. **真实平台与 LLM 数据流**：Gateway / Agent 默认运行本地 Mock。媒体落盘和清理已纳入 C1。C2 Claude 适配器只有在配置密钥且显式开启外发开关后才会传输触发上下文、工具返回的消息文本和待审计内容；不会上传媒体字节。真实 API 在线调用未纳入自动验收。

## 12. 已确认的实现决策

- 按用户后续指示，交付范围扩展至 A、B、C1、C3；48 小时是题面提交背景，不作为本项目硬截止时间。
- 严格遵守现有 Gateway 契约。建群成功但响应不确定时不自动重试，进入 `CREATE_RESULT_UNKNOWN` 并人工对账。
- 持续 503 导致结果无法安全确认时，保留 `unknown` 并告警，不猜测成功或失败。
- 使用 PostgreSQL 同时承担业务库、持久任务队列、事件日志与多实例协调，不额外引入 Redis。
- Agent run 内同一幂等键搭配不同参数返回 `INVALID_INPUT`。
- 人工标记 suspended/session_expired 是本地终态声明；Mock Gateway 对重复 promote 按无副作用操作处理。

按第 10 节逐阶段实现。外部协议本身不支持自动判定的结果不承诺 exactly-once，并按第 5.5 节恢复矩阵显式处理。
