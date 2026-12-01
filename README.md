# Orbit · 多账号群组消息平台

本仓库实现题面 A、B 组和 C1、C2、C3：多账号群组消息平台、媒体本地存储、可切换的 Claude Agent，以及 Playwright 浏览器验收。默认仍运行本地 Mock Agent；真实 Claude 接入需要配置 API Key 并显式开启群聊内容外发。

## 本地启动

需要 Node.js 22+、pnpm 11+ 和 Docker。

```sh
cp .env.example .env
pnpm install
pnpm dev
```

`pnpm dev` 会启动 PostgreSQL、运行迁移与演示数据 seed，然后并行启动所有服务。

| 服务                 | 地址                  |
| -------------------- | --------------------- |
| 控制台               | http://localhost:5173 |
| API                  | http://localhost:3000 |
| Mock Gateway         | http://localhost:4001 |
| Mock Agent           | http://localhost:4002 |
| Claude Agent（可选） | http://localhost:4003 |
| PostgreSQL           | localhost:54329       |

默认演示账号遵循题面：`admin / admin`（管理员）和 `viewer / viewer`（只读）。登录后 access token 仅保存在浏览器内存；refresh token 使用 HttpOnly cookie。

单独运行迁移与 seed：

```sh
pnpm db:migrate
pnpm db:seed
```

关闭数据库：`docker compose down`。如需同时删除本地演示数据：`docker compose down -v`。

## 项目设计

完整技术决策、数据不变量、恢复语义和已接受的协议边界见 [docs/TECHNICAL_PLAN.md](docs/TECHNICAL_PLAN.md)。
原始笔试题随仓库保存于 [docs/ORIGINAL_PROMPT.md](docs/ORIGINAL_PROMPT.md)，逐项实现状态见 [docs/REQUIREMENTS_COVERAGE.md](docs/REQUIREMENTS_COVERAGE.md)。

## 当前实现范围

当前项目包含以下闭环：

- 登录、refresh token 轮换、admin/viewer 服务端权限，以及账号连接、断开和状态管理。
- 持久化建群与全员退群任务；群组策略、成员、消息时间线和排队发送。
- Gateway SSE 事件消费与检查点恢复；WebSocket 事件序号、断线补发和前端实时刷新。
- Agent 工具调用、审计与持久运行记录；控制台可查看步骤、工具输入输出和协议响应。
- 消息序列定义、变量预检、单群互斥运行、逐步排期和 worker 重启恢复。
- 消息媒体经 Gateway 校验后下载到本地 `media/`，默认保留 30 天；运行中的 Agent 所引用文件不会被清理。
- 本地 Mock Gateway / Mock Agent，以及账号、群组、序列和 Agent 运行控制台页面；群详情展示最近 Agent 运行，受阻状态醒目提示。
- 独立 Claude Agent 服务，实现与 Mock Agent 相同的 `/agent/turn` 和 `/agent/audit` 协议；仅配置 `ANTHROPIC_DATA_EXPORT_CONSENT=true` 后才会向 Anthropic 发送上下文。
- Playwright 覆盖登录、连接账号、建群、打开群聊、入站触发和 Agent 工具步骤查看。

媒体保留期通过 `MEDIA_RETENTION_DAYS` 配置，默认 30 天。`.env.example` 展示本地开发默认值；下载目录可通过 `MEDIA_DIR` 调整。

本地端到端启动仍依赖 Docker daemon 可用。遇到启动错误时，可先运行 `docker info` 检查 Docker 服务，再执行 `pnpm dev`。

## 使用真实 Claude Agent（可选）

默认 `AGENT_URL=http://localhost:4002`，消息留在本地 Mock。要启用 Claude：

1. 在本机 `.env` 中设置 `ANTHROPIC_API_KEY`，并将 `ANTHROPIC_DATA_EXPORT_CONSENT` 改为 `true`。
2. 将 `AGENT_URL` 改成 `http://localhost:4003`。
3. 启动 Claude Agent：`pnpm dev:claude-agent`；另一个终端运行 `pnpm dev` 启动平台。

启用后，Agent 的触发上下文、工具返回的群消息文本和待审计内容会发送给 Anthropic；媒体文件字节不会发送。开关未启用时，服务会拒绝 `/agent/turn` 和 `/agent/audit` 请求。`.env.example` 不包含任何真实密钥，也不默认打开数据外发。

适配基于 Anthropic [Messages API](https://platform.claude.com/docs/en/api/messages) 和[工具调用协议](https://platform.claude.com/docs/en/agents-and-tools/tool-use/define-tools)。

## 浏览器验收

运行 `pnpm test:e2e` 会在需要时启动本地全栈、安装 Chromium（首次需联网），然后执行登录到 Agent 步骤查看的端到端用例。测试会在本地演示数据库创建服务账号群组和 Agent 运行记录；需要清空时运行 `docker compose down -v` 后再执行 `pnpm dev`。

## 本地验收场景

Mock 服务提供开发用的场景控制接口，只用于本地演示；完成后可用空场景恢复默认行为。

```sh
GATEWAY_GROUP_ID='填入 /api/groups 返回的 gatewayGroupId'
ACCOUNT_ID='填入 /api/accounts 返回的账号 id'

# 注入外部入站消息；duplicateCount=2 会用两个事件 ID 重投同一 msgId
curl -X POST "http://localhost:4001/__dev/groups/${GATEWAY_GROUP_ID}/inbound" \
  -H 'content-type: application/json' \
  -d '{"senderPlatformUserId":"external_demo","text":"介绍一下你的功能","duplicateCount":2}'

# 下一次发送先限流 2 秒；或返回 504，并在 1.5 秒后让消息落地；deliveryDelayMs 可观察 accepted → sent
curl -X PUT "http://localhost:4001/__dev/scenarios/accounts/${ACCOUNT_ID}" \
  -H 'content-type: application/json' -d '{"rateLimitOnceSeconds":2}'
curl -X PUT "http://localhost:4001/__dev/scenarios/accounts/${ACCOUNT_ID}" \
  -H 'content-type: application/json' -d '{"timeoutAfterAcceptMs":1500}'
curl -X PUT "http://localhost:4001/__dev/scenarios/accounts/${ACCOUNT_ID}" \
  -H 'content-type: application/json' -d '{"deliveryDelayMs":1000}'

# 按顺序注入坏 JSON、未知工具，再正常结束；还支持 duplicate_tool_use_id、repeat_recent_messages、slow_response
curl -X PUT http://localhost:4002/__dev/scenario \
  -H 'content-type: application/json' \
  -d '{"turnSequence":["bad_json","unknown_tool","end_turn"],"auditVerdict":"pass"}'

# 让 audit 连续返回 500；也支持 bad_json、missing_verdict、slow_response
curl -X PUT http://localhost:4002/__dev/scenario \
  -H 'content-type: application/json' \
  -d '{"turnSequence":[],"auditVerdict":"pass","auditFailure":"http_500"}'

# 恢复 Agent Mock 默认行为；恢复账号 Mock 场景时将对象设为 {}
curl -X PUT http://localhost:4002/__dev/scenario \
  -H 'content-type: application/json' -d '{"turnSequence":[],"auditVerdict":"env"}'
```

`timeoutAfterAcceptMs` 可配合 Agent 场景 `turnSequence: ["normal", "normal", "retry_same_send", "normal"]` 验证同一幂等键不会产生重复网关消息。群不可写场景会把群标记为不可达，应在一次性演示群上运行：

```sh
curl -X PUT "http://localhost:4001/__dev/scenarios/groups/${GATEWAY_GROUP_ID}" \
  -H 'content-type: application/json' -d '{"writeForbidden":true}'
```

其他可控 Gateway 场景：

```sh
# 事件流下一批倒序投递
curl -X PUT http://localhost:4001/__dev/scenarios/event-stream \
  -H 'content-type: application/json' \
  -d '{"reorderNextBatch":true}'

# 有事件时断开一次 SSE，consumer 可带 since 重连补拉
curl -X PUT http://localhost:4001/__dev/scenarios/event-stream \
  -H 'content-type: application/json' -d '{"disconnectOnce":true}'

# 邀请 5 秒后才可用；或让 join 已受理但永远不完成
curl -X PUT "http://localhost:4001/__dev/scenarios/groups/${GATEWAY_GROUP_ID}" \
  -H 'content-type: application/json' \
  -d '{"inviteReadyAfterMs":5000,"joinNeverCompletes":true}'

# 置账号为终态并推送 account_status/member_left；kickFailureOnce 可设 timeout_before_remove / timeout_after_remove
curl -X PUT "http://localhost:4001/__dev/scenarios/accounts/${ACCOUNT_ID}" \
  -H 'content-type: application/json' -d '{"terminalStatus":"session_expired"}'

# 后续 Gateway 业务请求临时返回 503，恢复设为 false
curl -X PUT http://localhost:4001/__dev/scenarios/gateway \
  -H 'content-type: application/json' -d '{"unavailable":true}'
curl -X PUT http://localhost:4001/__dev/scenarios/gateway \
  -H 'content-type: application/json' -d '{"unavailable":false}'

# 发送请求先回 202，再推 message_failed；leaveFailureOnce 为 true 时 leave 返回一次 500
curl -X PUT "http://localhost:4001/__dev/scenarios/groups/${GATEWAY_GROUP_ID}" \
  -H 'content-type: application/json' \
  -d '{"failNextSendEvent":"GROUP_WRITE_FORBIDDEN","leaveFailureOnce":true}'

# 媒体下载可注入 slow / too_large / invalid_mime / not_found；恢复用 normal
curl -X PUT http://localhost:4001/__dev/scenarios/media \
  -H 'content-type: application/json' -d '{"mode":"slow","delayMs":15000}'
curl -X PUT http://localhost:4001/__dev/scenarios/media \
  -H 'content-type: application/json' -d '{"mode":"normal"}'
```
