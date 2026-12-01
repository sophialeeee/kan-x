# Orbit · 多账号群组消息平台

本仓库按题面 A、B 组实现多账号群组消息平台，包含 REST API、持久 worker、React 控制台，以及可持久化状态的 Gateway / Agent 模拟服务。

## 本地启动

需要 Node.js 22+、pnpm 11+ 和 Docker。

```sh
cp .env.example .env
pnpm install
pnpm dev
```

`pnpm dev` 会启动 PostgreSQL、运行迁移与演示数据 seed，然后并行启动所有服务。

| 服务         | 地址                  |
| ------------ | --------------------- |
| 控制台       | http://localhost:5173 |
| API          | http://localhost:3000 |
| Mock Gateway | http://localhost:4001 |
| Mock Agent   | http://localhost:4002 |
| PostgreSQL   | localhost:54329       |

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
- 本地 Mock Gateway / Mock Agent，以及账号、群组、序列和 Agent 运行控制台页面。

本地端到端启动仍依赖 Docker daemon 可用。遇到启动错误时，可先运行 `docker info` 检查 Docker 服务，再执行 `pnpm dev`。

## 本地验收场景

Mock 服务提供开发用的场景控制接口，只用于本地演示；完成后可用空场景恢复默认行为。

```sh
GATEWAY_GROUP_ID='填入 /api/groups 返回的 gatewayGroupId'
ACCOUNT_ID='填入 /api/accounts 返回的账号 id'

# 注入外部入站消息；duplicateCount=2 会用两个事件 ID 重投同一 msgId
curl -X POST "http://localhost:4001/__dev/groups/${GATEWAY_GROUP_ID}/inbound" \
  -H 'content-type: application/json' \
  -d '{"senderPlatformUserId":"external_demo","text":"介绍一下你的功能","duplicateCount":2}'

# 下一次发送先限流 2 秒；或返回 504，并在 1.5 秒后让消息落地
curl -X PUT "http://localhost:4001/__dev/scenarios/accounts/${ACCOUNT_ID}" \
  -H 'content-type: application/json' -d '{"rateLimitOnceSeconds":2}'
curl -X PUT "http://localhost:4001/__dev/scenarios/accounts/${ACCOUNT_ID}" \
  -H 'content-type: application/json' -d '{"timeoutAfterAcceptMs":1500}'

# 按顺序注入坏 JSON、未知工具，再正常结束；也可设 auditVerdict 为 fail / unknown
curl -X PUT http://localhost:4002/__dev/scenario \
  -H 'content-type: application/json' \
  -d '{"turnSequence":["bad_json","unknown_tool","end_turn"],"auditVerdict":"pass"}'

# 恢复 Agent Mock 默认行为；恢复账号 Mock 场景时将对象设为 {}
curl -X PUT http://localhost:4002/__dev/scenario \
  -H 'content-type: application/json' -d '{"turnSequence":[],"auditVerdict":"env"}'
```

`timeoutAfterAcceptMs` 可配合 Agent 场景 `turnSequence: ["normal", "normal", "retry_same_send", "normal"]` 验证同一幂等键不会产生重复网关消息。群不可写场景会把群标记为不可达，应在一次性演示群上运行：

```sh
curl -X PUT "http://localhost:4001/__dev/scenarios/groups/${GATEWAY_GROUP_ID}" \
  -H 'content-type: application/json' -d '{"writeForbidden":true}'
```
