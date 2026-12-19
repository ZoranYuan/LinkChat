# LinkChat — 高并发分布式即时通讯系统

LinkChat 是一个基于 **Go + Kafka + Redis + MySQL + gRPC + WebSocket** 从 0 到 1 构建的即时通讯系统，采用 **DDD / Clean Architecture** 分层设计，重点解决**群聊广播写放大、消息不丢不重、万人级长连接推送**等高并发核心问题，并通过 **gRPC 流式接口** 为群聊 AI 助手（[Group Agent](https://github.com/ZoranYuan/Room-Agent)）提供权威消息上下文服务。

---

## 核心架构与工程亮点

### 1. 推拉协同分发（解决群聊广播写放大）
- **分级决策**：大群聊仅推送轻量级新消息通知（按 16 分片 / 50ms 攒批合并通知）；小群聊通过 **Redis Hash 时间分桶**统计滑动窗口内消息量（30s 窗口 / 5s 分桶），结合在线人数估算扇出工作量（`warn: 300k` / `active: 1.2M`）：
  - **低负载**：直接推送完整消息体，保证实时性。
  - **高负载**：自动切换为仅推轻量通知，客户端按 `seq` 增量拉取正文（优先命中 Redis，未命中回源 MySQL）。
- **实测性能**：
  - 消息增量同步接口：`k6` 实测 **1k 并发下 QPS 1.5 万 / P99 92ms**。
  - 群聊端到端推送：Go 压测器实测 **单群聊 1w 在线连接、QPS 100 下端到端延迟 P95 309ms**。

### 2. 消息可靠投递与攒批落库（不丢、不重、有序）
- **全链路防重与保序**：入口通过 **Redis Lua 脚本**做幂等去重后投递 Kafka；以**会话 ID 作为 Partition Key** 保证同会话消息严格有序；消费端通过 **MySQL Inbox 唯一键**兜底防重。
- **Kafka 4 Topic 异步解耦**：拆分为 `message.send.persist`（持久化）、`message.send.cache`（缓存回填）、`message.send.push`（实时推送）、`message.read.receipt`（已读回执）。已读回执遇到瞬时故障时退避重试，重试耗尽后等待重投，无法重试的回执记录日志后跳过。
- **事务攒批落库与降级**：按 **500 条 / 100ms** 聚合批量入库，大幅减少网络 RTT 与 InnoDB `fsync` 刷盘开销；批量失败时自动降级为逐条入库。实测单条事务均摊开销由 **10.3ms 降至 0.16ms**。
- **优雅停机顺序**：按 `HTTP -> gRPC -> Kafka Consumer -> Drain 攒批器 -> Delivery -> WS 网关 -> 后台清理 Worker` 严格顺序关闭，防止在途消息丢失。

### 3. 连接级批量推送与可靠 ACK
- **三重阈值攒批**：每个 WebSocket 连接按 **64 条 / 8KB / 20ms**（条数 / 字节数 / 时延先到先 flush）打包为单个 **Protobuf 二进制批次帧**推送，显著降低高频 WS 帧开销。
- **超时重推机制**：每批登记连接级 `pending map`，定时器每秒巡检，超过 `3s` 未收到客户端 ACK 自动重推（最多重试 3 次），彻底失败后由客户端重连按 `seq` 离线补齐。

### 4. 面向 AI 助手的 gRPC 上下文服务
- 独立暴露 `GroupAgentContextService`（`:50051`），提供鉴权与流式消息接口：
  - `VerifyGroupAccess`：校验用户群聊权限并返回隔离的 `thread_id`。
  - `GetGroupUnreadMessages`：流式拉取用户群聊未读消息快照。
  - `SyncGroupMessages`：基于 `after_seq` 流式增量同步群消息供 RAG 建索引。
  - `SearchGroupMessages`：按 `seq` 区间批量回查群聊权威消息正文。

### 5. 完整 IM 业务与可观测性
- **用户与安全**：JWT 双 Token（Access + Refresh）、bcrypt 密码哈希、Cookie Origin 防护、基于 Redis 的 HTTP & WS 限流、Snowflake 分布式 ID。
- **社交与群聊**：好友申请/冷却控制、私聊/群聊、群邀请码、已读回执、离线消息增量同步。
- **文件存储**：基于 **MinIO** 的分片上传、预签名访问 URL 缓存及后台孤儿文件定时清理 Worker。
- **监控体系**：内置 Prometheus 指标采集（含 MySQL 连接池、Kafka Exporter）与预置 Grafana 压测看板。

---

## 系统架构图

### Kafka 消费链路架构图
![kafka 消费链路架构图](image.png)

### 整体模块分层（Backend）
```text
LinkChat/
├── backend/
│   ├── cmd/
│   │   ├── server/main.go          # 服务入口、依赖注入与优雅停机编排
│   │   └── migrate/main.go         # 数据库迁移工具
│   ├── configs/                    # 配置结构与 config.yaml
│   └── core/
│       ├── domain/                 # 领域模型（user/friend/group/conversation/message/file）
│       ├── application/            # 应用服务层与 Ports 接口定义（含 group_agent）
│       ├── infra/                  # 基础设施实现
│       │   ├── cache/              # Redis 缓存（去重、群活跃度分桶、未读快照等）
│       │   ├── database/           # MySQL/GORM 仓储、Inbox 幂等表、事务管理
│       │   ├── mq/                 # Kafka 生产/消费、攒批落库、推拉分发、回执重试
│       │   ├── storage/minio/      # MinIO 对象存储与分片上传
│       │   ├── ratelimit/          # Redis 分布式限流
│       │   ├── security/           # JWT 与密码哈希
│       │   ├── id/snowflake/       # 雪花算法 ID 生成器
│       │   └── metrics/            # Prometheus 自定义指标采集
│       └── interfaces/             # 接入层
│           ├── http/               # Gin REST API、鉴权/限流/日志中间件、健康探针
│           ├── ws/                 # WebSocket 网关、连接级攒批、Protobuf 编解码、ACK 重推
│           └── grpc/               # GroupAgentContextService gRPC 服务端与 proto 定义
├── frontend/                       # Vue 3 + Vite + Pinia + Element Plus + ProtobufJS 前端
├── monitoring/                     # Prometheus 配置与 Grafana 压测 Dashboard
├── docs/                           # OpenAPI / HTTP 接口文档
└── docker-compose.yml              # 一键编排 MySQL/Redis/Kafka/MinIO/Prometheus/Grafana
```

---

## 完整接口清单

### 1. HTTP REST API（前缀：`/api/v1`）

#### 用户与认证（`/api/v1/users`）
| 方法 | 路径 | 鉴权 | 限流 | 功能说明 |
| :--- | :--- | :---: | :---: | :--- |
| `POST` | `/api/v1/users/register` | 否 | 按 IP | 用户注册（bcrypt 加密存储） |
| `POST` | `/api/v1/users/login` | 否 | 按 IP | 用户登录，签发 JWT Access / Refresh Token |
| `POST` | `/api/v1/users/refresh` | 否 | 按 IP | 使用 Refresh Token 刷新访问凭证 |
| `PATCH` | `/api/v1/users/me` | JWT | 按 IP | 更新当前用户资料（昵称、头像等） |
| `GET` | `/api/v1/users/resolve` | JWT | 否 | 按手机号或用户名精确查找用户 |
| `POST` | `/api/v1/users/logout` | JWT | 否 | 退出登录并清理会话缓存与在线连接 |

#### 好友与好友申请（`/api/v1/friends`、`/api/v1/friend-requests`）
| 方法 | 路径 | 鉴权 | 功能说明 |
| :--- | :--- | :---: | :--- |
| `GET` | `/api/v1/friends` | JWT | 获取当前用户好友列表 |
| `POST` | `/api/v1/friend-requests` | JWT | 发起好友申请（含冷却防刷控制，实时推送申请通知） |
| `GET` | `/api/v1/friend-requests` | JWT | 查询好友申请列表 |
| `POST` | `/api/v1/friend-requests/actions` | JWT | 处理好友申请（同意 / 拒绝，同意后自动建立私聊会话） |

#### 群聊管理（`/api/v1/groups`）
| 方法 | 路径 | 鉴权 | 功能说明 |
| :--- | :--- | :---: | :--- |
| `POST` | `/api/v1/groups` | JWT | 创建群聊并初始化群会话 |
| `GET` | `/api/v1/groups/:groupId/invite-code` | JWT | 生成带 TTL（默认 300s）的群聊邀请码 |
| `POST` | `/api/v1/groups/join` | JWT | 通过邀请码加入群聊 |
| `POST` | `/api/v1/groups/:groupId/leave` | JWT | 退出指定群聊并失效群信息缓存 |

#### 会话与消息（`/api/v1/conversations`、`/api/v1/messages`）
| 方法 | 路径 | 鉴权 | 功能说明 |
| :--- | :--- | :---: | :--- |
| `GET` | `/api/v1/conversations` | JWT | 获取当前用户的会话列表（私聊 / 群聊、未读数等） |
| `GET` | `/api/v1/messages/history` | JWT | 分页拉取指定会话历史消息 |
| `GET` | `/api/v1/messages/offline` | JWT | 拉取用户离线期间的未读消息 |
| `GET` | `/api/v1/messages/sync` | JWT | 按 `seq` 增量同步会话消息（推拉协同的核心拉取接口） |
| `GET` | `/api/v1/messages/seqs` | JWT | 按指定 `seq` 列表批量查询消息正文（单次上限 500 条） |
| `GET` | `/api/v1/messages/send-status/:clientMsgId` | JWT | 客户端轮询查询消息异步落库状态与最终分配的 `seq` |

#### 文件与附件（`/api/v1/files`，基于 MinIO）
| 方法 | 路径 | 鉴权 | 限流 | 功能说明 |
| :--- | :--- | :---: | :---: | :--- |
| `GET` | `/api/v1/files/uploads/part-limit` | JWT | 否 | 查询分片上传大小与最大分片数规格 |
| `POST` | `/api/v1/files/uploads/part-size` | JWT | 否 | 根据文件大小协商推荐分片尺寸 |
| `POST` | `/api/v1/files/uploads/initiate-multipart` | JWT | 按 IP | 初始化 MinIO 分片上传任务 |
| `POST` | `/api/v1/files/uploads/:uploadId/parts/auth-sign` | JWT | 按 IP | 获取指定分片的 MinIO 预签名直传 URL |
| `POST` | `/api/v1/files/uploads/:uploadId/complete-multipart` | JWT | 按 IP | 合并分片并完成文件入库 |
| `GET` | `/api/v1/files/attachments/:attachmentId/access-url` | JWT | 否 | 获取单个附件的临时访问 URL（带 Redis 缓存） |
| `POST` | `/api/v1/files/attachments/access-url` | JWT | 按 IP | 批量获取多个附件的临时访问 URL |

#### 健康检查与监控（根路径）
| 方法 | 路径 | 功能说明 |
| :--- | :--- | :--- |
| `GET` | `/livez` / `/healthz` | 进程存活探针 |
| `GET` | `/readyz` | 就绪探针（校验 MySQL、Redis、MinIO 连通性） |
| `GET` | `/metrics` | 暴露 Prometheus 监控指标 |

---

### 2. WebSocket 实时协议（`GET /api/v1/ws`）

通过 JWT 鉴权后升级为 WebSocket 长连接，所有消息统一封装为 Protobuf `WsFrame { op, data }`：

#### 客户端上行事件（Client -> Server）
| `op` 事件名 | Protobuf 载荷 | 功能说明 |
| :--- | :--- | :--- |
| `ws:message_send` | `MessageSendRequest` | 发送文本 / 文件 / 表情包消息（带 Redis 限流与 `client_msg_id` 幂等） |
| `ws:message_read` | `MessageReadRequest` | 上报连续已读边界消息 ID，经 Kafka 异步落库并广播已读回执 |
| `ws:event_batch_ack` | `EventBatchAck` | 确认已收到服务端批次帧（`batch_id`），清除 `pending map` |
| `ws:group_enter` | `GroupEnterRequest` | 进入群聊时触发固定个人未读快照，供 Group Agent 生成未读摘要 |
| `ws:connection_visibility` | `ConnectionVisibilityRequest` | 上报前端页面可见状态（后台隐藏超时自动回收连接） |

#### 服务端下行事件（Server -> Client）
| `op` 事件名 | Protobuf 载荷 | 功能说明 |
| :--- | :--- | :--- |
| `ws:event_batch` | `EventBatch` | 连接级攒批帧（64 条 / 8KB / 20ms 触发，带 `batch_id` 与超时重推） |
| `ws:message_send_ack` | `MessageSendAck` | 受理发送请求的快速回执，客户端据此轮询或等待落库状态 |
| `ws:message_push` | `MessagePush` | 推送完整持久化消息体（私聊及低负载小群聊） |
| `ws:group_message_notice` | `GroupMessageNotice` | 大群聊 / 高负载小群聊轻量新消息通知（仅含 `conversation_id` 与 `seq`） |
| `ws:message_read_notice` | `MessageReadNotice` | 广播对方已读进度（`last_read_seq`） |
| `ws:friend_request_notice` | `FriendRequestNotice` | 实时推送新的好友申请提醒 |
| `ws:error_notice` | `ErrorNotice` | 返回参数错误、限流或权限拒绝等异常提示 |

---

### 3. gRPC 内部服务（`GroupAgentContextService`，默认 `:50051`）

面向 [Group Agent](https://github.com/ZoranYuan/Room-Agent) 提供鉴权与流式消息读取能力（定义见 `backend/core/interfaces/grpc/pb/group_agent.proto`）：

| RPC 方法 | 调用方式 | 功能说明 |
| :--- | :--- | :--- |
| `VerifyGroupAccess` | Unary | 校验用户 Token 与群成员身份，返回隔离的会话 `thread_id` |
| `GetGroupUnreadMessages` | Server Streaming | 流式返回用户在指定群聊的未读消息快照 |
| `SyncGroupMessages` | Server Streaming | 基于 `after_seq` 流式增量同步群聊消息，供 RAG 构建向量索引 |
| `SearchGroupMessages` | Server Streaming | 按多段 `MessageSeqRange`（`seq_start ~ seq_end`）批量回查权威消息正文 |

---

## 技术栈

| 分类 | 技术选型 |
| :--- | :--- |
| **后端** | Go 1.25、Gin、GORM、gorilla/websocket、gRPC、Protobuf、Sarama (Kafka)、go-redis、Snowflake |
| **前端** | Vue 3、Vite、Pinia、Vue Router、Element Plus、Tailwind CSS、protobufjs、markdown-it |
| **存储与中间件** | MySQL 8.0、Redis 7.4、Apache Kafka 3.9 (KRaft)、MinIO |
| **监控与运维** | Prometheus、Grafana、Kafka Exporter、Docker Compose |

---

## LinkChat 与 Group Agent 联调

三个服务端口都通过 Docker 网络 `common-bridge` 互通。按 Go 进程的运行位置选择一列，Group Agent 的 `IM_GRPC_URL` 必须指向同一套后端。

| 用途 | 开发容器 + Vite | Compose + Nginx |
| --- | --- | --- |
| LinkChat HTTP / WebSocket | `linux:8001` | `backend:8001` |
| LinkChat gRPC（`IM_GRPC_URL`） | `linux:50051` | `backend:50051` |
| Group Agent HTTP / SSE | `dl_container:8003` | `dl_container:8003` |
| 浏览器入口 | Vite 默认端口 `5173` | `http://localhost:8080` |

浏览器只向前端同源地址发请求。以群 ID `123` 为例：

```text
POST /group-agent/groups/123/agent   (Cookie: access_token)
  → Vite 或 Nginx 将 /group-agent/ 替换为 /api/v1/
  → POST http://dl_container:8003/api/v1/groups/123/agent
  → GroupAgentContextServiceStub.VerifyGroupAccess(group_id="123")
  → linux:50051 或 backend:50051
  → /group_agent.v1.GroupAgentContextService/VerifyGroupAccess
```

FastAPI 从 Cookie 读取凭证，Python 客户端通过 gRPC 的 `authorization: Bearer …` 元数据传递凭证。鉴权通过后，Group Agent 将 `group_id` 和凭证注入运行时 `AuthScope`。工具按需读取消息，客户端将已授权的 `group_id` 直接传给 gRPC 服务。助手通过原 HTTP 连接返回 `text/event-stream`。

普通 IM 请求仍走 `/api/`，WebSocket 走 `/api/v1/ws`。群管理使用 `/api/v1/groups`，助手使用 `/api/v1/groups/{group_id}/agent`。Nginx 为助手单独使用 HTTP/1.1、清空 Connection 请求头、关闭响应缓冲与缓存，并将两次上游读取之间的超时设为 300 秒。

容器名仅在共享网络中解析。宿主机直连需要发布相应端口。Compose 将后端 HTTP 发布为 `8001:8001`，gRPC 仅供容器内调用。已有开发容器的宿主机映射不会随项目配置自动变化。

### 如何确认联调成功

1. 修改端口后重启对应服务，更新 Nginx 配置后重新构建并部署前端。在共享网络内检查 LinkChat 的 `/readyz` 和 Group Agent 的 `/metrics/`。
2. 用已登录的群成员账号打开群聊助手，发起一次未读摘要。浏览器网络面板应显示上述 POST 请求返回 HTTP 200 和 `text/event-stream`，事件从 `connected` 开始，正常结束时收到 `completed`。
3. 若返回 404，检查代理是否把路径改写为 `/api/v1/groups/…`。若返回 502，检查 `dl_container:8003` 的监听与 Docker 网络。若 gRPC 返回 `UNIMPLEMENTED`，核对服务全名和生成的 Stub。

## 快速启动

### 1. 准备网络

在宿主机项目根目录执行 `docker network inspect common-bridge`。若网络不存在，执行 `docker network create common-bridge`。确认 `dl_container` 已加入网络，开发模式还需要 `linux` 加入。Nginx 启动时需要能解析 `dl_container`。

### 2. 选择一种启动方式

**开发容器**。确保 MySQL、Redis、Kafka、MinIO 已就绪。在 `linux` 内分两个终端运行，Vite 默认将普通 API 转发到同容器的 `localhost:8001`。

```bash
# 终端一，在 /workspace/IM/backend 下
go run ./cmd/server

# 终端二，在 /workspace/IM/frontend 下，首次运行前安装依赖
npm ci
npm run dev
```

**Compose**。在宿主机 LinkChat 根目录执行以下命令。先确认宿主机端口可用，尤其是已有开发容器可能占用的 `8080`。

```bash
docker compose up -d --build
```

两种方式都需要按 [Group Agent 启动说明](https://github.com/ZoranYuan/Room-Agent#快速启动) 单独启动助手。LinkChat Compose 已包含单机 Milvus，运行 `docker compose up -d milvus` 启动 `backend-milvus`。数据在 `backend_milvus-data` 卷内，助手通过 `common-bridge` 访问 `http://milvus:19530`。监控配置 `monitoring/prometheus.yml` 默认抓取 `linux:8001`，使用 Compose 后端时将目标改为 `backend:8001`。

### 3. Compose 访问入口

| 服务 | 地址 | 说明 |
| :--- | :--- | :--- |
| 前端 Web 界面 | `http://localhost:8080` | Vue 3 聊天客户端 |
| 后端 HTTP / WS API | `http://localhost:8001` | 健康探针：`/livez`、`/healthz`、`/readyz` |
| Group Agent gRPC | `backend:50051`（Compose）或 `linux:50051`（开发容器） | 供 Group Agent 调用的内部 gRPC 服务 |
| Group Agent HTTP / SSE | `dl_container:8003` | 浏览器经 `/group-agent/groups/{group_id}/agent` 访问 |
| MinIO 控制台 | `http://localhost:9001` | 默认账号密码：`minioadmin / minioadmin` |
| Prometheus | `http://localhost:9090` | 监控指标查询 |
| Grafana | `http://localhost:3001` | 默认账号密码：`admin / admin` |

---

## 关联项目

- **[Group Agent](https://github.com/ZoranYuan/Room-Agent)**：面向 LinkChat 群聊的 AI 助手服务（Python + LangGraph + FastAPI + Milvus），通过 gRPC 与本系统联动，提供群聊未读摘要与混合检索 RAG 问答能力。
