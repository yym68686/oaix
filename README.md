# oaix-gateway

从 `oai-x` 单独拆出的精简项目，只保留这些能力：

- key 池持久化与状态维护
- 请求前选择可用 key
- refresh token 换 access token
- 429 配额冷却
- 401/403 失效处理
- `/v1/responses` 端点网关代理
- OpenAI 兼容的 `/v1/images/generations`、`/v1/images/edits` 图片接口
- 基于 RT 历史链的 key 去重

明确不包含原项目的这些部分：

- 注册 OpenAI/Codex 账号
- 邮箱供应商接入
- Sentinel/注册补号流程
- 自动补号脚本和相关后台任务

## 目录

- `cmd/oaix-gateway`: Go 网关主进程，承载 OpenAI-compatible API、管理 API、token snapshot 调度、流式代理。
- `cmd/oaix-migrate`: Go 数据库完整迁移/修复工具。源码本地运行时 gateway 默认只检查 schema；容器镜像为适配 Fugue 单容器部署，默认 `OAIX_AUTO_MIGRATE_ON_STARTUP=true`，只按当前 schema version 执行对应的增量启动迁移，避免在线升级重放历史数据修复并长时间持有无关表锁。
- `cmd/oaix-worker`: Go 后台 worker，当前负责 request log outbox drain。
- `internal/*`: Go 终局实现的配置、存储、代理、token 池、日志、transport、observability 等模块。
- `oaix_gateway/*`: Python 旧实现，保留为行为参考和回归测试来源。
- `import_tokens.py`: Python 旧实现的本地导入辅助脚本。

## 环境变量

- `DATABASE_URL`: PostgreSQL DSN，默认 `postgresql+asyncpg://postgres:postgres@127.0.0.1:5432/oaix_gateway`
- `SERVICE_API_KEYS`: 服务端鉴权 key，多个用逗号分隔；未设置时不鉴权
- `CORS_ALLOW_ORIGINS`: 浏览器跨域允许的 Origin 列表，逗号分隔；默认 `*`
- `CORS_ALLOW_ORIGIN_REGEX`: 浏览器跨域允许的 Origin 正则；默认不设置
- `CORS_ALLOW_CREDENTIALS`: 是否允许浏览器跨域携带 credentials；默认 `false`
- `CODEX_BASE_URL`: 上游 Codex responses 地址。默认 `https://chatgpt.com/backend-api/codex/responses`
- `CODEX_AGENT_IDENTITY_AUTH_API_URL`: Agent Identity task 注册 API 根地址。默认 `https://auth.openai.com/api/accounts`
- `MAX_REQUEST_ACCOUNT_RETRIES`: 单次请求最多切换多少个 key，默认 `100`
- `PROXY_MAX_ACTIVE_RESPONSES`: 网关同时处理的 `/v1/responses*` 请求上限，默认 `64`
- `PROXY_QUEUE_TIMEOUT_SECONDS`: 达到并发上限后排队等待秒数，默认 `1`
- `TOKEN_POOL_SNAPSHOT_MAX_AGE_SECONDS`: 内存 key 池快照最大复用时间，默认 `10`
- `PROMPT_CACHE_AFFINITY_ENABLED`: 是否启用 prompt cache 亲和调度，默认 `true`
- `PROMPT_CACHE_AUTO_KEY_ENABLED`: 请求未带 `prompt_cache_key` 时是否自动从稳定上下文派生，默认 `true`
- `PROMPT_CACHE_MAX_LANES_PER_KEY`: 每个 cache key 最多绑定多少个 key lane，默认 `3`
- `PROMPT_CACHE_PRIMARY_WAIT_MS`: primary lane 满载时最多短等毫秒数，默认 `500`
- `PROMPT_CACHE_LANE_WAIT_MS`: 所有已绑定 lane 满载时的二次短等毫秒数，默认 `100`
- `PROMPT_CACHE_GLOBAL_FALLBACK_ENABLED`: lanes 都不可用时是否允许走全局低负载 key，默认 `true`
- `PROMPT_CACHE_SESSION_ID_MODE`: prompt cache 请求的上游 `Session_id` 选择策略，默认使用由 cache key 派生的稳定值；设为 `header` 可恢复优先透传客户端 header
- `PROMPT_CACHE_PREVIOUS_OWNER_WAIT_MS`: `previous_response_id` owner key 满载时最多短等毫秒数，默认 `800`
- `PROMPT_CACHE_PREVIOUS_REPLAY_FALLBACK_ENABLED`: owner 忙时是否允许 `previous_response_id` 请求 fallback 到 prompt cache lanes，仅在调用方已保证 stateless replay 时开启，默认 `false`
- `PROMPT_CACHE_REBIND_PRIMARY`: spillover 是否覆盖 primary lane，默认 `false`
- `PROMPT_CACHE_LANE_TTL_SECONDS`: cache key lane 状态空闲保留秒数，默认 `3600`
- `PROMPT_CACHE_RETENTION_BATCH_SIZE` / `PROMPT_CACHE_RETENTION_MAX_BATCHES`: 过期 lane 与 response owner 绑定的单轮清理批大小和最大批数，默认 `1000` / `10`
- `IMAGE_REQUEST_MAX_ACCOUNT_RETRIES`: 图片接口单次请求最多切换多少个 key，默认 `8`
- `IMAGE_INPUT_MAX_PER_REQUEST`: 单次图片请求最多允许多少张输入图片，默认 `249`；达到上游 `input-images per min` 桶大小前直接拒绝超大请求
- `IMAGE_UPLOAD_MAX_BYTES`: multipart 图片上传单文件最大字节数，默认 `26214400`（25 MiB）
- `UPSTREAM_MAX_REQUEST_BODY_BYTES`: 入站代理请求体最大字节数，默认 `0`（不限制；由上游 edge / 调用入口控制）
- `UPSTREAM_NON_STREAM_MAX_RESPONSE_BYTES`: 非流式上游响应聚合最大字节数，默认 `67108864`（64 MiB）
- `OAIX_IDEMPOTENCY_ENABLED`: 是否接受 `/v1/*` 请求的路由尝试级幂等协议，默认 `true`；只有显式携带 `X-OAIX-Routing-Attempt-ID` 才启用
- `OAIX_IDEMPOTENCY_TTL_SECONDS`: 已完成响应可重放的保留时间，默认 `900`
- `OAIX_IDEMPOTENCY_LEASE_SECONDS` / `OAIX_IDEMPOTENCY_HEARTBEAT_SECONDS`: 执行租约与续租间隔，默认 `120` / `30`
- `OAIX_IDEMPOTENCY_WAIT_TIMEOUT_SECONDS`: 同一尝试的并发副本等待原执行完成的最长时间，默认 `1800`
- `OAIX_IDEMPOTENCY_EXECUTION_TIMEOUT_SECONDS`: 调用方断连后，原尝试继续完成的最长时间，默认 `1800`
- `OAIX_IDEMPOTENCY_MAX_RESPONSE_BYTES`: 单个可重放响应的最大捕获字节数，默认 `16777216`（16 MiB）；超限响应仍正常返回，但不会缓存为可重放结果
- `STREAM_CAPTURE_MAX_BYTES`: 流式响应中用于错误/统计解析的最大捕获字节数，默认 `8388608`（8 MiB）；超过后继续透传但停止内存捕获
- `IMAGE_RATE_LIMIT_DEFAULT_COOLDOWN_SECONDS`: `gpt-image-2` 撞到上游 `input-images` 短速率限制且未返回明确重试时间时的 scoped 冷却秒数，默认 `5`
- `IMAGE_RATE_LIMIT_MIN_COOLDOWN_SECONDS`: 解析到 `Please try again in ...` 时的最小 scoped 冷却秒数，默认 `1`
- `DEFAULT_USAGE_LIMIT_COOLDOWN_SECONDS`: 429 且没有明确重置时间时的部署默认冷却秒数，默认 `300`；普通 429 可在设置页或 `/admin/ordinary-429-cooldown` API 中即时覆盖
- `OAIX_401_RECOVERY_ENABLED`: 是否启用 5xteam 网站 OAuth 恢复，默认 `true`。仅原始 `plan_type` 精确为 `self_serve_business_prolite` 且有当前 401 失效事件的 OAuth 账号可进入；其它计划、手动禁用、Agent Identity、已明确封禁的账号不触发。
- `OAIX_SIGNED_RECOVERY_URL`: 带 `x_revive_manifest` 签名原文件的账号优先使用的恢复站，默认 `https://zzledu.kdns.fr`；独立于旧站的恢复退避。
- `OAIX_401_RECOVERY_URL`: 恢复服务根 URL，默认 `https://5xteam.shop`。请求只发送账号名称，不发送旧 access/refresh token。
- `OAIX_AUTO_QUOTA_RECOVERY_ENABLED`: 是否后台检查仍处于 usage-limit 冷却、但原始额度窗口均已大于 `0` 或额度查询报错的账号，并用固定 `gpt-5.4-mini` 完整请求验证；成功时提前恢复，明确永久凭据错误时自动禁用，默认 `true`
- `OAIX_AUTO_QUOTA_RECOVERY_STARTUP_DELAY_SECONDS`: 自动额度恢复首次扫描前等待秒数，默认 `30`
- `OAIX_AUTO_QUOTA_RECOVERY_SCAN_INTERVAL_SECONDS`: 自动额度恢复候选扫描间隔秒数，默认 `30`
- `OAIX_AUTO_QUOTA_RECOVERY_RECHECK_INTERVAL_SECONDS`: 同一冷却账号主动重查额度的最小间隔秒数，默认 `900`
- `OAIX_AUTO_QUOTA_RECOVERY_QUOTA_MAX_AGE_SECONDS`: 可直接复用控制台已获取原始额度快照的最大年龄秒数，默认 `120`
- `OAIX_AUTO_QUOTA_RECOVERY_PROBE_RETRY_SECONDS`: 同一账号两次主动验证的最小间隔秒数，默认 `900`
- `OAIX_AUTO_QUOTA_RECOVERY_BATCH_SIZE` / `OAIX_AUTO_QUOTA_RECOVERY_CONCURRENCY`: 每轮最多处理账号数与最大并发，默认 `24` / `4`
- `REQUEST_LOG_WRITE_CONCURRENCY`: 请求日志异步写入并发数，默认 `2`
- `REQUEST_LOG_WRITE_BATCH_SIZE`: 请求日志异步写入批大小，默认 `50`
- `REQUEST_LOG_WRITE_QUEUE_MAX_SIZE`: 请求日志写入队列最大长度，默认 `2000`；满队列时会丢弃日志而不阻塞请求
- `REQUEST_LOG_RETENTION_DAYS`: 请求日志保留天数，默认 `30`；只删除已结束且 analytics 聚合完成、且最终完成时间不晚于聚合时间的行；设为 `0` 关闭清理
- `REQUEST_ATTEMPT_RETENTION_DAYS`: 已完成请求尝试诊断记录保留天数，默认 `7`；只清理已完成 attempt，不影响路由或计费
- `REQUEST_LOG_CLEANUP_INTERVAL_SECONDS`: 请求日志清理后台任务间隔秒数，默认 `3600`
- `ADMIN_REQUESTS_CACHE_TTL_SECONDS`: `/admin/requests` 汇总与图表缓存 TTL，默认 `5`
- `ADMIN_TOKEN_COUNTS_CACHE_TTL_SECONDS`: `/admin/tokens` 统计计数缓存 TTL，默认 `2`
- `IMPORT_JOB_MAX_CONCURRENCY`: 后台导入 key 的 OAuth 验证最大并发数，默认 `16`
- `IMPORT_STAGING_INSERT_BATCH_SIZE`: 导入 staging 明细批量写入大小，默认 `1000`
- `IMPORT_PUBLISH_BATCH_SIZE`: 验证成功后发布到正式 key 池的批大小，默认 `20`
- `IMPORT_PUBLISH_FLUSH_INTERVAL_SECONDS`: 多批发布之间的间隔秒数，默认 `0.5`
- `IMPORT_JOB_RESPECT_RESPONSE_TRAFFIC`: 后台导入是否为活跃 `/v1/responses*` 流量让路，默认 `false`；仅建议作为过载保护开关临时开启
- `TOKEN_IMPORT_PAYLOAD_SECRET`: staging 区 `encrypted_payload` 的加密密钥；未设置时会从 `DATABASE_URL` 派生
- `API_KEY_ENCRYPTION_SECRET`: 用户 API Key 可复制明文的服务端加密密钥；未设置时复用 `TOKEN_IMPORT_PAYLOAD_SECRET`，再未设置则从 `DATABASE_URL` 派生。生产环境建议显式配置并保持稳定。
- `ADMIN_DATABASE_POOL_SIZE` / `ADMIN_DATABASE_MAX_OVERFLOW` / `ADMIN_DATABASE_POOL_TIMEOUT_SECONDS`: 管理端 DB 池参数
- `IMPORT_DATABASE_POOL_SIZE` / `IMPORT_DATABASE_MAX_OVERFLOW` / `IMPORT_DATABASE_POOL_TIMEOUT_SECONDS`: 导入 worker DB 池参数
- `REQUEST_LOG_DATABASE_POOL_SIZE` / `REQUEST_LOG_DATABASE_MAX_OVERFLOW` / `REQUEST_LOG_DATABASE_POOL_TIMEOUT_SECONDS`: 请求日志写入 DB 池参数
- `FUGUE_OBSERVABILITY_ENDPOINT` / `OTEL_EXPORTER_OTLP_ENDPOINT`: 可选 Fugue telemetry-agent HTTP 端点，例如 `http://fugue-fugue-telemetry-agent:7834`；未设置时不启用，业务行为与当前一致
- `FUGUE_OBSERVABILITY_SERVICE_NAME`: 可选观测服务名，默认 `oaix`
- `FUGUE_OBSERVABILITY_SERVICE_VERSION`: 可选观测版本标记
- `FUGUE_OBSERVABILITY_QUEUE_MAX_SIZE`: Fugue 观测旁路发送队列大小，默认 `1000`；满队列时丢弃诊断事件，不阻塞请求
- `FUGUE_OBSERVABILITY_EXPORT_TIMEOUT_SECONDS`: Fugue 观测 HTTP 发送超时，默认 `2`
- `FUGUE_OBSERVABILITY_SAMPLE_RATE`: 成功请求诊断采样率，默认 `1`；错误请求始终保留诊断事件
- `FUGUE_OBSERVABILITY_TENANT_ID` / `FUGUE_OBSERVABILITY_PROJECT_ID` / `FUGUE_OBSERVABILITY_APP_ID` / `FUGUE_OBSERVABILITY_RUNTIME_ID`: 可选 Fugue 观测身份字段；部署在 Fugue 内部时通常由平台侧 telemetry-agent 注入
- `FUGUE_OBSERVABILITY_REQUEST_SUMMARY_ENABLED` / `FUGUE_OBSERVABILITY_STAGE_SPANS_ENABLED` / `FUGUE_OBSERVABILITY_METRICS_ENABLED`: 分别控制 request summary、阶段 span、低基数 metric 诊断副本，默认均开启
- `IMPORT_RESPONSE_IDLE_GRACE_SECONDS`: 导入 key 遇到活跃 `/v1/responses*` 流量时，等流量清空后再额外静默多久继续补号，默认 `0.25`
- `IMPORT_WAIT_TIMEOUT_SECONDS`: 导入 key 在为活跃 `/v1/responses*` 流量让路时，最多等待多久；超时后不再整批返回 `503`，而是记一次超时并继续低优先级导入，默认 `30`
- `HOST`: 内置启动命令监听地址，默认 `0.0.0.0`
- `PORT`: 内置启动命令端口，默认 `8000`

## 安装

```bash
go mod download
```

## 启动

```bash
export DATABASE_URL='postgresql://oaix:oaix_password@127.0.0.1:5432/oaix_gateway'
go run ./cmd/oaix-migrate
go run ./cmd/oaix-gateway
```

在「导入 Key」中可以逐行粘贴 OpenAI 官方 API Key（`sk-…`），也可以粘贴或上传包含 `api_key`、`OPENAI_API_KEY` 字段的 JSON 对象或对象数组。只导入属于自己的官方密钥。导入时仅检查格式并按用户去重，新密钥默认私有。手动测试和实际调用会访问 `https://api.openai.com` 并按项目用量计费。官方密钥不参与 ChatGPT 额度查询、OAuth 刷新或 sub2api 的 OAuth 同步。

导入本地 access token 文件并启动：

```bash
OAIX_ACCESS_TOKEN_FILE='/Users/yanyuming/Downloads/at.txt' \
SERVICE_API_KEYS='change-me' \
go run ./cmd/oaix-gateway
```

启动后直接打开：

```bash
http://127.0.0.1:8000/
```

## 多用户鉴权模型

oaix 现在区分三类 API Key：

- `SERVICE_API_KEYS` 环境变量：最高权限 Service API Key，可调用全部 `/admin/*`、`/api/admin/*`、`/api/*` 和 `/v1/*`。直接代理 `/v1/*` 时默认使用 bootstrap 用户池；如需指定用户池，传 `X-OAIX-Act-As-User: <user_id>`。
- 平台用户 API Key：用户注册或登录后创建，只能操作自己的 `/api/*` 资源和自己的 `/v1/*` 代理流量。
- 管理员 API Key：数据库 `api_keys` 中 role 为 `admin` / `readonly_admin` / `service` 的 key。`readonly_admin` 可以读取管理资源，但不能执行 POST/PATCH/DELETE。

资源归属以 `owner_user_id` 为边界。用户导入的 key、OAuth 会话、导入批次、请求日志、成本聚合和 prompt-cache 亲和状态都会写入 owner 维度。管理员读取全局资源时使用 `/api/admin/*` 或旧 `/admin/*`；普通用户自助管理使用 `/api/*`。

普通用户可以通过前端“设置”页或 `GET` / `POST` / `DELETE /api/me/token-concurrency` 按 token 计划设置每个 Key 的并发上限。用户对某个计划设置的上限优先于管理员的全局 `active_stream_cap`；未覆盖的计划继续继承管理员默认值。该限制按 token 所有者生效，因此用户共享到 marketplace 的 Key 也遵守所有者配置。

计划模型白名单通过 `GET` / `POST` / `DELETE /api/me/token-models` 管理。`POST` 请求格式为 `{"plan_models":{"free":["gpt-5.4-mini"],"pro":["gpt-5.5","gpt-5.6-sol"]}}`；出现的计划键是用户显式覆盖，空数组表示该计划禁用全部模型，省略计划则继续继承管理员设置或内置默认值。用户覆盖优先于 `/admin/token-models` 的管理员默认，但不能绕过 OAIX 从官方每计划模型目录探测到的能力边界。白名单按 token 所有者应用，自用与 marketplace 流量行为一致。

内置默认模型权限为所有计划开启 `gpt-6-sol` 和 `gpt-6-luna`（包括 Free 和未知计划）；`gpt-6-astra` 继续仅对非 Free 计划默认开启。已有管理员或用户显式覆盖继续优先生效；恢复默认后应用上述规则，实际可用性仍受官方账号能力限制。默认策略发布不迁移或重写已有白名单，管理员可通过上述 API 独立调整配置。

网关启动时和每 6 小时检查一次 npm 的 `@openai/codex` 稳定版元数据。仅使用版本号，不下载或执行软件包。进程初始版本为 `0.180.0`，检查失败时保留当前版本，15 分钟后重试。版本升级后，各活跃账号会在下一次使用时重新获取当前计划的官方模型目录。

目录按账号所有者和计划隔离。普通请求、Fast 请求和模型列表查询都能触发刷新。缓存有效 15 分钟，过期后，已有模型可立即使用上次结果并触发后台刷新。如果旧目录无法满足请求的模型或 Fast 能力，首次请求会等待同一次刷新完成，最长等待 4 秒。失败后退避 1 分钟，上一次成功结果最长可保留 24 小时。未设置白名单时，新文本模型按计划默认启用。费用估算、图片工具与 Fast 能力沿用独立规则。

`GET /v1/models` 返回当前所有者可选模型的并集。指定 `client_version` 时返回 Codex 原生目录，网关统一采用自动发现的稳定版本探测。通过响应头 `X-OAIX-Models-Client-Version` 和 `X-OAIX-Models-Source` 核对版本、官方目录和降级状态。用户及管理员可以在设置页查看各计划的可用模型。

GPT-6 Sol/Luna 用量估算采用 [OpenAI 官方价格](https://developers.openai.com/api/docs/pricing)：每百万 token 的输入／缓存写入／缓存读取／输出单价分别为 Sol `$2 / $2.5 / $0.2 / $10`、Luna `$0.1 / $0.125 / $0.01 / $0.5`；输入超过 272K 时整次请求输入和缓存费率翻倍，输出费率乘 1.5。这两个模型的长上下文计费不受已有 Astra 专属开关影响。OAIX 使用订阅账号，Fast 按 [Codex 的 2.5 倍积分费率](https://learn.chatgpt.com/docs/agent-configuration/speed)估算。已有模型计费策略保持不变。

## 路由尝试级幂等

受信任的路由层可在 `/v1/*` 请求上发送 `X-OAIX-Routing-Attempt-ID`。同一 owner、同一尝试 ID、同一请求指纹的并发请求只执行一次；已完成的 `<500` 响应会原样重放，并通过 `X-OAIX-Idempotency-Status` 返回 `executed` 或 `replayed`。同一尝试 ID 搭配不同请求会返回 `409`，协调存储不可用时会在调用上游前返回 `503`。

该 ID 表示“路由层已经选定 OAIX 后的一次渠道尝试”，不是整个用户请求 ID。路由层主动切换到另一个渠道时必须生成新的尝试 ID；这样既能消除同一次 OAIX 调用的传输重发，又不会阻止现有的跨渠道 fallback。OAIX 的 5xx、超过捕获上限的响应和过期/失败租约不会被重放，后续同 ID 可以开启新的 generation，保持 availability-first 语义。

注册只需要邮箱和密码：

```bash
curl -X POST http://127.0.0.1:8000/api/auth/register \
  -H 'Content-Type: application/json' \
  --data '{"email":"user@example.com","password":"change-me"}'
```

用户拿到返回的 `api_key.plaintext_key` 后即可调用自己的接口：

```bash
curl http://127.0.0.1:8000/api/tokens \
  -H "Authorization: Bearer $OAIX_USER_KEY"
```

根路径现在带一个前端控制台，可展示：

- 当前有效 key 数量
- 正在冷却的 key 数量
- 已禁用的 key 数量
- 请求总数、成功/失败数、平均首字时间
- 最近请求日志，包括请求端点、状态码、首字时间、尝试次数和错误摘要
- 可按搜索、状态、计划和排序全局查询 key 状态列表
- 可独立查看导入批次，并从批次进入关联 key
- 导入 key 的表单和 JSON 文件导入入口

## Docker Compose

项目根目录已经带了 `docker-compose.yml` 和 `Dockerfile`，可以直接启动 PostgreSQL 和网关：

```bash
docker compose up -d --build
```

默认行为：

- `postgres`: PostgreSQL 16
- `migrate`: 显式执行 Go schema migration
- `gateway`: Go Web 控制台 + `/v1/responses`、`/v1/chat/completions`、`/v1/images/*` 网关；容器内默认启动前执行版本化增量迁移，避免没有独立 migration job 的部署平台启动失败
- `worker`: Go request log outbox worker

常用环境变量：

```bash
export GATEWAY_PORT='8000'
export POSTGRES_DB='oaix_gateway'
export POSTGRES_USER='oaix'
export POSTGRES_PASSWORD='oaix_password'
export SERVICE_API_KEYS='change-me'
export CORS_ALLOW_ORIGINS='https://your-app.example'
export CODEX_BASE_URL=''
export PROMPT_CACHE_AFFINITY_ENABLED='true'
export PROMPT_CACHE_AUTO_KEY_ENABLED='true'
export PROMPT_CACHE_MAX_LANES_PER_KEY='3'
export PROMPT_CACHE_PRIMARY_WAIT_MS='500'
export PROMPT_CACHE_LANE_WAIT_MS='100'
export PROMPT_CACHE_GLOBAL_FALLBACK_ENABLED='true'
export PROMPT_CACHE_PREVIOUS_OWNER_WAIT_MS='800'
export PROMPT_CACHE_PREVIOUS_REPLAY_FALLBACK_ENABLED='false'
export PROMPT_CACHE_REBIND_PRIMARY='false'
export PROMPT_CACHE_LANE_TTL_SECONDS='3600'
export IMPORT_JOB_MAX_CONCURRENCY='16'
export IMPORT_STAGING_INSERT_BATCH_SIZE='1000'
export IMPORT_PUBLISH_BATCH_SIZE='20'
export IMPORT_PUBLISH_FLUSH_INTERVAL_SECONDS='0.5'
export IMPORT_JOB_RESPECT_RESPONSE_TRAFFIC='false'
export IMPORT_RESPONSE_IDLE_GRACE_SECONDS='0.25'
export IMPORT_WAIT_TIMEOUT_SECONDS='30'
export REQUEST_LOG_WRITE_CONCURRENCY='1'
export OAIX_AUTO_MIGRATE_ON_STARTUP='true'
export REQUEST_LOG_WRITE_BATCH_SIZE='250'
export REQUEST_LOG_WRITE_QUEUE_MAX_SIZE='20000'
export REQUEST_LOG_RETENTION_DAYS='30'
export REQUEST_LOG_CLEANUP_INTERVAL_SECONDS='3600'
export ADMIN_REQUESTS_CACHE_TTL_SECONDS='5'
export ADMIN_TOKEN_COUNTS_CACHE_TTL_SECONDS='2'
export IMAGE_UPLOAD_MAX_BYTES='26214400'
export UPSTREAM_MAX_REQUEST_BODY_BYTES='0'
export UPSTREAM_NON_STREAM_MAX_RESPONSE_BYTES='67108864'
export STREAM_CAPTURE_MAX_BYTES='8388608'
```

启动后打开：

```bash
http://127.0.0.1:8000/
```

如果设置了 `SERVICE_API_KEYS`，前端右侧导入面板里填同一个 key 即可查看明细和导入。

## 导入 key

导入单个 token JSON：

```bash
curl -X POST http://127.0.0.1:8000/admin/tokens/import \
  -H "Authorization: Bearer $SERVICE_KEY" \
  -H "Content-Type: application/json" \
  --data @token_example.json
```

导入多个 token JSON 文件：

```bash
python import_tokens.py token_*.json
```

前端控制台里除了 JSON，也支持直接粘贴逐行格式。只有 refresh token 时可以每行一个：

```text
refresh_token_1
refresh_token_2
refresh_token_3
```

如果已经有账号 ID，也可以继续使用兼容格式：

```text
account_id_1,refresh_token_1
account_id_2,refresh_token_2
account_id_3,refresh_token_3
```

如果只有 JWT 格式的 access token，也可以直接每行粘贴一个：

```text
access_token_1
access_token_2
access_token_3
```

Go 版支持 access token、refresh token，以及 sub2api 导出的 OpenAI Agent Identity 账号。`POST /admin/import/parse` / `POST /admin/import/upload` 负责服务端解析预览，`POST /admin/import/jobs` 创建异步导入 job；旧 `POST /admin/tokens/import` 仍保留兼容，会同步完成一次导入并创建 completed job。refresh token 会在导入预处理或 worker 校验阶段换取 access token；Agent Identity 会校验 PKCS#8 Ed25519 私钥并通过独立凭证表进入正式 token 池，请求时动态签发 assertion，task 失效时只自动注册并重试一次。

导入去重规则：

- 不再按 `account_id` 或 `email` 合并
- 同一个工作空间下允许存在多个相同 `account_id`、但不同 `refresh_token` 的账号
- Agent Identity 按 `agent_runtime_id` 匹配；共享同一 workspace/account 的不同 runtime 会保留为独立账号
- 系统会为每条 key 记录保存 RT 历史链；如果后续轮转出了 `rt2`、`rt3`，再次导入这些 RT 会命中同一条记录并判为重复
- 如果重复的是当前仍在使用的最新 RT，导入会视为“更新现有记录”
- 如果重复的是历史旧 RT，导入会直接跳过，不会把当前最新 RT 回滚成旧值
- 前端导入时可选择把本批新增/更新的 key 放到请求队列开头或最后，默认放到开头
- 批量导入 access token 时，Go 版使用短事务 upsert 正式池，并在导入后刷新内存 token 池快照
- 正常 `/v1/responses*` 请求从内存 token 池快照选择 key；DB 仅作为启动/快照重建来源，以及请求日志和 token 状态的异步持久化目标

## 接口

- `GET /healthz`: 查看可用 key 数量与状态
- `GET /admin/openapi.json`: 查看管理 API OpenAPI 快照
- `GET /admin/tokens`: 查看 key 列表与统计，支持 `limit` / `offset` 分页，以及 `q` / `status` / `plan` / `sort` / `import_job_id` / `import_batch_id` / `source` / `source_file` / 时间范围 / 错误筛选查询
- `GET /admin/tokens/{id}`: 查看单个 key
- `PATCH /admin/tokens/{id}`: 更新非 secret 元数据，例如备注、计划、邮箱、账号、来源
- `POST /admin/tokens/{id}/activation`: 启用/禁用 key
- `POST /admin/tokens/{id}/remark`: 更新 key 备注
- `POST /admin/tokens/{id}/cooldown` / `DELETE /admin/token-cooldown/{id}`: 设置/清除冷却
- `POST /admin/tokens/{id}/secrets`: 安全写入/轮换 access token、refresh token、id token
- `GET /admin/requests`: 查看请求次数汇总与请求日志，支持 request/model/endpoint/status/token/account/stream/time 筛选；默认不做大表精确总数统计，传 `include_total=true` 才返回精确总数
- `POST /admin/experiments/responses?token_id=<id>`：管理员专用实验旁路；每次最多一次上游尝试，可用 `endpoint=responses|chat`、`fingerprint_enabled=true|false` 或 `fingerprint_mode=off|device|session|full`、`user_agent`、`originator`、`session_id`、`connection_close=true|false`、`disable_compression=true|false`、`http1_only=true|false` 做本次请求覆盖，不改变普通 `/v1/responses` 或账号默认设置
- `POST /admin/import/parse`: 服务端解析粘贴文本
- `POST /admin/import/upload`: 服务端解析上传文件
- `POST /admin/import/jobs`: 创建异步导入 job
- `POST /admin/tokens/import`: 兼容旧导入接口，导入单个 key、key 数组，或 `{"tokens": [...], "import_queue_position": "front|back"}` 批量导入
- `GET /admin/tokens/import-batches`: 查看导入批次
- `GET /admin/tokens/import-jobs/{id}`: 查看导入 job
- `POST /admin/tokens/import-jobs/{id}/cancel`: 取消导入 job
- `GET /admin/import/jobs/{id}/items` / `GET /admin/import/jobs/{id}/tokens`: 分页查看批次 item 和关联 key
- `GET /admin/settings` / `POST /admin/settings/{key}`: 查看/更新设置
- `POST /v1/responses`: 代理到上游 Codex responses
- `POST /v1/chat/completions`: 使用默认 Codex 后端时，将对话、图文输入和函数调用转换为 Responses，返回 Chat Completions JSON 或 SSE。仅支持单个候选，流式工具调用在终态发送。Codex 链路不保证采样参数和输出长度参数生效。使用 OpenAI API Key 或配置了 `CHAT_COMPLETIONS_BASE_URL` 时保留原生 Chat 转发
- `POST /v1/responses/compact`: 代理到上游 Codex responses compact
- `POST /v1/images/generations`: OpenAI 兼容图片生成，内部转到 Codex responses 的 `image_generation` tool
- `POST /v1/images/edits`: OpenAI 兼容图片编辑，支持 JSON 和 multipart form-data，内部转到 Codex responses 的 `image_generation` tool
- `GET /`: Web 控制台

## 网关行为

- 只会选择 `is_active=true` 且 `cooldown_until` 不在未来的 key
- Codex `/v1/responses` 及内部转到 Responses 的图片请求默认使用账号级 `session` 指纹收敛：`installation_id` 和 `session_id` 对同一上游账号恒定，`thread_id` 按账号与客户端原始 `session-id` 确定性派生，`turn_id` 每个入站请求新生成；相关请求头、`x-codex-turn-metadata` 和请求体 `client_metadata` 会保持一致。`/v1/responses/compact` 保持原有协议，不注入该元数据
- `/v1/responses/compact` 会透传到上游 `/responses/compact`；上游不支持 `store` 参数，网关会先移除该字段，非流式调用时也不会自动补 `stream`
- 下游如果把 `/v1/responses` 当非流式调用，网关会自动把上游改成 `stream=true`，先在网关内收完整个 SSE，再拼成一个普通 JSON 响应返回
- `/v1/images/generations` 和 `/v1/images/edits` 默认把 `model` 当作图片工具模型处理；未指定时默认 `gpt-image-2`，内部主模型固定走 `gpt-5.5`
- 图片接口内部统一走上游 `/responses` 的 `image_generation` tool；非流式会在网关内收完整个 SSE 后再拼成 OpenAI Images API 形状，流式会把上游 responses 事件改写成 `image_generation.*` / `image_edit.*`
- 图片编辑或 `gpt-image-2` responses 请求的输入图片数超过 `IMAGE_INPUT_MAX_PER_REQUEST` 时，网关直接返回 `400`
- `gpt-image-2` 上游返回 `429 rate_limit_exceeded` 且命中 `input-images` 速率桶时，只会对当前 key 的图片桶做短冷却并自动重试下一个 key，不影响该 key 处理其他模型
- 普通上游 5xx 或传输错误只会在当前请求内排除该 key 并切换下一把 key，不会持久冷却账号；只有明确的 `429` 额度/速率限制、认证失败或账号失效才会更新 key 健康状态
- 流式 `/v1/responses*` 会先预读开头的 SSE 状态事件；如果前缀已经是 `response.failed` / `type=error` / 不完整流 / 预读阶段网络错误，就不会先把坏流交给客户端，而是留在网关里切下一把 key
- 新 `/admin/import/jobs` 路由会创建异步 staging job，由 worker 校验 refresh token 并发布到正式 key 池；旧 `/admin/tokens/import` 保持同步兼容，会预处理 refresh token 后直接 upsert 并创建 completed job
- 未验证或验证失败的 refresh token 不会进入正式池；正常请求最多只会感知到“新 key 稍后可用”，不会替导入任务试错
- 如果上游返回 `429` 且 `error.type=usage_limit_reached`，会按 `resets_in_seconds` 或 `resets_at` 冷却当前 key，然后自动重试下一个 key
- 如果上游返回 `402 {"detail":{"code":"deactivated_workspace"}}` 或 `401` 且 `error.code=account_deactivated`，会永久停用该 key
- 如果 refresh token 明确已经失效，例如 `refresh_token_reused` / `invalid_grant` / “Please try signing in again”，网关会清空 access token 并永久停用该 key
- 如果 key 是 access-token-only，网关不会刷新；JWT 过期或上游返回 `401/403` 时会清空 access token 并永久停用该 key
- 如果上游返回普通 `401/403`，会清空当前 access token，并尝试刷新/切换下一个 key

## 401 网站自动恢复

后台每 15 秒扫描当前 401 失效账号，串行调用网站 `POST /api/cdk/replenish-email-gpt`，并轮询 `/api/cdk/replenish-email-gpt/status/{jobKey}`。业务请求继续通过现有账号池切换其它账号，无需等待网站 OAuth 完成。

账号名优先采用导入原始 `name` 或备注中与邮箱匹配的 `邮箱----空间名称`；缺失时采用该网站导出的常规格式 `邮箱----myWorkspace-` 加 workspace UUID 最后六位，并始终校验返回的完整 workspace ID。自定义空间可在 OAIX 备注中保存完整网站账号名。网站没有对应 RT 记录、用户已被移出空间或账号被停用时，不能自动生成有效凭据。

只有新 JWT 的邮箱、workspace 和原始订阅类型全部匹配，且通过该账号代理收到完整 `gpt-5.6-luna` 的 `response.completed` 后，才在原 token ID 上原子替换凭据并恢复可用。保留 owner、共享、价格、代理和并发设置；恢复期间发生的手动修改或凭据更新会阻止写入。失败不会导入新账号，也不会提前将旧账号标记可用。

任务结果记录在 `token_state_events` 的 `oauth_401_recovery_started`、`oauth_401_recovery_result`、`oauth_401_recovered` 事件，并输出不含凭据的 `401 recovery completed` 日志。每个账号两次提交至少间隔 15 分钟，24 小时最多 3 次；明确缺失空间/RT、封禁或身份不匹配时等待 24 小时。重启保留这些间隔，HTTP 200 本身不代表恢复成功。

### 带签名文件的新站恢复

原始 Sub2API JSON 包含 `x_revive_manifest` 时，原生上传、粘贴解析、JSON 导入及兼容 `/api/v1/admin/accounts/data` 导入会按账号所有者加密保存完整文件。预览只返回文件引用，异步 OAuth 校验保留引用，发布账号时校验 owner、邮箱和 workspace 并绑定；不会重新拼接签名文件或将它放入账号查询响应。加密密钥复用 `API_KEY_ENCRYPTION_SECRET`（未设置时使用现有 DATABASE_URL 派生方式），密钥必须稳定。

有绑定文件的账号调用新站 `/api/revive/v1/verify/start` → 检测完成 → `/tasks?preflight_id=...&auto_start=1` → 任务完成 → `/tasks/{id}/download?scope=all&format=json`。任务 token 加密保存且只放授权头；状态查询支持重启续查。文件级租约避免同一签名批次并发重登；不确定是否被接收的 POST 不自动重发，返回 `submission_uncertain` 供人工核对。普通任务只恢复网站确认的失效账号，不使用 force_reauth。整个签名文件中的账号必须都是 `self_serve_business_prolite`；混合其它订阅的文件不能自动重登（不能擅自裁剪破坏签名）。

下载结果先保存为该文件的加密最新结果，只有目标邮箱、完整 workspace ID、原始订阅、有效期匹配且模型返回完整 `response.completed`，才在原账号 ID 上原子更新凭据并恢复可用。原文件始终保留；下一轮优先提交包含目标账号的最新签名导出，避免复用原文件命中旧的已完成任务。无论文件中包含几个账号，每个账号都必须经模型探测才激活。

旧账号可调用 `POST /admin/tokens/{id}/recovery-document`（用户入口 `/api/tokens/{id}/recovery-document`），请求体直接为完整原签名 JSON，沿用账号管理鉴权。该接口只绑定文件，不导入账号、不覆盖凭据、不手动激活；原来已记录 401 的账号由后台自动接手。只读 key 不可写，普通用户只能绑定自己的账号，文件必须包含同一邮箱与 workspace。

账号列表/详情的 `recovery_401` 字段返回 provider、实际恢复状态、原因、签名文件保存状态和最早重试时间。控制台“自动恢复”与“最后错误”分开显示，避免将原始 401 的等待说明误当成当前任务结果。
