# burncloud/router

BurnCloud 的模型中转。按 [burncloud/next](https://github.com/burncloud/next) 0.11.0 的契约实现，计费走 [burncloud/billing](https://github.com/burncloud/billing) 0.7.0、定价走 [burncloud/pricing](https://github.com/burncloud/pricing) 0.3.0、目录走 [burncloud/supply](https://github.com/burncloud/supply) 0.1.0、身份走 [burncloud/identity](https://github.com/burncloud/identity) 0.2.0。

## 结构

仓库根是 virtual workspace，成员在 `crates/` 下：

| crate | 内容 |
| --- | --- |
| `crates/relay-gateway` | 请求编排，实现 next 的 `runtime::ports::Gateway`：鉴权、限流、冻结、调用上游、边读边转发、结算。只依赖 next 的契约，没有 IO，执行器由调用方注入 |
| `crates/relay-http` | 上游 HTTP 调用，实现 next 的 `router::ports::Upstream` 与 `ByteStream`：原样 `POST` 请求体并按块读回响应，不整体缓冲 |
| `crates/relay-openai` | OpenAI chat completions 协议的纯逻辑，实现 next 的 `router::ports::Adapter` 和 `UsageMeter`。没有 IO |
| `crates/relay-server` | 可执行的网关服务（`relay-server`：加载配置、监听端口、`GET /healthz`、优雅退出），以及数据库迁移命令 `relay-migrate`（`relay-migrate <config>`）与独立抓价进程 `relay-pricing`（`relay-pricing <config>`）。IO 只在这个 crate |
| `crates/relay-admin` | 运营管理接口的 HTTP 契约：路径、请求与响应类型、错误码。不接路由 |
| `crates/relay-cli` | 运营管理最小 CLI：直接调管理接口开户（`open-account`）、充值（`credit`）、发 key（`issue-key`）、查余额与账本（`balance`、`ledger`）、上架/下架目录模型（`upsert-catalog`）、列出/结算/释放挂起冻结（`list-holds`、`settle-hold`、`release-hold`）与列出/确认/驳回待确认新价（`list-price-reviews`、`confirm-price-review`、`reject-price-review`），凭证从文件或环境变量读 |

`baseline/harness`、`baseline/tool` 是旧中转的行为基线，各自是独立的 workspace，不在根 workspace 里，说明见 `baseline/README.md`。

## relay-server
`relay-server <配置文件>` 启动。参数个数不对时向 stderr 打印用法，退出码 2。不读环境变量。配置是 TOML，`[server]` 里的 `listen = "127.0.0.1:8080"`，以及下面说的可选 `[admin]`。`listen` 必填，是套接字地址，允许端口 0。顶层、`[server]` 和 `[admin]` 都拒绝未知字段。缺字段、地址不合法或文件读不到时，进程把错误打到 stderr 并以非 0 退出。绑定成功后向 stdout 打印 `listening on <实际地址>`（端口 0 时是系统分配的端口）。`GET /healthz` 返回 200，`content-type: text/plain; charset=utf-8`，正文 `ok`。收到 Ctrl-C 或 SIGTERM 后不再接受新连接，处理完已在进行的请求，退出码 0。

运营管理接口鉴权：可选的 `[admin]` 里 `credential_sha256_file = "<路径>"` 引用一个文件，内容是运营凭证 SHA-256 的 64 位十六进制（大小写均可，首尾空白忽略），相对路径按配置文件所在目录解析。配置和进程里只有哈希，没有明文；`[admin]` 拒绝未知字段，不能内联凭证。路径是 `/admin` 或以 `/admin/` 开头的请求必须带 `Authorization: Bearer <运营凭证>`，服务端算 SHA-256 后用常量时间与配置的哈希比较。没带、格式不对、凭证错误、带的是客户 API key，或者没配 `[admin]`，都返回 401、`www-authenticate: Bearer`，正文 `{"code":"unauthorized"}`（`relay_admin::ErrorCode::Unauthorized`）。通过鉴权后，未配置 `[database]` 时进程走 `Bound::serve`（仅注册 `GET /healthz`），`/admin` 下没有处理器，返回 404；配置了 `[database]` 时进程走 `Bound::serve_chat_with_admin`，已注册 `POST /admin/v1/accounts`、`POST /admin/v1/accounts/customer-type`、`POST /admin/v1/accounts/customer-type/lookup`、`POST /admin/v1/credits`、`POST /admin/v1/keys`、`POST /admin/v1/keys/disable`、`POST /admin/v1/keys/revoke`、`POST /admin/v1/keys/limits`、`POST /admin/v1/holds`、`POST /admin/v1/holds/settle`、`POST /admin/v1/holds/release`、`POST /admin/v1/balances`、`POST /admin/v1/ledger`、`POST /admin/v1/catalog`、`POST /admin/v1/price-reviews`、`POST /admin/v1/price-reviews/confirm` 与 `POST /admin/v1/price-reviews/reject`，已注册路径之外的 `/admin` 路径通过鉴权后仍返回 404。服务不记录请求头，凭证和哈希都不进日志。哈希文件读不到或内容不合法时启动失败，错误里只有文件路径。生成哈希：`printf %s "$TOKEN" | sha256sum | cut -d' ' -f1 > admin.sha256`。

模型目录与多渠道配置：`relay_server::catalog::Routes` 包装 next 的 `Catalog`（通过 `Routes::new` 构造），`resolve` 按模型原文精确匹配，不做前缀、别名或大小写回退。可选的 `[database]`（`url` 与 `identity_url`，密钥库使用独立的 `_identity_sqlx_migrations` 迁移表）须与 `[upstream]`（超时参数及向后兼容字段）、非空 `[[channels]]`（每渠道 `channel`、`url`、`key`，按渠道路由上游地址与密钥）及 `[[models]]`（`id`、`max_output_tokens` 等；其中 `input_minor`/`cached_minor`/`output_minor` 仅保留配置字段兼容，运行时售价一律从数据库 `pricing` 表按请求时刻 `at` 读取，不再读取静态单价）成套配置（全部拒绝未知字段、`Debug` 脱敏、解析失败不回显值）。配置后进程依次执行 `billing::connect`、`identity::from_pool_with_customers`、`catalog::connect_pair`、`pricing::connect` 装配真实服务（`Listings`、`CustomerTypes`、`PostgresPrices` 与 `HttpUpstream::from_channels`）并注册 `POST /v1/chat/completions` 与 `GET /v1/models`；未配置 `[database]` 时仅暴露 `/healthz`。其中 `GET /v1/models` 须带客户 API key（`Authorization: Bearer`，缺少或无效返回 401 `unauthenticated`，身份或目录查询失败返回 503 `identity_unavailable`/`catalog_unavailable`），按 OpenAI 列表格式仅返回当前已上架模型（`object` 为 `list`，每项 `object` 为 `model`、`owned_by` 为 `burncloud`）。

升级说明（相对旧版单上游静态价配置为刻意破坏性变更）：升级已有 `[database]` 部署前必须完成三步——（1）在配置文件中补充非空 `[[channels]]`（否则启动在监听前按预期拒绝退出，不再回退 `default` 占位）；（2）在 `supply` 目录中为目标模型上架对应渠道及上游模型名（`Listings`）；（3）在 `pricing` 数据库售价表中写入各渠道生效中的 USD 售价快照（旧配置 `[[models]]` 中的静态单价不会自动迁移入库；无生效售价或 `input`/`output` 为 0 的渠道按 T-0045 规则拒绝，`cached_input` 允许为 0 并按 `input` 单价计费）。

计费装配：`relay_server::billing::connect` 连接 Postgres、执行 billing 的迁移，返回 billing 的 `PostgresWallet`，网关服务用它做冻结、结算、释放和开户入账。只收 USD；实际费用超过冻结额时仍按实际费用结算。若结算后可用余额低于 −5 USD，保留冻结并告警。仅计价溢出、金额超出 i64 范围或币种不匹配时按冻结额封顶并报告差额。运行 Postgres 测试前须设置 `DATABASE_URL`。

管理接口与密钥装配：`relay_server::identity::connect` / `from_pool` 执行 `identity-postgres` 迁移并用 `WalletAccounts` 查 `PostgresWallet`（USD）判定账户是否已开户；`Bound::serve_admin` 与数据库模式下的 `Bound::serve_chat_with_admin` 在同一运营鉴权中间件之后注册 `POST /admin/v1/accounts`、`POST /admin/v1/credits`、`POST /admin/v1/keys`，分别接到 `Funding` 与 `KeyLifecycle`。运营方还可以调用 `POST /admin/v1/keys/disable` 禁用、`POST /admin/v1/keys/revoke` 吊销密钥。请求和成功回执均为 `{"key_id":"<签发时返回的编号>"}`。不传密钥明文。操作后新请求将无法通过鉴权。重复停用返回 409，未知编号返回 404。通过 `AdminServices::with_wallet` / `with_wallet_log` 装配 `Wallet` 后，同时注册 `POST /admin/v1/holds`、`/admin/v1/holds/settle`、`/admin/v1/holds/release` 列出挂起冻结并带 `HoldId` 显式结算或释放（不做自动过期），每次 settle/release 输出一条不含凭证的结构化 JSON 日志；通过 `AdminServices::with_billing_queries` 启用 `POST /admin/v1/balances` 与 `POST /admin/v1/ledger`，通过 `AdminServices::with_catalog` 启用 `POST /admin/v1/catalog`，通过 `AdminServices::with_price_reviews` 启用 `POST /admin/v1/price-reviews`、`POST /admin/v1/price-reviews/confirm` 与 `POST /admin/v1/price-reviews/reject`（配置 `[database]` 时进程均会装配上述接口）。`Bound::serve` 保持不变。

数据库迁移命令：`relay-migrate <config>` 与 `relay-server` 共用同一份 TOML 配置文件，从中读取 `[database]`；参数为 `--help` 或 `-h` 时向 stdout 打印 `usage: relay-migrate <config>`。配置文件读不到、TOML 不合法、缺少 `[database]` 或数据库连接串为空白时，`relay-migrate` 失败。迁移按 `billing` → `identity` → `supply` → `pricing` 顺序执行，每个阶段向 stderr 写一条事件名为 `migration_stage` 的结构化 JSON 日志；随后幂等创建只插入决定表 `router_price_review_decisions` 及其触发器，重复执行无变化。单机 Compose 中对应 `migrate` 服务，步骤见 [`docs/deploy-single-host.md`](docs/deploy-single-host.md)。

独立抓价进程：`relay-pricing <config>` 从配置文件读取 `[database]` 与可选 `[pricing]`；参数为 `--help` 或 `-h` 时向 stdout 打印 `usage: relay-pricing <config>`。配置文件读不到、TOML 不合法、缺少 `[database]` 或数据库/抓价配置不合法时，`relay-pricing` 失败。启动后连接 pricing 数据库，按计划定时抓取官网价，并向 stderr 写结构化 JSON 日志；收到 Ctrl-C 或 SIGTERM 后停止抓价循环。单机 Compose 中对应 `relay-pricing` 服务，步骤见 [`docs/deploy-single-host.md`](docs/deploy-single-host.md)。

运营管理 CLI：`relay-cli` 直接调用管理接口，子命令为 `open-account`、`credit`、`issue-key`、`balance`、`ledger`、`upsert-catalog`、`list-holds`、`settle-hold`、`release-hold`、`list-price-reviews`、`confirm-price-review`、`reject-price-review`。选项只有 `--url` 与 `--token-file`：服务地址取自 `--url`，未提供时读环境变量 `RELAY_ADMIN_URL`；管理凭证取自 `--token-file`，未提供时读环境变量 `RELAY_ADMIN_TOKEN`，不从命令行明文传入。以 `-` 开头且不是 `--url` 或 `--token-file` 的参数按用法错误处理，`relay-cli` 没有 `--help`；用法错误或参数不合法时向 stderr 打印错误并以退出码 2 退出，成功时将响应写到 stdout。单机部署中的调用步骤见 [`docs/deploy-single-host.md`](docs/deploy-single-host.md)。

## relay-openai

`OpenAiChat::new` 接收允许的模型和各自的最大输出 token 数。模型名按原样精确匹配，区分大小写，不做前缀或别名回退。

`prepare` 对请求体：

- 拒绝显式写了非 `default` 的 `service_tier`、`n` 不等于 1、`modalities` 含非 `text`、带 `audio`、`prediction` 或 `web_search_options`、消息里有非文本的 content part、请求的最大输出超过模型上限、`max_completion_tokens` 和 `max_tokens` 同时出现。每种拒绝都有固定的错误码（`PrepareError::code`）。
- 冻结上限：输入取请求体字节数，缓存命中取 0，输出依次取 `max_completion_tokens`、`max_tokens`、模型的最大输出。
- 发给上游的请求体只改两处：一律写入 `"service_tier": "default"`（原来没有这个字段时加在对象末尾，已有则就地改值）；流式请求把 `stream_options.include_usage` 设为 `true`（原来没有 `stream_options` 时加在对象末尾）。对象的 key 顺序（含嵌套对象，例如工具参数和 `response_format` 的 `json_schema` properties）保持原请求的顺序，不按字母重排。超出 `u64`/`i64` 的整数按数字原文透传，不会变成浮点。科学计数法会写成 `serde_json` 的规范形式（例如 `1e2` 变成 `1e+2`）。重新序列化后是紧凑 JSON，空白和 Unicode 转义会按 `serde_json` 的规则重写，不是整份请求体逐字节原样复制。

`UsageMeter`：

- 流式按 SSE 行在字节层面跨块切分，`\n` 和 `\r\n` 都认，不做有损解码。`"usage": null` 跳过，出现两次非空 usage、`[DONE]` 之后还有数据、上游的 error 事件、响应里 `service_tier` 不是 `default`，都返回错误。读到 `data: [DONE]` 加空行后 `ended()` 为真。
- 非流式读完整个响应体后取顶层 `usage`，响应体是完整 JSON 时 `ended()` 为真。`feed` 只累积字节，`ended()` 每次调用都解析整个响应体，所以调用方只能在上游读完后调一次，`relay-gateway` 就是这样做的。
- 非流式响应体、流式 SSE 单行和单个事件 data 各有同一上限 `MAX_BUFFER_BYTES`（16 MiB）。超过时 `feed` 返回 `BufferLimitExceeded`，已缓冲的字节被丢弃，不会截断后再解析，之后的字节也不再累积。此时 `ended()` 为真，上游读完后按用量读不出处理。自建非流式成功响应也受此限制。
- 用量必须包含 `prompt_tokens`、`completion_tokens`、`total_tokens` 和两个明细对象。`prompt_tokens_details` 支持 `cached_tokens`、`audio_tokens`、`text_tokens`，`completion_tokens_details` 支持 `reasoning_tokens`、`audio_tokens`、`accepted_prediction_tokens`、`rejected_prediction_tokens`、`text_tokens`。明细对象可以为空，省略的明细计数按 0 处理。文本和推理计数可能重叠，不另行累加。
- 未知字段、计数不是 u64、总数与输入输出之和不符、缓存或输入文本数大于输入、推理或输出文本数大于输出、audio 或 prediction 不为 0，都返回错误。
- 换算：`input_tokens = prompt_tokens - cached_tokens`，`cached_input_tokens = cached_tokens`，`output_tokens = completion_tokens`。

### 断开后的文本用量估算

上游的合法用量优先。仅当下游响应接收端已关闭且上游没有返回用量时，才允许用 [o200k_base](crates/relay-openai/data/README.md) 补计。词表随程序编译，构建时核对原始 SHA-256。沿用请求时的卖价快照。客户端仍连接时不估算。无有效输出且上游异常中断时释放冻结。正常结束缺量且不能估算时挂起。

仅支持 `gpt-4o`、`gpt-4o-mini` 和代码中精确列出的日期版本。按每条消息的正文分别分词，消息内各 text 部分拼接。输出将完整 SSE 事件中唯一选项的文本按顺序拼接后分词，也可按完整非流式响应的唯一消息正文分词。缓存记零。角色名、协议字段、隐藏提示与不可见推理不参与估算。仅统计已收到的文本，分词计数可能与供应商账单不同。

未知模型、工具及复杂内容、重复字段、无效用量、协议错误、超出最大输出数均禁用回退。估算最多保留 1,024 条消息，输入和输出各 256 KiB，单个预分词片段最多 64 KiB。超过边界停用估算，继续接收实际用量。数据库 `relay_bpe_estimates` 按上游尝试标识记录估算来源及数量，不保存原文。估算记录本身不能触发恢复扣款，账务结果须核对实际结算分录。

IO 依赖由 `crates/relay-openai/bans.toml` 禁止，`cargo test` 会核对清单。

## relay-gateway

`RelayGateway::new` 接收一个实现 `Services` 的结构体，里面是 next 的各个端口（`ApiKeys`、`RateLimiter`、`Adapter`、`Upstream`、`Wallet`、`Clock`，以及 `runtime` 的 `Spawn`、`PriceSource`、`RequestIds`、`Report`）。本 crate 再导出这四个组装端口，定义以 next 为准：

- `Spawn`：执行后台任务和重试等待，`relay-server` 用 tokio 实现。
- `PriceSource`：每个请求取一次价格快照，冻结和结算用同一份。
- `RequestIds`：请求没带 `Idempotency-Key` 时生成 `RequestId`。带了就直接用，要求 1 到 255 个可见 ASCII 字符。
- `Report`：`UsageUnreadable`、`UsageUnreadableRatio`、`SettlementCapped`（附带差额 `Shortfall`）、`MeterFailed` 和存储故障。首期由实现方写结构化日志，本 crate 不写日志、不开外部通道。

`handle` 的顺序：认证，读 key 限额，有 `requests_per_minute` 才限流，确定 `RequestId`，`prepare`，取价格快照并按上限计价，冻结。冻结额不是 USD 或为 0 时拒绝，不冻结。key 的花费限额转成 `KeyCap`，`Daily`、`Monthly` 从 UTC 自然日、自然月起点算。

冻结成功后，「调用上游、读完、结算」整段交给 `Spawn`，字节经有界通道交给 `Reply::body`。结局只有一个：

- 读到用量（包括上游没正常结束但已经给了用量）：按同一份快照计价，用这笔 `HoldId` `settle`。可表示的实际金额按实结算。计价溢出或币种不符时沿用冻结额并报 `SettlementCapped`。
- 客户端断开、上游 2xx、没有返回用量且已有可核实的非空文本时，按下述离线 BPE 估算。记录失败、计价失败、币种不符或估算成本超过冻结额时挂起。估算结果不计入上游实测速率。
- 上游正常结束（`ByteStream` 读完且 `UsageMeter::ended` 为真）但读不出用量且不能估算：不结算也不释放，冻结挂起等对账，报 `UsageUnreadable`。
- 上游没正常结束且没有用量和可用估算、响应头之前失败、非 2xx：用这笔 `HoldId` `release`，不扣费。其中 meter 已在 `feed` 中报错过的，释放前记一条 `MeterFailed`。非 2xx 的响应体照常转发。

客户端丢弃 `Reply::body` 后停止转发，但继续读完上游并按上面的规则结算。`settle` 和 `release` 遇到存储失败按 `GatewayConfig::settle_attempts` 重试，用完仍失败就把冻结留给对账并报故障。重试时拿到 `AlreadySettled`（`settle`）或 `AlreadyReleased`（`release`）说明前一次其实已成功，按成功处理，不报故障。已经调过上游后不会因为内部错误去 `release`。`HoldMismatch` 和其它没有映射成 `Rejection` 的计费拒绝一样：报 `Stage::Settle` 或 `Stage::Release` 后返回，不扣费，也不改这笔冻结。

`hold` 成功时返回这一笔的 `HoldId`，之后的 `settle` 和 `release` 都带上它。`hold` 失败时没有令牌，不调用 `release`。存储错误先报 `Stage::Hold`，再向客户端返回 `GatewayError::Storage`，不调用上游。写入已经成功、只是确认丢了的冻结留给对账。

每个进入上游调用的请求，在结局确定时记一次已决：按用量结算、释放冻结、读不出用量而挂起，都算。只有正常结束但读不出用量、冻结保持挂起的那次同时记入读不出。`hold` 的存储错误发生在调用上游之前，不增加已决次数，也不记 `UsageUnreadable`。计数挂在 `RelayGateway` 上，从创建起累加，不按时间滑动，告警也不把计数清零。`GatewayConfig::unreadable_threshold` 默认是 `UnreadableThreshold::DEFAULT`：至少 100 次已决，且 `unreadable / decided` 大于等于 1/100。比较是 `unreadable * ratio_den >= decided * ratio_num`，两侧用 `u128`，不用浮点。`UnreadableThreshold::new` 在窗口为 0、分母为 0 或分子大于分母时返回错误。比例从低于阈值变成达到阈值时调用一次 `Report::usage_unreadable_ratio`，字段是 `decided`、`unreadable`、`window`、`ratio_num`、`ratio_den`、`at`。一直处于达到状态不重复调用；跌回阈值以下之后再次达到会再调用。边沿和计数在同一把锁里更新。

IO 依赖和 `relay-openai` 由 `crates/relay-gateway/bans.toml` 和清单测试禁止。

## relay-http

`relay-http` 实现 next 的 `Upstream` 与 `ByteStream`，支持 `http://` 与 `https://` 上游。每次 `Upstream::call` 把请求体原样 `POST` 到配置的上游地址，并保留该地址的路径与查询串；收到响应头后返回状态码与按块读取的响应体流，不整体缓冲响应体，也不做自动重试或渠道切换。默认超时为连接 10 秒、首字节 30 秒、响应体读空闲 30 秒，三项都必须大于 0。上游密钥发送时写入 `Authorization: Bearer <key>`。按渠道登记时，调用未登记的渠道返回 `UnknownChannel`。

## relay-admin

`relay-admin` 只定义运营管理接口的 HTTP 契约：路径、请求与响应类型、错误码；本 crate 不鉴权、不接路由、不写处理器。契约说明 `/admin/v1/` 下的路径认运营凭证、不认客户 API key，实际鉴权由 `relay-server` 完成。除上文 `relay-server` 已注册的管理接口外，契约里还定义了 `POST /admin/v1/usage`、`POST /admin/v1/ledger/export`、`POST /admin/v1/upstream-checks` 与 `POST /admin/v1/upstream-checks/lookup`；这四条路径未在 `relay-server` 中注册，通过鉴权后，已注册路径之外的 `/admin` 路径仍返回 404。

## 本地复现

需要 `rust-toolchain.toml` 里的 `1.100.0`（含 `clippy` 和 `rustfmt`）。在仓库根执行：

```bash
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings -W clippy::pedantic
PROPTEST_CASES=256 cargo test --locked --workspace --all-targets --all-features
cargo test --locked --workspace --doc
RUSTDOCFLAGS='-D warnings' cargo doc --locked --workspace --no-deps --all-features
cargo vet --locked
```

上述命令与 CI 只覆盖根 workspace（`crates/*`），不覆盖 `baseline/harness` 和 `baseline/tool`。`baseline/harness` 引用未入库的 `baseline/harness/old/common.rs`（由 `baseline-tool` 运行时复制），不在干净检出下单独执行 `cargo fmt --manifest-path baseline/harness/Cargo.toml --check`；检查规则见 `baseline/README.md`。

CI 调用 [burncloud/ci](https://github.com/burncloud/ci) 的共享工作流 `rust.yml@latest`。`.github/`、`supply-chain/`、`rust-toolchain.toml` 和各 `Cargo.toml` 的 `lints` 是受保护路径，改动需要管理员在 pull request 里 bypass。

## Docker

根 `Dockerfile` 多阶段构建并包含 `relay-server`、迁移命令 `relay-migrate`、独立抓价进程 `relay-pricing` 与运营管理 CLI `relay-cli`（`/usr/local/bin/relay-cli`），以非 root（`65532:65532`）运行，默认仍启动 `relay-server` 并读取镜像内 `/etc/relay-server/config.toml`（来自 `docker/config.toml`，仅监听 `0.0.0.0:8080`）。镜像不含密钥，完整配置（含数据库、上游密钥与可选 `[pricing]` 段）只在运行时挂载；`relay-server` 通过 `http://127.0.0.1:8080/healthz` 接受健康检查。以 `--entrypoint /usr/local/bin/relay-pricing` 运行（含 `--init` 或包装脚本启动）且容器内未运行 `relay-server` 时，`HEALTHCHECK` 遍历 `/proc/[0-9]*` 检查是否存在活跃的 `relay-pricing` 进程（`comm` 精确匹配、`/proc/<pid>/status` 状态为 `R`/`S`/`D` 而非僵尸 `Z`/暂停 `T`/死亡 `X`，且 `kill -0` 可达）；进程退出、僵死或被暂停时判定为不健康。**已知限制**：`relay-pricing` 与 `relay-server` 共用镜像且本身不暴露 HTTP 探针端口（也不在容器内写固定路径的心跳文件，以保持兼容 `--read-only` 只读根文件系统与多实例部署，且抓价间隔可配为默认 3600 秒等长周期），因此上述 `HEALTHCHECK` 仅反映抓价进程是否存活，无法探测单次抓价/写库是否成功或循环内部卡顿；业务层健康请通过 `relay-pricing` 输出到 stderr 的结构化 JSON 日志（如 `pricing_fetch_failed`、`pricing_confirmation_pending`、`pricing_sale_coefficient_reset`、`pricing_pending_deduped`、`pricing_price_updated`）监控，必要时可显式传 `--no-healthcheck` 或覆盖 `--health-cmd`。

```bash
docker build -t relay-server:local .
docker run --rm -p 8080:8080 relay-server:local
curl -i http://127.0.0.1:8080/healthz
docker run --rm --entrypoint /usr/local/bin/relay-migrate relay-server:local --help
docker run --rm --entrypoint /usr/local/bin/relay-pricing relay-server:local --help
docker run --rm -p 8080:8080 -v /path/to/config.toml:/etc/relay-server/config.toml:ro relay-server:local
```

单机 Docker Compose 编排见根目录 [`compose.yaml`](compose.yaml)，完整的单机部署步骤与已知限制见 [`docs/deploy-single-host.md`](docs/deploy-single-host.md)。

## 密钥限额

服务使用身份库执行滑动窗口限流。部署前请保留身份库、业务库及原有账户的对应关系。运行 `relay-migrate` 在身份库新增 `router_key_limits` 和 `router_key_admissions`。服务启动时也会执行同一幂等迁移。已有密钥尚未配置策略时不限制请求数或金额。禁止回退到没有限额检查的网关实例。

运营方通过 `POST /admin/v1/keys/limits` 提交完整策略。请求和成功回执结构相同。只使用密钥编号。下列示例使用虚构的测试额度。

```json
{
  "account": "alpha",
  "key_id": "<密钥编号>",
  "requests_per_minute": 3,
  "spend": {
    "period": "daily",
    "amount": {"currency": "USD", "minor_units": 1000000000}
  }
}
```

- 两项限制都要写。某项为 `null` 则撤销该项限制。数值 0 表示不允许对应请求或支出。仅接受 USD 整数纳单位，金额上限为 9223372036854775807。
- 每个策略版本随提交时间追加。账户和编号不匹配返回 404，已停用返回 409。新的鉴权请求读取最新提交的策略。限额变更不追溯已准入的请求。
- 每分钟限流只统计配置 RPM 时放行的聊天请求。相同密钥在同一毫秒可放行多次。窗口排除恰好 60 秒前的记录，达到上限即返回 429。并发请求按密钥行锁串行化，保留乱序或回拨后落在未来的已记录次数。下一次限流时清理该密钥过期的时间桶。重新启用 RPM 不重置仍有效的时间桶。
- 每把密钥同时支持一项消费上限。可选 `daily`（UTC 自然日）、`monthly`（UTC 自然月）或 `lifetime`（累计）。钱包在持有余额行锁时检查已结算、在途冻结和本次拟冻结费用。超过上限的请求返回 402，不会调用上游。实际结算费用仍按原有规则入账。
- 服务启动时通过 `ChatServices::with_postgres_limits` 绑定相同策略源和限流器。单独使用 `ChatServices::new` 与旧身份依赖组合时不会启用本适配器。

## 账户客户类型

数据库模式下，运营方可使用管理凭证读写已开通 USD 钱包的账户偏好。嵌入服务通过 `AdminServices::with_customer_types` 装配与聊天服务同库的 `PostgresKeys`。客户 API key 无权使用这两个接口。

- 调用 `POST /admin/v1/accounts/customer-type/lookup`，提交 `{"account":"<账户编号>"}` 查询配置。未设置时返回 `stable`。
- 调用 `POST /admin/v1/accounts/customer-type`，提交 `{"account":"<账户编号>","customer_type":"quality"}` 设置客户类型。允许的值为 `cheapest`（便宜优先）、`stable`（稳定优先）和 `quality`（质量优先）。
- 两个接口成功时都返回账户编号和客户类型。未开户返回 404。存储故障返回 500。账户下所有密钥共用该设置。已经选定渠道和计价依据的请求保留原客户类型。

## 数据库网关的准入、增量协议和事件目录

公开聊天入口额外校验消息角色、文本、流式选项、温度、采样和惩罚范围。未知控制字段在冻结前拒绝。独立适配器的透传规则不授予 HTTP 入口额外能力。

渠道的 `text_protocol` 使用 `claude-sse-v1`、`gemini-sse-v1`、`deepseek-sse-v1`、`glm-sse-v1`、`qwen-sse-v1` 或 `compatible-sse-v1` 时，同时支持原非流式文本和严格的单候选增量协议。设置版本根地址、密钥文件和一对一模型映射。仅向已验证匹配该格式的渠道启用。每个事件使用单行 JSON，终止和用量均通过检查后再给出完成帧。限额 16 MiB。Claude 可转译返回的工具参数增量，不执行工具。旧协议名仍限非流式。这里的版本指本地解析规则，未认证商业服务。

同一账户加原请求号排他准入。若冻结提交时客户端离线，网关沿用钱包的事务锁，重新核对账户、请求、密钥编号、金额和派发记录。确认未派发的已提交冻结按原令牌持久化补偿。未决期间保留准入计数。停机日志 `gateway_drain` 的交接及未持久化数量针对尚在内存的待补结项。查询异常返回空值并使进程异常退出。未确认用量的原冻结仍在管理接口中单独核实。

在 Unix 环境将 `BURN_CLOUD_ROUTER_OUTBOX` 设为预先创建的、受信的绝对路径目录，权限须为 0700。默认关闭。选定的计费、冻结、上游故障按内容摘要写入 0600 的 JSONL 文件。数据和目录同步成功后才生成回执。需要受信消费进程按实际尝试记录关联、去重和送达。回执只证明本地落盘。启用后放入 `SEALED` 文件将拒绝后续写入。写入失败或超时不返回成功回执，并使正常退出失败。普通日志队列溢出时，日志线程恢复输出后报告累计丢弃数。

## 自建模型授权

在受保护的渠道配置中为每个自建公共模型 ID 指定一个本机渠道和一个加载别名。沿用 `key_file` 轮换和启动时的回环就绪检查。以下配置仅显示渠道段，身份和文件名均为示例。

```toml
[[channels]]
channel = "local-1"
url = "http://127.0.0.1:9001/v1/chat/completions"
key_file = "local.key"
local_engine = true
models = { pilot = "loaded" }
[channels.local_identity]
node = "node-1"
gpu = "gpu-7"
region = "us-west"
sha256 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
revision = 2
```

启动会在 `relay_local_grants` 保留公共 ID。即使重启时移除渠道，也不能用同名第三方渠道继续服务。保留记录应一直存在，撤销时置 `revoked=true`。首次部署后，旧的本机渠道也须补齐身份与授权才能接单。

受信的审批方须独立核实部署身份与地域，在 `relay_local_grants.binding` 写入 JSON 对象。字段为 `model`、`alias`、`channel`、`endpoint`、`key_ref`、`identity`，分别取公共 ID、加载别名、渠道 ID、完整 URL、密钥文件名、上例的身份对象。模型或部署变更时递增 `revision`。密钥明文不得写入绑定。路由器核对配置与审批记录，无法独立证明实际 GPU 和物理位置。

获准客户须在 `relay_local_customers` 有匹配的 `model`、`account` 和 `revision`。两表都要设置有效的未来截止时间 `expires_at` 和 `revoked=false`。已上架且已定价的自建模型仅对获准客户可见。未获准客户请求有效自建模型返回 403。缺少有效绑定时返回 503。每次发送前在同一事务中复核授权并把绑定快照写入 `relay_attempts.local_binding`。

### 实算回执、心跳与故障隔离

Router 在启动探测后登记当前租约和完整配置的 SHA-256。受信核验方须独立核实本机 GPU、模型、部署和实际推理结果。只有该核验方可写入已归档实算回执的非零 UUID。不得将客户端提供的 UUID 或单纯的存活探测当成实算证据。示例参数依次为公共模型、核验时的完整绑定、租约应用名和实算回执号。

```sql
UPDATE relay_local_grants SET probe_id=$4::uuid, heartbeat_at=clock_timestamp()
WHERE model=$1 AND binding=$2::jsonb AND registered_by=$3 AND NOT revoked
  AND expires_at>clock_timestamp() AND probe_id IS NULL RETURNING probe_id;
```

核验方每次确认本机心跳后，用相同四个条件参数执行下列语句。两次有效心跳须间隔小于 30 秒。两条语句均须核对返回的回执号，零行或空值表示未获准。

```sql
UPDATE relay_local_grants SET heartbeat_at=clock_timestamp()
WHERE model=$1 AND binding=$2::jsonb AND registered_by=$3 AND probe_id=$4::uuid
RETURNING probe_id;
```

心跳失效、授权撤销、绑定或租约换代、上游 5xx 和连接故障均停止后续派单。恢复须有新实算回执。429 只记录限流。目录和派单复核 `relay_local_ready`，每次派单保存当时的回执号。迟到故障不能隔离新回执。只追加表 `relay_local_probes` 保存回执关联，`relay_local_alerts` 保存故障类型、时间、回执号、可用的追踪号及是否执行隔离。外部告警投递与签收由受控监控系统对接，本服务不发送通知。

设置测试库 `DATABASE_URL` 后运行 `cargo test --locked -p relay-server --test server local::`。集成测试只连接回环模拟服务。

## 自建模型的冻结与结算

沿用现有账户余额、密钥预算和并发准入检查。自建请求结算前须有完整且可核实的用量。输入和输出各自须为正整数，不能超过对应授权上限。第一版不接受缓存计数、估算用量和超过冻结金额的报价。第三方渠道沿用原规则。

- 网关在确认交付前发现平台断流、客户断开或协议失败时，释放冻结。
- 交付结束后发现用量缺失、冲突或越界时，挂起冻结并报告异常。自建渠道不向第三方查询用量。
- 自建计量凭据、用量和待结算记录在一个事务中写入。写入失败时，禁止通过内存队列按该次失败记录补扣。未能确认用量的冻结由现有扫描器按 24 小时规则释放。

此处的交付边界是网关确认计量并交接响应，无法证明下游应用已读取最后一个字节。测试使用回环服务和独立测试账本。

### 自建 JSON 交付和待核处置

自建非流式请求必须等到计量核验、费用凭据写入和内部响应正常结束后才能发送 HTTP 200。核验冲突或确认交付失败返回 HTTP 502，错误码为 `local_delivery_unverified`，不包含推理内容。SSE 继续流式交付。失败时不发成功终帧。经控制台入口提交的请求可凭 `X-Request-ID` 查询 `GET /v1/requests/{id}`，未决请求不要换键重试。

按账户和原请求号查询 `relay_local_review_events`。记录包括原派发 trace、冻结额、币种、冻结截止时间、数据库执行身份及操作时间。首次挂起写入 `pending_review`，恢复租约或重复挂起不会延长窗口。仅当原派发的计量回执在截止前通过检查，才写入 `verified` 并按确认金额结算。管理端手填金额不能替代计量。结算或释放与终态审计同事务提交，审计失败时保留冻结并告警。

自建待核冻结在创建满 24 小时后的首次扫描进入释放流程。处理中的请求、已有有效计量回执的请求不会按超期释放。释放后禁止补扣。扫描间隔、数据库不可用等因素可能推迟实际处置。控制台的待核提醒从提交与冻结中较早的时间起算。

### 第一版自建模型的双级限额

自建文本模型在原有授权和有效报价之外，还要求提供账户及密钥限额。未配置时，密钥看不到该模型，请求也不能发给设备。只在隔离的试点账户配置。配置账户限额后，该账户的所有 USD 推理冻结都会纳入同一预算，包含使用其他渠道的请求。旧的身份限额继续独立检查。

| relay_prepaid_limits 中的列 | 含义 |
| --- | --- |
| account | 已授权的客户账户 |
| scope_key | 空字符串为账户总额，星号为每把密钥的默认值。具体密钥 ID 覆盖该密钥的默认值，仍要满足账户总额。不得写密钥明文 |
| budget_24h | 过去 24 小时的实扣加全部未结冻结，单位为纳美元。0 表示暂停新的正金额请求 |
| rpm | 过去 60 秒内已获冻结的请求数上限。已准入后又释放的请求仍计入速率 |
| concurrency | 尚未结算或释放的冻结数量上限，包含待核，可能比运行中的推理数更大 |
| max_output | 最大输出 Token 数。与上架目录、网关配置、账户和密钥上限取最小值 |

冻结与限额检查使用同一钱包事务和余额行锁。准入记录保存两份策略快照、冻结标识、时间和输出上限。预算不足返回 402，并发或速率超限返回 429。拒绝时不保存此次冻结、限流计数或账务分录。派单还须匹配已登记的冻结标识和输出上限。

自建请求可以省略最大输出量。网关将生效上限以 `max_tokens` 发给本机。显式请求量超过上限时返回 400。客户只可传 `max_tokens` 或 `max_completion_tokens` 其中一个。第三方请求保留原有参数规则。输入预冻结继续使用原始请求字节数作保护上界。是否覆盖实际模板必须独立复核，不可将字节数用作实际 Token 结算。

以空的隔离试点库运行 `cargo test --locked -p relay-server --lib t05_prepaid` 及 `cargo test --locked -p relay-server --test server local::`。新账户应先写入两级策略，再开放模型授权。退出试点时先停单、排空并核对未决冻结与账本，保留准入历史。
