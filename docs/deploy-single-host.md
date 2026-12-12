# 单机 Compose 部署说明

本文档说明如何通过根目录 [compose.yaml](../compose.yaml) 在单台机器上拉起 `postgres`、一次性迁移 `migrate`（`relay-migrate`）、网关服务 `relay-server` 与定时抓价进程 `relay-pricing`（同一镜像已包含 `/usr/local/bin/relay-cli`）。本编排不包含反向代理、HTTPS 与证书，`relay-server` 默认仅监听宿主机 `127.0.0.1:8080`。

## 当前已知限制

当前单机编排与说明尚未完成实机验证，`main` 存在以下限制（`relay-http` 现已通过 `rustls` 支持 `https://` 与 `http://` 上游，目录上架与余额/账本核对均已接入 `relay-cli`）：

- **尚未在 Docker 环境实测**：编写本说明的本机未安装 Docker，`docker compose config` 与实际容器拉起尚未在本机验证。

## 1. 前置条件

- 一台 Linux 主机，已安装 Docker Engine 与 Docker Compose v2（`docker compose`）。
- 已检出本仓库代码。
- （可选）镜像已包含 `/usr/local/bin/relay-cli`，干净服务器无需 Rust 工具链；仅当希望在宿主机本地编译运行 `relay-cli` 时，才需安装与 `rust-toolchain.toml` 一致的 Rust `1.100.0` 工具链。

## 2. 准备配置与密钥

所有真实密钥只放在宿主机文件中（已加入 `.gitignore` 与 `.dockerignore`），不进镜像、不进仓库。**务必在执行 `docker compose up` 前先创建以下文件**，避免 Docker 自动建出同名空目录。

1. 准备数据库环境变量文件 `.env`（建议用 `openssl rand -hex 24` 生成无 URL 特殊字符的强口令）：

```bash
cp .env.example .env
# 编辑 .env，将 POSTGRES_PASSWORD 改为强口令
chmod 0600 .env
```

`.env.example` 含 `POSTGRES_USER=relay` 和 `POSTGRES_DB=relay`，`compose.yaml` 的 `postgres` 使用 `${POSTGRES_USER:-relay}` 和 `${POSTGRES_DB:-relay}`，未设置时数据库用户和库名都是 `relay`。`docker/config.example.toml` 的 `[database].url` 与 `identity_url` 使用用户 `relay`、库名 `relay`；按第 2 节第 3 步的一致性要求，如果修改了 `POSTGRES_USER` 或 `POSTGRES_DB`，这两条连接串里的账号或库名也要改成同一个值。

与上述两项不同，`compose.yaml` 的 `postgres` 使用 `POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}`，没有 `:-` 默认值；`.env.example` 里这一项是占位值 `REPLACE_WITH_STRONG_POSTGRES_PASSWORD`，需要改成真实强口令。

2. 生成运营管理凭证及 SHA-256 哈希（仅哈希挂载进 `relay-server`，宿主机上的 `docker/admin.token` 保持 `0600`；若通过第 4 节的 `docker compose run -e RELAY_ADMIN_TOKEN` 调用镜像内 `relay-cli`，明文会进入这一次 CLI 容器的环境，容器删除前能访问 Docker API 的人可通过 `docker inspect` 看到；在宿主机直接用 `relay-cli --token-file` 则不会把明文放进容器环境；格式参考 `docker/admin.sha256.example`）：

```bash
openssl rand -hex 32 > docker/admin.token
chmod 0600 docker/admin.token
tr -d '\r\n' < docker/admin.token | sha256sum | cut -d' ' -f1 > docker/admin.sha256
```

3. 准备服务配置文件 `docker/config.local.toml`：

```bash
cp docker/config.example.toml docker/config.local.toml
# 编辑 docker/config.local.toml：
# - [database].url 与 identity_url 中的账号/密码/库名须与 .env 一致
# - identity_url 保留 ?options=-c%20search_path%3Didentity，与 billing 隔离 _sqlx_migrations
# - [upstream] 与 [[channels]] 的 url 支持 https:// 与 http://，并填入真实密钥
```

4. 调整挂载文件权限（镜像以非 root `65532:65532` 运行，容器内需具备只读权限）：

```bash
sudo chown 0:65532 docker/config.local.toml docker/admin.sha256
sudo chmod 0440 docker/config.local.toml docker/admin.sha256
```

## 3. 校验与启动顺序

```bash
docker compose config
docker compose up -d --build
```

Compose 通过 `depends_on` 固定启动顺序：

1. `postgres`：使用持久卷 `pgdata`，首次初始化空数据卷时自动执行 `docker/init-identity.sql` 创建 `identity` schema，并通过 `pg_isready` 健康检查（若复用已有旧数据卷，需自行确认 `identity` schema 已存在）。
2. `migrate`：等待 `postgres` 健康后执行 `relay-migrate /etc/relay-server/config.toml`，按 `billing` → `identity` → `supply` → `pricing` 顺序完成迁移并退出 `0`。
3. `relay-server` 与 `relay-pricing`：均等待 `migrate` 成功退出后启动。

重启策略：`compose.yaml` 中 `postgres`、`relay-server` 和 `relay-pricing` 的 `restart` 为 `unless-stopped`（除非被手动停止，否则会重启）；`migrate` 的 `restart` 为 `"no"`，迁移进程退出后不会按重启策略再拉起。停止并移除容器见第 8 节。

只读根文件系统与配置挂载：`compose.yaml` 中 `migrate`、`relay-server` 和 `relay-pricing` 均设置了 `read_only: true`，这三个容器的根文件系统是只读的；`postgres` 未设置 `read_only`。与容器根文件系统只读独立，这三个服务还从宿主机以只读方式（`:ro`）挂载配置：三者都将 `./docker/config.local.toml` 挂载到 `/etc/relay-server/config.toml`，`relay-server` 另外将 `./docker/admin.sha256` 以只读方式挂载到 `/etc/relay-server/admin.sha256`（宿主机挂载文件权限见第 2 节第 4 步）。

健康检查：`migrate`、`relay-server` 和 `relay-pricing` 共用镜像 `relay-server:local`，`Dockerfile` 为该镜像定义了 `HEALTHCHECK`。`compose.yaml` 中 `migrate` 设置了 `healthcheck.disable: true`，因此不会沿用镜像自带的健康检查；`compose.yaml` 未对 `relay-server` 和 `relay-pricing` 关闭健康检查，`postgres` 则使用自己的 `pg_isready` 健康检查（见上文启动顺序）。

镜像来源：`compose.yaml` 中 `postgres` 使用 `postgres:17-alpine` 镜像；其余三个服务共用的 `relay-server:local` 镜像由根目录 `Dockerfile` 构建。

`postgres` 健康检查参数：`compose.yaml` 中 `postgres` 的健康检查命令为 `pg_isready -h 127.0.0.1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"`，参数为 `interval` `5s`、`timeout` `3s`、`retries` `12`、`start_period` `5s`。

`postgres` 卷挂载：`compose.yaml` 中 `postgres` 将宿主机 `./docker/init-identity.sql` 以只读方式（`:ro`）挂载到容器内 `/docker-entrypoint-initdb.d/01-init-identity.sql`，并将命名卷 `pgdata` 挂载到 `/var/lib/postgresql/data`。

镜像健康检查参数：根目录 `Dockerfile` 为 `relay-server:local` 定义的 `HEALTHCHECK` 参数为 `--interval=30s`、`--timeout=3s`、`--start-period=5s`、`--retries=3`。`compose.yaml` 未覆盖 `relay-server` 和 `relay-pricing` 的健康检查，因此这两个服务沿用镜像中的这些参数；`migrate` 设置了 `healthcheck.disable: true`，不使用它们。

镜像健康检查的判定：`HEALTHCHECK` 命令遍历 `/proc` 下的进程。进程名（`comm`）为 `relay-server` 时，记为发现网关进程；进程名为 `relay-pricing`、其 `/proc/<pid>/status` 的 `State` 为 `R`、`S` 或 `D`，且 `kill -0` 能确认该进程仍在时，记为发现仍在运行的抓价进程。未发现 `relay-server` 进程且发现仍在运行的 `relay-pricing` 进程时（即容器里跑的是抓价进程而不是网关进程），健康检查直接成功退出；其他情况用 `curl -sS --noproxy '*' --max-time 2` 请求 `http://127.0.0.1:8080/healthz`，并把状态码接在响应后面，只有 `curl` 成功退出（退出码为 `0`）且输出恰好为 `ok:200` 才成功，否则失败。若 `curl` 退出码非 `0`，即使输出为 `ok:200`，健康检查仍然失败。

镜像内可执行文件：根目录 `Dockerfile` 将 `relay-server`、`relay-migrate`、`relay-pricing` 和 `relay-cli` 四个可执行文件复制到镜像内的 `/usr/local/bin/`。

镜像内默认配置：根目录 `Dockerfile` 将 `docker/config.toml` 复制到镜像内的 `/etc/relay-server/config.toml`，该文件仅包含 `[server]` 段的 `listen = "0.0.0.0:8080"`。`compose.yaml` 中 `migrate`、`relay-server` 和 `relay-pricing` 均将宿主机 `./docker/config.local.toml` 以只读方式挂载到 `/etc/relay-server/config.toml`，因此这三个服务实际读取的是宿主机上的 `docker/config.local.toml`，而不是镜像内的 `docker/config.toml`。

各服务入口程序：根目录 `Dockerfile` 的 `ENTRYPOINT` 为 `["/usr/local/bin/relay-server"]`、`CMD` 为 `["/etc/relay-server/config.toml"]`。`compose.yaml` 中 `relay-server` 未改写 `entrypoint`，沿用镜像默认入口；`migrate` 将 `entrypoint` 设为 `["/usr/local/bin/relay-migrate"]`，`relay-pricing` 将 `entrypoint` 设为 `["/usr/local/bin/relay-pricing"]`，两者的 `command` 均为 `["/etc/relay-server/config.toml"]`。

基础镜像：根目录 `Dockerfile` 为两段构建，构建段使用 `FROM rust:1.100.0-bookworm AS builder`，运行段使用 `FROM debian:bookworm-slim AS runtime`；运行段带 `--no-install-recommends` 安装 `ca-certificates` 和 `curl`。

镜像声明端口：根目录 `Dockerfile` 声明了 `EXPOSE 8080`，标明镜像监听容器内的 `8080` 端口；这仅是镜像声明，不改变 `compose.yaml` 将宿主机端口映射为 `127.0.0.1:${RELAY_PORT:-8080}:8080` 的配置。

镜像内文件属主与权限：根目录 `Dockerfile` 将 `relay-server`、`relay-migrate`、`relay-pricing` 和 `relay-cli` 四个可执行文件以 `--chown=0:65532` 复制到 `/usr/local/bin/`，权限设为 `0555`；将 `docker/config.toml` 以 `--chown=0:65532` 复制到 `/etc/relay-server/config.toml`，权限设为 `0440`；运行段用 `install -d -o 0 -g 65532 -m 0550` 创建目录 `/etc/relay-server`。

镜像构建步骤：根目录 `Dockerfile` 构建段的工作目录为 `/src`，先复制 `rust-toolchain.toml`、`Cargo.toml`、`Cargo.lock`，再复制 `crates`，随后执行 `cargo build --locked --release -p relay-server` 和 `cargo build --locked --release -p relay-cli`。

镜像内系统用户：根目录 `Dockerfile` 运行段用 `groupadd --system --gid 65532 relay` 创建系统组 `relay`，并用 `useradd --system --uid 65532 --gid 65532 --no-create-home --no-log-init --home-dir /nonexistent --shell /usr/sbin/nologin relay` 创建系统用户 `relay`。

镜像安装软件包后的清理：根目录 `Dockerfile` 运行段先执行 `apt-get update`，再以 `DEBIAN_FRONTEND=noninteractive` 带 `--no-install-recommends` 安装 `ca-certificates` 和 `curl`，安装后执行 `rm -rf /var/lib/apt/lists/*` 删除 apt 列表缓存。

构建上下文的排除规则：`compose.yaml` 中共用镜像的构建上下文为 `.`，构建文件为根目录 `Dockerfile`。根目录 `.dockerignore` 排除 `.git`、`.github`、`target/`、测试目录 `crates/*/tests/`、Markdown 文件，以及 `.env`、证书和私钥类文件；它排除 `*.toml`，但用 `!Cargo.toml` 和 `!rust-toolchain.toml` 放行这两个文件；它排除 `docker/*`，但用 `!docker/config.toml` 放行镜像内默认配置 `docker/config.toml`，因此 `docker/config.local.toml` 和 `docker/admin.sha256` 不进入构建上下文。

镜像的运行身份：根目录 `Dockerfile` 在声明端口（`EXPOSE 8080`）之后、健康检查（`HEALTHCHECK`）之前设置 `USER 65532:65532`，之后的进程以用户 ID `65532`、组 ID `65532` 运行，对应运行段创建的系统用户和系统组 `relay`。

基础检查与重复迁移验证：

```bash
docker compose ps
curl -i http://127.0.0.1:8080/healthz
docker compose logs --tail=20 relay-pricing
# 重复执行迁移应输出 4 段 migration_stage 日志并退出 0，表结构无变化
docker compose run --rm migrate
```

宿主机监听端口说明：`.env.example` 含 `RELAY_PORT=8080`，`compose.yaml` 的 `relay-server` 将宿主机端口映射为 `127.0.0.1:${RELAY_PORT:-8080}:8080`（容器内仍是 `8080`）；未设置 `RELAY_PORT` 时宿主机端口为 `8080`，设置后使用该端口。本文从宿主机访问的示例使用 `http://127.0.0.1:8080`，如修改了 `RELAY_PORT`，这些宿主机地址里的端口也要改成同一个值；通过 Compose 网络在容器内调用 `relay-cli` 时，地址仍是 `http://relay-server:8080`，不受宿主机 `RELAY_PORT` 影响。

## 4. 使用现有 CLI 开户、充值、发 key

单机镜像已内置 `/usr/local/bin/relay-cli`，可直接通过 `docker compose run` 在同一 Compose 网络内调用（默认不发布端口，不会与正在运行的 `relay-server` 冲突；宿主机 `docker/admin.token` 保持 `0600`，用 `docker compose run -e RELAY_ADMIN_TOKEN` 时明文不进入命令行参数，但会进入这一次 CLI 容器的环境，容器删除前能访问 Docker API 的人可用 `docker inspect` 看到；金额 `minor_units` 为 `10^-9` 纳单位，`1 USD = 1_000_000_000`）：

```bash
export RELAY_ADMIN_TOKEN="$(tr -d '\r\n' < docker/admin.token)"

# 开户（当前仅支持 USD）
docker compose run --rm --no-deps -e RELAY_ADMIN_TOKEN \
  --entrypoint /usr/local/bin/relay-cli relay-server \
  --url http://relay-server:8080 open-account alice USD

# 充值（例：10 USD = 10000000000 纳单位，credit_id 幂等）
docker compose run --rm --no-deps -e RELAY_ADMIN_TOKEN \
  --entrypoint /usr/local/bin/relay-cli relay-server \
  --url http://relay-server:8080 credit alice dep-001 USD 10000000000

# 发 key（响应里的 plaintext 仅展示一次）
docker compose run --rm --no-deps -e RELAY_ADMIN_TOKEN \
  --entrypoint /usr/local/bin/relay-cli relay-server \
  --url http://relay-server:8080 issue-key alice

unset RELAY_ADMIN_TOKEN
```

备选：如果宿主机已安装 Rust 工具链，也可在宿主机自行编译并直接用 `relay-cli --token-file` 调用宿主机 `127.0.0.1:8080`，这样不会把明文放进容器环境（`relay-cli` 同样支持 `RELAY_ADMIN_URL`、`RELAY_ADMIN_TOKEN`，不支持 `--token` 命令行参数）：

```bash
cargo build --locked --release -p relay-cli
./target/release/relay-cli --url http://127.0.0.1:8080 --token-file docker/admin.token \
  open-account alice USD
```

## 5. 上架模型、调用 `/v1` 接口与核对扣费

配置可连通的 `https://` 或 `http://` 上游后，完整调用还需满足：

1. 通过 `relay-cli` 上架目标模型（并与 `relay-pricing` 写入的 `selling_price_versions` 渠道及模型名一致；下架同一模型时可将 `listed` 改为 `delisted`，同样支持在宿主机直接用 `--url http://127.0.0.1:8080 --token-file docker/admin.token` 调用）：

```bash
export RELAY_ADMIN_TOKEN="$(tr -d '\r\n' < docker/admin.token)"

docker compose run --rm --no-deps -e RELAY_ADMIN_TOKEN \
  --entrypoint /usr/local/bin/relay-cli relay-server \
  --url http://relay-server:8080 upsert-catalog gpt-4o-mini qiniu listed 16384

unset RELAY_ADMIN_TOKEN
```

2. 用 `issue-key` 返回的明文 key 调用 `POST /v1/chat/completions`：

```bash
curl -sS -X POST http://127.0.0.1:8080/v1/chat/completions \
  -H "Authorization: Bearer <CUSTOMER_API_KEY>" \
  -H "Content-Type: application/json" \
  -d '{"model":"gpt-4o-mini","max_tokens":64,"messages":[{"role":"user","content":"hi"}]}'
```

也可以用同一把客户 API key 调用 `GET /v1/models` 查看当前已上架模型。该接口须带客户 API key（`Authorization: Bearer <CUSTOMER_API_KEY>`），缺少或无效返回 401，错误码 `unauthenticated`；身份查询失败返回 503，错误码 `identity_unavailable`；目录查询失败返回 503，错误码 `catalog_unavailable`。成功时按 OpenAI 列表格式返回：顶层 `object` 为 `list`，`data` 里每项 `object` 为 `model`、`owned_by` 为 `burncloud`，只返回当前已上架的模型。未配置 `[database]` 时进程只注册 `GET /healthz`，没有 `GET /v1/models`；单机 Compose 会配置数据库，按本文启动服务后即可调用：

```bash
curl -sS http://127.0.0.1:8080/v1/models -H "Authorization: Bearer <CUSTOMER_API_KEY>"
```

3. 通过 `relay-cli` 核对余额与账本扣费分录（同样支持在宿主机直接用 `--url http://127.0.0.1:8080 --token-file docker/admin.token` 调用，`ledger` 可按需追加 `<since_ms> <until_ms>` 限定时间范围；`relay-cli` 读取的响应（含 HTTP 头）超过 1 MiB 会失败且不输出分录，账本很大时用 `<since_ms> <until_ms>` 缩小范围）：

```bash
export RELAY_ADMIN_TOKEN="$(tr -d '\r\n' < docker/admin.token)"

# 查可用余额
docker compose run --rm --no-deps -e RELAY_ADMIN_TOKEN \
  --entrypoint /usr/local/bin/relay-cli relay-server \
  --url http://relay-server:8080 balance alice USD

# 查账本分录（含入账、冻结与结算分录）
docker compose run --rm --no-deps -e RELAY_ADMIN_TOKEN \
  --entrypoint /usr/local/bin/relay-cli relay-server \
  --url http://relay-server:8080 ledger alice

unset RELAY_ADMIN_TOKEN
```

## 6. 审核待确认新价

当 `relay-pricing` 抓到的新价被拦截并进入待确认队列时，可通过镜像内的 `/usr/local/bin/relay-cli` 列出待确认记录，再按 `list-price-reviews` 输出里的 `<id>` 确认或驳回对应条目（若宿主机已安装 Rust 工具链，也可先执行 `cargo build --locked --release -p relay-cli`，再用 `./target/release/relay-cli --url http://127.0.0.1:8080 --token-file docker/admin.token` 调用，避免把明文放进一次性容器环境）：

```bash
export RELAY_ADMIN_TOKEN="$(tr -d '\r\n' < docker/admin.token)"

# 列出当前待确认新价，获取待处理条目的 <id>
docker compose run --rm --no-deps -e RELAY_ADMIN_TOKEN \
  --entrypoint /usr/local/bin/relay-cli relay-server \
  --url http://relay-server:8080 list-price-reviews

# 确认一条待确认新价（将 <id> 替换为 list-price-reviews 输出中的实际标识）
docker compose run --rm --no-deps -e RELAY_ADMIN_TOKEN \
  --entrypoint /usr/local/bin/relay-cli relay-server \
  --url http://relay-server:8080 confirm-price-review <id>

# 驳回一条待确认新价（将 <id> 替换为 list-price-reviews 输出中的实际标识）
docker compose run --rm --no-deps -e RELAY_ADMIN_TOKEN \
  --entrypoint /usr/local/bin/relay-cli relay-server \
  --url http://relay-server:8080 reject-price-review <id>

unset RELAY_ADMIN_TOKEN
```

## 7. 处理挂起冻结

当请求因用量无法读取或自动结算/释放未完成而留有挂起冻结时，可通过镜像内的 `/usr/local/bin/relay-cli` 列出冻结，再按 `list-holds` 输出里的 `<hold_id>` 显式结算或释放对应冻结（`settle-hold` 需要 `<hold_id>`、币种 `USD` 或 `CNY` 及 `<minor_units>`，`release-hold` 需要 `<hold_id>`；如宿主机已安装 Rust 工具链，也可先执行 `cargo build --locked --release -p relay-cli`，再用 `./target/release/relay-cli --url http://127.0.0.1:8080 --token-file docker/admin.token` 调用，避免把明文放进一次性容器环境）：

```bash
export RELAY_ADMIN_TOKEN="$(tr -d '\r\n' < docker/admin.token)"

# 列出当前冻结，获取待处理条目的 <hold_id>
docker compose run --rm --no-deps -e RELAY_ADMIN_TOKEN \
  --entrypoint /usr/local/bin/relay-cli relay-server \
  --url http://relay-server:8080 list-holds

# 显式结算一条冻结（与下方 release-hold 二选一，不要对同一条冻结结算后再释放；将 <hold_id> 替换为 list-holds 输出中的实际标识，币种为 USD 或 CNY，金额为 minor_units，换算与第 4 节充值示例相同：1 USD = 1000000000 minor_units，例：10 USD = 10000000000 纳单位）
docker compose run --rm --no-deps -e RELAY_ADMIN_TOKEN \
  --entrypoint /usr/local/bin/relay-cli relay-server \
  --url http://relay-server:8080 settle-hold <hold_id> <USD|CNY> <minor_units>

# 显式释放一条冻结（与上方 settle-hold 二选一，同一条冻结只做其中一个操作；将 <hold_id> 替换为 list-holds 输出中的实际标识）
docker compose run --rm --no-deps -e RELAY_ADMIN_TOKEN \
  --entrypoint /usr/local/bin/relay-cli relay-server \
  --url http://relay-server:8080 release-hold <hold_id>

unset RELAY_ADMIN_TOKEN
```

## 8. 停止编排

停止并移除本次 Compose 创建的容器和网络，可执行 `docker compose down`。`compose.yaml` 里 `postgres` 使用命名卷 `pgdata`，`docker compose down` 默认不删除命名卷，数据库数据会留在 `pgdata` 中：

```bash
docker compose down
```
