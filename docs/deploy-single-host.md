# 单机 Compose 部署说明

本文档说明如何通过根目录 [compose.yaml](../compose.yaml) 在单台机器上拉起 `postgres`、一次性迁移 `migrate`（`relay-migrate`）、网关服务 `relay-server` 与定时抓价进程 `relay-pricing`（同一镜像已包含 `/usr/local/bin/relay-cli`）。本编排不包含反向代理、HTTPS 与证书，`relay-server` 默认仅监听宿主机 `127.0.0.1:8080`。

## 当前已知限制

当前单机编排与说明尚未跑通端到端闭环，`main` 存在以下限制：

- **`relay-server` 未挂载 `/admin/v1/*`**：二进制当前仅暴露 `GET /healthz` 与 `POST /v1/chat/completions`，下文 `relay-cli` 的开户、充值、发 key 命令会返回 `HTTP 404`（待后续单独代码任务接入 `admin::routes`）。
- **`relay-http` 仅接受 `http://` 上游**：`[upstream].url` 与 `[[channels]].url` 填写 `https://` 会在启动加载配置时直接报错，当前无法直连真实 HTTPS 上游。
- **`catalog` 与账务查询无管理接口**：模型目录表 `catalog` 迁移后为空，需手工用 `psql` 写入；核对扣费同样需用 `psql` 查账。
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

2. 生成运营管理凭证及 SHA-256 哈希（仅哈希挂载进 `relay-server`，明文仅留宿主机给 `relay-cli` 通过 `RELAY_ADMIN_TOKEN` 或 `--token-file` 使用；格式参考 `docker/admin.sha256.example`）：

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
# - [upstream] 与 [[channels]] 的 url 必须为 http://，并填入真实密钥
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

基础检查与重复迁移验证：

```bash
docker compose ps
curl -i http://127.0.0.1:8080/healthz
docker compose logs --tail=20 relay-pricing
# 重复执行迁移应输出 4 段 migration_stage 日志并退出 0，表结构无变化
docker compose run --rm migrate
```

## 4. 使用现有 CLI 开户、充值、发 key

单机镜像已内置 `/usr/local/bin/relay-cli`，可直接通过 `docker compose run` 在同一 Compose 网络内调用（默认不发布端口，不会与正在运行的 `relay-server` 冲突；明文凭证通过 `-e RELAY_ADMIN_TOKEN` 从宿主机环境变量透传，不进入命令行参数，宿主机 `docker/admin.token` 保持 `0600` 权限即可；金额 `minor_units` 为 `10^-9` 纳单位，`1 USD = 1_000_000_000`）：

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

备选：如果宿主机已安装 Rust 工具链，也可在宿主机自行编译并直接用 `--token-file` 调用宿主机 `127.0.0.1:8080`（`relay-cli` 同样支持 `RELAY_ADMIN_URL`、`RELAY_ADMIN_TOKEN`，不支持 `--token` 命令行参数）：

```bash
cargo build --locked --release -p relay-cli
./target/release/relay-cli --url http://127.0.0.1:8080 --token-file docker/admin.token \
  open-account alice USD
```

> **现状提示**：如顶部“当前已知限制”所述，当前 `main` 的 `relay-server` 未挂载 `/admin/v1/*`，上述三条命令会返回 `server returned HTTP 404`。

## 5. 上架模型、调用 `/v1` 接口与核对扣费

待后续任务补齐 `/admin/v1/*` 挂载并配置可连通的 `http://` 上游后，完整调用还需满足：

1. 在 `catalog` 表手工上架目标模型（并与 `relay-pricing` 写入的 `selling_price_versions` 渠道及模型名一致）：

```bash
set -a && . ./.env && set +a
docker compose exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c \
  "INSERT INTO catalog (model, channel, status, max_output_tokens, updated_at) VALUES ('gpt-4o-mini', 'qiniu', 'listed', 16384, (extract(epoch from now())*1000)::bigint) ON CONFLICT (model) DO UPDATE SET channel=EXCLUDED.channel, status=EXCLUDED.status, max_output_tokens=EXCLUDED.max_output_tokens, updated_at=EXCLUDED.updated_at;"
```

2. 用 `issue-key` 返回的明文 key 调用 `POST /v1/chat/completions`：

```bash
curl -sS -X POST http://127.0.0.1:8080/v1/chat/completions \
  -H "Authorization: Bearer <CUSTOMER_API_KEY>" \
  -H "Content-Type: application/json" \
  -d '{"model":"gpt-4o-mini","max_tokens":64,"messages":[{"role":"user","content":"hi"}]}'
```

3. 通过 `psql` 核对余额与账本扣费分录：

```bash
docker compose exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c \
  "SELECT account, currency, available, held, deposited FROM balances WHERE account = 'alice';"
docker compose exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c \
  "SELECT reference, reference_kind, account_kind, direction, amount, at FROM entries WHERE account_id = 'alice' ORDER BY id DESC LIMIT 10;"
```
