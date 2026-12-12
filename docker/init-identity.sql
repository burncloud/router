-- 为 identity-postgres 创建独立 schema，避免与 billing 的 _sqlx_migrations 冲突。
CREATE SCHEMA IF NOT EXISTS identity;
