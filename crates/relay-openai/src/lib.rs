#![forbid(unsafe_code)]
//! `OpenAI` chat completions 协议的纯逻辑：校验并改写请求、估算冻结上限、从响应体读用量。没有 IO。

mod adapter;
mod bpe;
mod error;
mod generated;
mod meter;
mod qwen;
pub use qwen::Qwen;
mod sse;
mod usage;

/// 非流式响应体、以及流式 SSE 单行和单个事件 data 的缓冲上限（字节）。
pub const MAX_BUFFER_BYTES: usize = 16 * 1024 * 1024;

pub use adapter::{ModelLimit, OpenAiChat};
pub use error::{ConfigError, MeterError, PrepareError};
pub use meter::OpenAiMeter;

#[cfg(test)]
mod manifest {
    #[test]
    fn dependencies_stay_pure() {
        let manifest = include_str!("../Cargo.toml");
        let bans = include_str!("../bans.toml");
        let mut names = Vec::new();
        let mut in_dependencies = false;
        for line in manifest.lines() {
            let trimmed = line.trim();
            if trimmed.starts_with('[') {
                in_dependencies = trimmed == "[dependencies]";
                continue;
            }
            if !in_dependencies || trimmed.is_empty() {
                continue;
            }
            let Some((name, _)) = trimmed.split_once('=') else {
                continue;
            };
            names.push(name.trim());
        }
        assert_eq!(
            names,
            [
                "billing",
                "kernel",
                "router",
                "serde",
                "serde_json",
                "thiserror",
                "sha2",
                "unicode-normalization",
                "unicode-properties"
            ]
        );
        for name in ["sqlx", "tokio", "reqwest", "axum", "hyper", "postgres"] {
            assert!(!names.contains(&name), "{name}");
            let needle = format!("name = \"{name}\"");
            assert!(bans.contains(&needle), "{name}");
        }
    }

    #[test]
    fn max_buffer_bytes_is_sixteen_mib() {
        assert_eq!(crate::MAX_BUFFER_BYTES, 16_777_216);
    }
}
