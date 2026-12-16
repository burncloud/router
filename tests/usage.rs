//! 构造已拆分缓存输入的计量值。
use billing::model::TokenUsage;

#[must_use]
pub const fn tokens(input_tokens: u64, cached_input_tokens: u64, output_tokens: u64) -> TokenUsage {
    TokenUsage {
        input_tokens,
        cached_input_tokens,
        output_tokens,
    }
}
