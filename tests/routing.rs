//! 构造调用方使用的模型和渠道标识。
use kernel::model::{ChannelId, ModelId};

#[must_use]
pub fn model(value: impl Into<String>) -> ModelId {
    ModelId(value.into())
}

#[must_use]
pub fn channel(value: impl Into<String>) -> ChannelId {
    ChannelId(value.into())
}
