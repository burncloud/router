use kernel::model::ModelId;

/// 构造 `OpenAiChat` 适配器时的模型配置校验错误。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    /// 未配置任何可用模型。
    #[error("no model is configured")]
    NoModels,
    /// 模型标识为空字符串。
    #[error("model id is empty")]
    EmptyModel,
    /// 指定模型的最大输出 token 上限为 0。
    #[error("max output tokens of {0:?} is zero")]
    ZeroMaxOutput(ModelId),
    /// 同一模型标识重复配置。
    #[error("model {0:?} is configured twice")]
    DuplicateModel(ModelId),
}

/// 校验与改写 `OpenAI` 聊天补全请求体时的预处理错误。
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum PrepareError {
    /// 请求体不是合法的聊天补全 JSON 对象或字段类型无效。
    #[error("request body is not a valid chat completions request")]
    InvalidBody,
    /// 请求的模型不在已配置模型列表中。
    #[error("model is not available")]
    ModelNotFound,
    /// 请求指定了默认档位以外的 `service_tier`。
    #[error("only the default service tier is supported")]
    UnsupportedServiceTier,
    /// 请求包含当前不支持的参数或其取值。
    #[error("parameter `{0}` is not supported")]
    UnsupportedParameter(&'static str),
    /// 请求的输出 token 上限超出该模型配置的最大值。
    #[error("requested max output tokens exceed the model limit")]
    MaxTokensExceedsModelLimit,
    /// 同时设置了 `max_completion_tokens` 与 `max_tokens`。
    #[error("max_completion_tokens and max_tokens must not both be set")]
    ConflictingMaxTokens,
}

impl PrepareError {
    /// 返回对外暴露的稳定蛇形错误码字符串。
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::InvalidBody => "invalid_request_body",
            Self::ModelNotFound => "model_not_found",
            Self::UnsupportedServiceTier => "unsupported_service_tier",
            Self::UnsupportedParameter(_) => "unsupported_parameter",
            Self::MaxTokensExceedsModelLimit => "max_tokens_exceeds_model_limit",
            Self::ConflictingMaxTokens => "conflicting_max_tokens",
        }
    }
}

/// 解析上游 `OpenAI` 响应并提取 token 用量时的计量错误。
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum MeterError {
    /// 上游事件或响应体不是合法的 JSON 对象。
    #[error("upstream event is not a JSON object")]
    InvalidEvent,
    /// 流式响应在收到 `[DONE]` 后又返回了额外数据。
    #[error("upstream sent data after [DONE]")]
    DataAfterDone,
    /// 上游响应载荷中包含错误对象。
    #[error("upstream reported an error")]
    UpstreamError,
    /// 上游返回的 `service_tier` 不是默认档位。
    #[error("upstream answered with a non-default service tier")]
    UnsupportedServiceTier,
    /// 上游在一次流式响应中重复上报了 `usage`。
    #[error("upstream sent usage twice")]
    DuplicateUsage,
    /// 上游响应结束时未提供 `usage` 字段。
    #[error("upstream sent no usage")]
    MissingUsage,
    /// `usage` 字段结构或数值类型不符合预期。
    #[error("usage does not match the expected shape")]
    InvalidUsage,
    /// `total_tokens` 与 `prompt_tokens + completion_tokens` 不一致。
    #[error("total_tokens does not equal prompt_tokens plus completion_tokens")]
    InconsistentTotal,
    /// 缓存命中 token 数大于提示词 token 总数。
    #[error("cached tokens exceed prompt tokens")]
    CachedExceedsPrompt,
    /// 推理 token 数大于补全 token 总数。
    #[error("reasoning tokens exceed completion tokens")]
    ReasoningExceedsCompletion,
    /// `usage` 中包含当前不支持的计费子项。
    #[error("usage contains unsupported billing item `{0}`")]
    UnsupportedBillingItem(&'static str),
    /// 非流式响应体不是完整的 JSON 文档。
    #[error("response body is not complete JSON")]
    IncompleteBody,
    /// 响应体或流式行缓冲超出允许的大小上限。
    #[error("response body or stream buffer exceeded the size limit")]
    BufferLimitExceeded,
}
