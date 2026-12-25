use billing::model::TokenUsage;
use serde::de::IgnoredAny;
use serde::Deserialize;
use serde_json::{Map, Value};

use crate::error::MeterError;

#[derive(Deserialize)]
struct BillingFields {
    usage: Option<WireUsage>,
    #[serde(rename = "error")]
    _error: Option<IgnoredAny>,
    #[serde(rename = "service_tier")]
    _tier: Option<IgnoredAny>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireUsage {
    prompt_tokens: u64,
    completion_tokens: u64,
    total_tokens: u64,
    prompt_tokens_details: PromptDetails,
    completion_tokens_details: CompletionDetails,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct PromptDetails {
    #[serde(rename = "text_tokens")]
    text: u64,
    cached_tokens: u64,
    audio_tokens: u64,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct CompletionDetails {
    #[serde(rename = "text_tokens")]
    text: u64,
    #[serde(rename = "reasoning_tokens")]
    reasoning: u64,
    #[serde(rename = "audio_tokens")]
    audio: u64,
    #[serde(rename = "accepted_prediction_tokens")]
    accepted_prediction: u64,
    #[serde(rename = "rejected_prediction_tokens")]
    rejected_prediction: u64,
}

pub(crate) fn read_usage(
    raw: &[u8],
    object: &Map<String, Value>,
    previous: Option<TokenUsage>,
) -> Result<Option<TokenUsage>, MeterError> {
    if !object.contains_key("usage")
        && !object.contains_key("error")
        && !object.contains_key("service_tier")
    {
        return Ok(previous);
    }
    check_error(object)?;
    check_service_tier(object)?;
    if let Some(value) = object.get("usage").filter(|value| !value.is_null()) {
        if previous.is_some() {
            return Err(MeterError::DuplicateUsage);
        }
        if !value
            .get("prompt_tokens_details")
            .is_some_and(Value::is_object)
            || !value
                .get("completion_tokens_details")
                .is_some_and(Value::is_object)
        {
            return Err(MeterError::InvalidUsage);
        }
    }
    let fields: BillingFields =
        serde_json::from_slice(raw).map_err(|_| MeterError::InvalidUsage)?;
    match fields.usage {
        Some(wire) => token_usage(&wire).map(Some),
        None => Ok(previous),
    }
}

fn token_usage(wire: &WireUsage) -> Result<TokenUsage, MeterError> {
    if wire.prompt_tokens_details.text > wire.prompt_tokens
        || wire.completion_tokens_details.text > wire.completion_tokens
    {
        return Err(MeterError::InvalidUsage);
    }
    if wire.prompt_tokens_details.audio_tokens != 0 || wire.completion_tokens_details.audio != 0 {
        return Err(MeterError::UnsupportedBillingItem("audio_tokens"));
    }
    if wire.completion_tokens_details.accepted_prediction != 0
        || wire.completion_tokens_details.rejected_prediction != 0
    {
        return Err(MeterError::UnsupportedBillingItem("prediction_tokens"));
    }
    if wire.prompt_tokens.checked_add(wire.completion_tokens) != Some(wire.total_tokens) {
        return Err(MeterError::InconsistentTotal);
    }
    if wire.completion_tokens_details.reasoning > wire.completion_tokens {
        return Err(MeterError::ReasoningExceedsCompletion);
    }
    let cached = wire.prompt_tokens_details.cached_tokens;
    let Some(input_tokens) = wire.prompt_tokens.checked_sub(cached) else {
        return Err(MeterError::CachedExceedsPrompt);
    };
    Ok(TokenUsage::new(
        input_tokens,
        cached,
        wire.completion_tokens,
    ))
}

fn check_service_tier(object: &Map<String, Value>) -> Result<(), MeterError> {
    match object.get("service_tier") {
        None => Ok(()),
        Some(Value::String(tier)) if tier == "default" => Ok(()),
        Some(_) => Err(MeterError::UnsupportedServiceTier),
    }
}

fn check_error(object: &Map<String, Value>) -> Result<(), MeterError> {
    match object.get("error") {
        None | Some(Value::Null) => Ok(()),
        Some(_) => Err(MeterError::UpstreamError),
    }
}
