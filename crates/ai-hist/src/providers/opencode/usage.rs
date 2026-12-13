use crate::usage::read_counter;
use crate::{NormalizedUsage, UsageAccounting, UsageCoverage, UsageError};
use serde_json::Value;

/// OpenCode already reports ordinary input separately from both cache counters.
pub(super) fn normalize(tokens: &Value) -> Result<Option<NormalizedUsage>, UsageError> {
    if tokens.is_null() {
        return Ok(None);
    }
    let tokens = tokens.as_object().ok_or(UsageError::NotAnObject)?;
    let cache = match tokens.get("cache") {
        None | Some(Value::Null) => None,
        Some(value) => Some(value.as_object().ok_or(UsageError::NotAnObject)?),
    };
    let input = read_counter(tokens.get("input"), "input")?;
    let output = read_counter(tokens.get("output"), "output")?;
    let reasoning = read_counter(tokens.get("reasoning"), "reasoning")?;
    let read = read_counter(cache.and_then(|c| c.get("read")), "cache.read")?;
    let write = read_counter(cache.and_then(|c| c.get("write")), "cache.write")?;
    let total = read_counter(tokens.get("total"), "total")?;
    if [input, output, reasoning, read, write, total]
        .iter()
        .all(Option::is_none)
    {
        return Ok(None);
    }
    Ok(Some(NormalizedUsage {
        input_tokens: input.unwrap_or_default(),
        output_tokens: output.unwrap_or_default(),
        reasoning_tokens: reasoning,
        cache_read_tokens: read.unwrap_or_default(),
        cache_write_tokens: write.unwrap_or_default(),
        cache_write_5m_tokens: None,
        cache_write_1h_tokens: None,
        provider_total_tokens: total,
        reported_cost_usd: None,
        accounting: UsageAccounting::PerMessage,
        coverage: UsageCoverage {
            has_input_tokens: input.is_some(),
            has_output_tokens: output.is_some(),
            has_reasoning_tokens: reasoning.is_some(),
            has_cache_read_tokens: read.is_some(),
            has_cache_write_tokens: write.is_some(),
        },
    }))
}
