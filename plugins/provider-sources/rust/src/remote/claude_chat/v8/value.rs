// Adapted from blob-decoder 0.2.2, Albert Hui, Apache-2.0. See ../V8-LICENSE.
use super::types::{Metrics, V8Value};

pub(super) fn metrics(value: &V8Value) -> Metrics {
    match value {
        V8Value::Shared(shared) => shared.metrics,
        V8Value::String(text) => Metrics {
            nodes: 1,
            bytes: 64usize.saturating_add(text.len()),
            depth: 0,
        },
        V8Value::Object(properties) => properties.iter().fold(base(), |total, (key, value)| {
            add(total, metrics(value), key.len())
        }),
        V8Value::Array { values, properties } => {
            let total = values
                .iter()
                .fold(base(), |total, value| add(total, metrics(value), 0));
            properties.iter().fold(total, |total, (key, value)| {
                add(total, metrics(value), key.len())
            })
        }
        _ => base(),
    }
}
fn base() -> Metrics {
    Metrics {
        nodes: 1,
        bytes: 64,
        depth: 0,
    }
}
fn add(total: Metrics, child: Metrics, key_bytes: usize) -> Metrics {
    Metrics {
        nodes: total.nodes.saturating_add(child.nodes),
        bytes: total
            .bytes
            .saturating_add(child.bytes)
            .saturating_add(key_bytes),
        depth: total.depth.max(child.depth.saturating_add(1)),
    }
}
