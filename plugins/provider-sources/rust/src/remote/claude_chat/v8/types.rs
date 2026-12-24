// Adapted from blob-decoder 0.2.2, Albert Hui, Apache-2.0. See ../V8-LICENSE.
use std::sync::Arc;

/// Only JSON-compatible cache values are decoded; other JavaScript types fail explicitly.
#[derive(Debug, Clone)]
pub enum V8Value {
    Undefined,
    Null,
    Hole,
    Bool(bool),
    Int(i64),
    Double(f64),
    String(String),
    Array {
        values: Vec<V8Value>,
        properties: Vec<(String, V8Value)>,
    },
    Object(Vec<(String, V8Value)>),
    Shared(Arc<SharedValue>),
}

/// References share immutable decoded nodes. Filling an ID never deep-clones a subtree.
#[derive(Debug)]
pub struct SharedValue {
    pub value: V8Value,
    pub metrics: Metrics,
}
#[derive(Clone, Copy, Debug)]
pub struct Metrics {
    pub nodes: usize,
    pub bytes: usize,
    pub depth: usize,
}

#[derive(Debug, thiserror::Error)]
pub enum V8Error {
    #[error("truncated V8 cache value at {offset}")]
    Truncated { offset: usize },
    #[error("invalid V8 cache value at {offset}: {reason}")]
    Invalid { offset: usize, reason: &'static str },
    #[error("unsupported V8 tag {tag:#x} at {offset}")]
    UnsupportedTag { offset: usize, tag: u8 },
    #[error("invalid V8 reference {id} at {offset}")]
    BadReference { offset: usize, id: u64 },
    #[error("V8 depth cap {cap} exceeded at {offset}")]
    DepthCap { offset: usize, cap: usize },
    #[error("V8 node cap {cap} exceeded")]
    NodeCap { cap: usize },
    #[error("V8 byte cap {cap} exceeded")]
    ByteCap { cap: usize },
}
#[derive(Clone, Copy)]
pub struct V8Limits {
    pub max_depth: usize,
    pub max_nodes: usize,
}
