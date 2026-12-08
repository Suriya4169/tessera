use crate::env::SimTime;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpKind {
    Put(String),
    Get,
    Delete,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpOutput {
    Ok,
    Value(Option<String>),
    /// Operation was invoked (may have succeeded on the cluster) but client never observed a definitive response.
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryEntry {
    pub op_id: u64,
    pub key: String,
    pub kind: OpKind,
    pub output: OpOutput,
    pub invoke_ns: SimTime,
    pub return_ns: Option<SimTime>,
}
