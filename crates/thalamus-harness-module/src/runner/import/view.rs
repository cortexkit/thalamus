use super::app::{unavailable, InstallView};
use crate::runner::{Refusal, Runner};
use serde_json::Value;

pub(super) async fn serve(_runner: &Runner, _request: InstallView) -> Result<Value, Refusal> {
    Err(unavailable())
}

pub(super) async fn page(
    _runner: &Runner,
    _list_id: String,
    _offset: u64,
    _limit: u64,
) -> Result<Value, Refusal> {
    Err(unavailable())
}
