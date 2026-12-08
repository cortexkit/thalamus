use super::app::{unavailable, Harness};
use crate::runner::{Refusal, Runner};
use serde_json::Value;

pub(super) async fn serve(
    _runner: &Runner,
    _harness: Harness,
    _after: Option<(u64, String)>,
    _limit: u16,
) -> Result<Value, Refusal> {
    Err(unavailable())
}
