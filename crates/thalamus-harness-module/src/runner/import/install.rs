use super::app::{unavailable, Install};
use crate::runner::{Refusal, Runner};
use serde_json::Value;

pub(super) async fn serve(_runner: &Runner, _request: Install) -> Result<Value, Refusal> {
    Err(unavailable())
}
