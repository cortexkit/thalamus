use super::{errors, Refusal};
use serde_json::json;

pub const STORE_DAMAGED: &str = "The database of Third-Party Harnesses is damaged, so its chats can't go on. A backup can bring it back: run ck doctor. The damaged file stays as it is.";

impl Refusal {
    pub fn store_damaged() -> Self {
        Self::new(
            errors::HOST_UNAVAILABLE,
            STORE_DAMAGED,
            Some(json!({"host_error": "store_damaged"})),
        )
    }
}
