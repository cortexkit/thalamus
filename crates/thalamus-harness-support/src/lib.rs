#![forbid(unsafe_code)]

pub mod absent;
pub mod management;
pub mod module_identity;
pub mod private_fs;
pub mod sqlite_integer;

pub const MODULE_ID: &str = "thalamus-harness";

pub type Error = Box<dyn std::error::Error + Send + Sync>;

pub fn now() -> thalamus_harness::ledger::Timestamp {
    thalamus_harness::ledger::Timestamp(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .min(i64::MAX as u128) as u64,
    )
}
