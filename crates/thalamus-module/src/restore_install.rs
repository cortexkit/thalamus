//! `ck-thalamus restore-install`: the gateway's description of its store for the
//! shared placement command in [`thalamus_high_water::restore_install`].

use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::Arc;

use cortexkit_store::SqliteStore;
use thalamus_high_water::restore_install::{self, apply, Module, VerifyError};

/// The binary name printed on every line.
pub const BINARY: &str = "ck-thalamus";

/// Migrate the copy with every chain `--migration-chains` reports. The high-water
/// check is not run: it writes the sidecar, which describes the live store and must
/// stay as it is until the gateway's next start compares the restored copy with it.
fn migrate(store: Arc<SqliteStore>) -> Result<(), VerifyError> {
    for (namespace, migrations) in crate::migration_chain_sets() {
        apply(&store, namespace, migrations)?;
    }
    Ok(())
}

/// The gateway's module id: `SUBC_MODULE_ID` when the daemon's environment is
/// reproduced, otherwise the shipped default.
fn module_id() -> String {
    std::env::var(subc_protocol::SUBC_MODULE_ID_ENV)
        .ok()
        .filter(|id| !id.trim().is_empty())
        .unwrap_or_else(|| crate::DEFAULT_MODULE_ID.to_string())
}

/// The data directory the daemon's descriptor places `store.db` in.
fn default_dir(module_id: &str) -> PathBuf {
    PathBuf::from(cortexkit_store_types::module_data_dir(module_id))
}

/// The gateway's store as the placement command sees it.
fn module(module_id: &str, default_dir: PathBuf) -> Module<'_> {
    Module {
        binary: BINARY,
        module_id,
        high_water_module_id: crate::high_water::SIDECAR_MODULE_ID,
        // The daemon's descriptor names `default`; used only for a copy too old to
        // record its owner.
        default_namespace: "default",
        default_dir,
        // `MidStore` applies the `mid` chain on every gateway start, so every gateway
        // store records it.
        identifying_namespaces: &["mid"],
        chains: crate::migration_chain_versions(),
        migrate: &migrate,
        // The gateway keeps no removals journal: nothing it deletes has to stay deleted
        // across a restore. The one deletion an older copy undoes, a completed wrap-up
        // command, is then delivered again under its original `command_id`, and Magic
        // Context answers a repeated id with its recorded result without compacting
        // again (see the test on restored commands in `deferred_command`). Its store
        // opens with plain `open_sqlite`.
        removals: None,
    }
}

/// Run `ck-thalamus restore-install <args>` and return the exit code.
pub fn run(args: impl IntoIterator<Item = OsString>) -> i32 {
    let module_id = module_id();
    let default_dir = default_dir(&module_id);
    restore_install::command(&module(&module_id, default_dir), args)
}

#[cfg(test)]
#[path = "restore_install_tests.rs"]
mod tests;
