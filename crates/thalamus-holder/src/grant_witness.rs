//! The probe's native-write fixtures use the module's existing HTTP grant without
//! sending hello and taking ownership away from that module. No release build has
//! this private credential witness, and its content must never be printed.

use std::{
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::{Mutex, OnceLock},
};

const MARKER: &str = "restart-survival-grant-witness/v1";
static ARMED: OnceLock<Option<Witness>> = OnceLock::new();

struct Witness {
    path: PathBuf,
    write: Mutex<()>,
}

impl Witness {
    fn publish(&self, generation: u64, grant: &super::proxy::ProxyGrant) -> std::io::Result<()> {
        let _write = self
            .write
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let identity = thalamus_harness::process_identity::read_identity(std::process::id())
            .map_err(std::io::Error::other)?
            .ok_or_else(|| std::io::Error::other("the holder is gone"))?;
        let bytes = serde_json::to_vec(
            &serde_json::json!({"generation":generation,"holder":identity,
            "endpoint":grant.endpoint,"token":grant.token}),
        )
        .map_err(std::io::Error::other)?;
        let temporary = self
            .path
            .with_extension(format!("pending-{}", std::process::id()));
        let result = (|| {
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&temporary)?;
            file.write_all(&bytes)?;
            std::fs::rename(&temporary, &self.path)
        })();
        if result.is_err() {
            let _ = std::fs::remove_file(temporary);
        }
        result
    }

    fn revoke(&self) {
        let _write = self
            .write
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let _ = std::fs::remove_file(&self.path);
    }
}

pub(super) fn arm(module_data: &Path) {
    ARMED.get_or_init(|| {
        let path = super::overrides::get().instance_grant_witness.as_ref()?;
        let arming = super::overrides::get().evidence_arming.as_deref()?;
        let user = thalamus_harness::process_identity::read_identity(std::process::id())
            .ok()??
            .uid;
        // Revocation removes the credential, not the owner's persistent arming.
        // A replacement holder must verify the same private arming before writing.
        from_path(path, module_data, user, arming)
    });
}

fn from_path(path: &Path, module_data: &Path, user: u32, arming: &str) -> Option<Witness> {
    super::request_recorder::open(
        &path.with_extension("arm"),
        module_data,
        user,
        MARKER,
        arming,
    )?;
    Some(Witness {
        path: path.into(),
        write: Mutex::new(()),
    })
}

pub(super) fn publish(generation: u64, grant: &super::proxy::ProxyGrant) {
    if let Some(Some(witness)) = ARMED.get() {
        let _ = witness.publish(generation, grant);
    }
}

pub(super) fn revoke() {
    if let Some(Some(witness)) = ARMED.get() {
        witness.revoke();
    }
}

#[cfg(test)]
#[test]
fn an_instance_grant_witness_is_replaced_privately_and_removed_on_revocation() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let root = tempfile::tempdir().unwrap();
    std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let path = root.path().join("grant");
    let witness = Witness {
        path: path.clone(),
        write: Mutex::new(()),
    };
    for generation in [1, 2] {
        let grant = super::proxy::ProxyGrant {
            endpoint: "http://127.0.0.1:1".into(),
            token: format!("private-fixture-{generation}"),
        };
        witness.publish(generation, &grant).unwrap();
        let value: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(value["generation"], generation);
        // Never put the credential in an assertion's diagnostic payload.
        assert!(value["token"].as_str() == Some(grant.token.as_str()));
        assert_eq!(std::fs::metadata(&path).unwrap().mode() & 0o777, 0o600);
    }
    witness.revoke();
    assert!(!path.exists());
}

#[cfg(test)]
#[test]
fn a_replacement_holder_rearms_only_from_the_same_private_witness_sentinel() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let root = tempfile::tempdir().unwrap();
    let state = root.path().join("state");
    std::fs::create_dir(&state).unwrap();
    let audit = root.path().join("evidence");
    std::fs::create_dir(&audit).unwrap();
    std::fs::set_permissions(&audit, std::fs::Permissions::from_mode(0o700)).unwrap();
    let path = audit.join("grant");
    let sentinel = path.with_extension("arm");
    std::fs::write(
        &sentinel,
        format!(
            "{}\n",
            serde_json::json!({"marker":MARKER,"arming":"one-experiment"})
        ),
    )
    .unwrap();
    std::fs::set_permissions(&sentinel, std::fs::Permissions::from_mode(0o600)).unwrap();
    let user = std::fs::metadata(&sentinel).unwrap().uid();
    let grant = super::proxy::ProxyGrant {
        endpoint: "http://127.0.0.1:1".into(),
        token: "private-fixture".into(),
    };
    let old = from_path(&path, &state, user, "one-experiment").unwrap();
    old.publish(1, &grant).unwrap();
    old.revoke();
    drop(old);
    assert!(!path.exists());
    let replacement = from_path(&path, &state, user, "one-experiment").unwrap();
    replacement.publish(2, &grant).unwrap();
    assert!(from_path(&path, &state, user, "a-later-experiment").is_none());
    assert!(path.exists());
    replacement.revoke();
    assert!(!path.exists());
}
