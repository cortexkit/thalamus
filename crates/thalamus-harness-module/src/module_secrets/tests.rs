use super::*;
use std::sync::atomic::Ordering;
use thalamus_holder::{
    attached::Attached,
    classify::{classify_found, Classification},
    record,
};

#[tokio::test]
async fn a_lost_put_reply_is_read_back_before_any_retry() {
    let vault = Arc::new(memory::Memory::default());
    vault.lose_next_put_reply.store(true, Ordering::SeqCst);
    let secrets = Secrets::new(vault.clone());
    let value = thalamus_holder::secret::random_hex(32);
    assert_eq!(
        secrets
            .put("lost-reply", value.as_bytes(), None)
            .await
            .unwrap(),
        1
    );
    let kept = vault.get("lost-reply").await.unwrap();
    assert_eq!(kept.version, 1, "a lost reply replayed the write");
    assert!(kept.value.expose() == value.as_bytes());
}

/// The service ends before its modules do. A stop that waited for the vault then spent its whole
/// time on it, and Ubuntu gives a stopping session five seconds.
#[tokio::test(start_paused = true)]
async fn a_deletion_isnt_waited_for_once_the_service_has_ended() {
    let vault = Arc::new(memory::Memory::default());
    vault.away.store(true, Ordering::SeqCst);
    let secrets = Secrets::new(vault.clone());
    let deleting = tokio::spawn({
        let secrets = secrets.clone();
        async move { secrets.delete_holder("opencode2").await.is_ok() }
    });
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert!(
        !deleting.is_finished(),
        "a vault that is away is waited for"
    );

    let ended = tokio::time::Instant::now();
    secrets.service_ended();
    assert!(!deleting.await.unwrap());
    assert!(secrets.delete_holder("opencode2").await.is_err());
    assert_eq!(ended.elapsed(), Duration::ZERO);
}

#[test]
fn old_or_not_yet_started_vaults_are_waits_but_not_found_is_absent() {
    for code in ["unknown_method", "unknown_module"] {
        let error = cortexkit_claustrum_client::decode_wire_error(
            &serde_json::to_vec(&serde_json::json!({"code":code,"message":"not ready"})).unwrap(),
        );
        let error = ModuleSecretError::Other(error);
        assert!(retryable(&error));
        assert!(!absent(&error));
    }
    let error = ModuleSecretError::Other(cortexkit_claustrum_client::CredentialResolverError::new(
        CredentialErrorClass::CredentialAbsent,
        "module secret absent",
    ));
    assert!(absent(&error));
    assert!(!retryable(&error));
}

fn serving() -> tokio::sync::watch::Sender<crate::wire::Serving> {
    tokio::sync::watch::Sender::new(crate::wire::Serving::Starting)
}

fn spec() -> thalamus_holder::LaunchSpec {
    thalamus_holder::LaunchSpec {
        host_id: "vault-proof".into(),
        kind: "test".into(),
        ..crate::tests::sleeper_spec(600)
    }
}

fn no_secret_files(root: &Path) {
    assert!(!root.join("pi-heads.json").exists());
    assert!(!root.join("vault-relay/token").exists());
    if let Ok(entries) = std::fs::read_dir(thalamus_holder::holders_dir(root)) {
        for entry in entries {
            assert!(entry
                .unwrap()
                .path()
                .extension()
                .is_none_or(|extension| extension != "secret"));
        }
    }
}

async fn holder_record(root: &Path) -> record::HolderRecord {
    let path = record::record_path(&thalamus_holder::holders_dir(root), "vault-proof");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(found) = record::read_record(&path).unwrap() {
                if found.host.is_some() {
                    return found;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}

async fn stop(launched: &mut thalamus_holder::HolderLaunch) {
    let _ = launched.child.kill();
    let _ = launched.child.wait();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let found = record::read_record(&record::record_path(
            &launched.dir,
            &launched.record.host_id,
        ))
        .unwrap()
        .unwrap();
        if record::absence(&found) == record::Absence::Gone {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the holder's processes did not end"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_holder_launched_with_a_vault_secret_attaches_without_secret_files() {
    let root = tempfile::tempdir().unwrap();
    let secrets = Secrets::stand_in();
    let mut launched = secrets
        .launch(
            root.path(),
            &crate::holder_launch::image().unwrap(),
            &spec(),
        )
        .await
        .unwrap();
    let found = holder_record(root.path()).await;
    let (events, _) = tokio::sync::mpsc::unbounded_channel();
    let attached = Attached::attach(
        &secrets,
        &found,
        1,
        Duration::from_secs(5),
        events,
        None,
        &crate::holder_launch::compat::Compat::default(),
    )
    .await
    .unwrap();
    assert_eq!(attached.generation, 1);
    let snapshot = secrets
        .snapshot(
            root.path(),
            &mut VaultWait::new(&Default::default(), &serving()),
        )
        .await
        .unwrap();
    assert!(snapshot.contains_key("holder.vault-proof"));
    assert!(crate::preflight::check_holders(
        &launched.dir,
        &Default::default(),
        &snapshot,
        Duration::from_secs(5)
    )
    .await
    .is_empty());
    no_secret_files(root.path());
    drop(attached);
    stop(&mut launched).await;
    let found = holder_record(root.path()).await;
    let classified = classify_found(
        &secrets,
        found,
        2,
        Duration::from_secs(1),
        tokio::sync::mpsc::unbounded_channel().0,
        None,
        &crate::holder_launch::compat::Compat::default(),
    )
    .await;
    assert!(matches!(classified, Classification::Gone(_)));
    assert!(secrets.get("holder.vault-proof").await.unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_vault_secret_is_unknown_until_every_recorded_process_is_gone() {
    let root = tempfile::tempdir().unwrap();
    let secrets = Secrets::stand_in();
    let mut launched = secrets
        .launch(
            root.path(),
            &crate::holder_launch::image().unwrap(),
            &spec(),
        )
        .await
        .unwrap();
    let found = holder_record(root.path()).await;
    secrets.delete("holder.vault-proof").await.unwrap();
    let classified = classify_found(
        &secrets,
        found,
        1,
        Duration::from_secs(1),
        tokio::sync::mpsc::unbounded_channel().0,
        None,
        &crate::holder_launch::compat::Compat::default(),
    )
    .await;
    assert!(matches!(classified, Classification::Unknown(_)));
    assert!(matches!(
        secrets
            .launch(
                root.path(),
                &crate::holder_launch::image().unwrap(),
                &spec()
            )
            .await,
        Err(thalamus_holder::LaunchError::Held(_))
    ));
    stop(&mut launched).await;
    let classified = classify_found(
        &secrets,
        holder_record(root.path()).await,
        2,
        Duration::from_secs(1),
        tokio::sync::mpsc::unbounded_channel().0,
        None,
        &crate::holder_launch::compat::Compat::default(),
    )
    .await;

    assert!(matches!(classified, Classification::Gone(_)));
    no_secret_files(root.path());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_away_vault_degrades_startup_until_it_can_adopt_the_existing_holder() {
    let root = tempfile::tempdir().unwrap();
    let vault = Arc::new(memory::Memory::default());
    let secrets = Secrets::new(vault.clone());
    let mut launched = secrets
        .launch(
            root.path(),
            &crate::holder_launch::image().unwrap(),
            &spec(),
        )
        .await
        .unwrap();
    let found = holder_record(root.path()).await;
    vault.away.store(true, Ordering::SeqCst);
    let health = Arc::new(crate::health::Health::default());
    let start = {
        let (secrets, health, root) = (secrets.clone(), health.clone(), root.path().to_owned());
        tokio::spawn(async move {
            secrets
                .snapshot(&root, &mut VaultWait::new(&health, &serving()))
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(
        !start.is_finished(),
        "startup went past the unavailable vault"
    );
    let (status, reason, _) = health.report();
    assert_eq!(status, subc_protocol::session::HealthStatus::Degraded);
    assert!(reason.unwrap().contains("Waiting for the Credential Vault"));
    assert_eq!(
        record::read_record(&record::record_path(&launched.dir, "vault-proof"))
            .unwrap()
            .unwrap()
            .highest_generation,
        0
    );
    vault.away.store(false, Ordering::SeqCst);
    let snapshot = tokio::time::timeout(Duration::from_secs(5), start)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(crate::preflight::check_holders(
        &launched.dir,
        &Default::default(),
        &snapshot,
        Duration::from_secs(5)
    )
    .await
    .is_empty());
    let attached = Attached::attach(
        &secrets,
        &found,
        2,
        Duration::from_secs(5),
        tokio::sync::mpsc::unbounded_channel().0,
        None,
        &crate::holder_launch::compat::Compat::default(),
    )
    .await
    .unwrap();
    assert_eq!(attached.generation, 2);
    assert_eq!(health.report().2["components"]["preflight"]["ready"], true);
    no_secret_files(root.path());
    drop(attached);
    stop(&mut launched).await;
}

/// A key the vault refuses for good holds the start only while its host may still run: a
/// host proven gone needs no key, and its damaged one is deleted unread.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_damaged_key_is_named_for_a_running_host_and_not_asked_for_once_it_is_gone() {
    let root = tempfile::tempdir().unwrap();
    let vault = Arc::new(memory::Memory::default());
    let secrets = Secrets::new(vault.clone());
    let mut launched = secrets
        .launch(
            root.path(),
            &crate::holder_launch::image().unwrap(),
            &spec(),
        )
        .await
        .unwrap();
    holder_record(root.path()).await;
    *vault.damaged.lock().unwrap() = Some("holder.vault-proof".into());
    let (health, serving) = (Default::default(), serving());
    let mut wait = VaultWait::new(&health, &serving);
    let refused = secrets.snapshot(root.path(), &mut wait).await.unwrap_err();
    let refused = refused.to_string();
    assert!(
        refused.contains("the key holder.vault-proof") && refused.contains("corrupt"),
        "{refused}"
    );
    stop(&mut launched).await;
    assert!(secrets
        .snapshot(root.path(), &mut wait)
        .await
        .unwrap()
        .is_empty());
    secrets.prune_gone(root.path()).await;
    assert!(vault.list().await.unwrap().is_empty());
}

/// For the first seconds messages wait for the vault; after them they are told why, also
/// while one request still hangs, and the start goes on once the vault answers.
#[tokio::test(start_paused = true)]
async fn a_wait_for_the_vault_is_told_after_three_seconds_and_ends_with_its_answer() {
    use crate::wire::{start_hold::WAITING_FOR_VAULT, Serving};
    let health = crate::health::Health::default();
    let (serving, watched) = tokio::sync::watch::channel(Serving::Starting);
    let mut wait = VaultWait::new(&health, &serving);
    let summary = || health.health_report().summary;
    assert_eq!(summary().as_deref(), Some(WAITING_FOR_VAULT));
    let (answer, answered) = tokio::sync::oneshot::channel::<()>();
    let look = async {
        tokio::time::sleep(Duration::from_millis(2_900)).await;
        assert!(matches!(&*watched.borrow(), Serving::Starting));
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(matches!(&*watched.borrow(), Serving::Refused(why) if why == WAITING_FOR_VAULT));
        answer.send(()).unwrap();
    };
    let (told, _) = tokio::join!(wait.during(answered), look);
    told.unwrap();
    wait.answered();
    assert!(matches!(&*watched.borrow(), Serving::Starting));
    assert_eq!(health.report().2["components"]["preflight"]["ready"], true);
}

#[cfg(unix)]
#[tokio::test]
async fn an_unreadable_holders_folder_is_named() {
    let root = tempfile::tempdir().unwrap();
    let holders = thalamus_holder::holders_dir(root.path());
    std::fs::write(&holders, "not a folder").unwrap();
    let named = format!("the folder {} can't be read", holders.display());
    let refused = Secrets::stand_in()
        .snapshot(
            root.path(),
            &mut VaultWait::new(&Default::default(), &serving()),
        )
        .await
        .unwrap_err();
    assert!(refused.to_string().starts_with(&named), "{refused}");
    let refused = remove_legacy_files(root.path()).unwrap_err();
    assert!(refused.to_string().starts_with(&named), "{refused}");
}

#[test]
fn first_start_removes_only_legacy_secret_files() {
    let root = tempfile::tempdir().unwrap();
    let holders = thalamus_holder::holders_dir(root.path());
    std::fs::create_dir_all(&holders).unwrap();
    std::fs::create_dir_all(root.path().join("vault-relay")).unwrap();
    for path in [
        holders.join("old.secret"),
        root.path().join("vault-relay/token"),
        root.path().join("pi-heads.json"),
    ] {
        std::fs::write(path, thalamus_holder::secret::random_hex(32)).unwrap();
    }
    let record = holders.join("old.json");
    std::fs::write(&record, "{}").unwrap();
    remove_legacy_files(root.path()).unwrap();
    remove_legacy_files(root.path()).unwrap();
    no_secret_files(root.path());
    assert!(record.exists(), "cleanup removed a holder record");
}
