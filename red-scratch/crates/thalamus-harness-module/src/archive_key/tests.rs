use super::*;
use cortexkit_claustrum_client::{
    CredentialErrorClass, CredentialResolverError, CredentialResolverFuture, ListedCredential,
    ResolvedCredential, ScopedCredentialListing,
};
use futures_util::{poll, FutureExt};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::{sync::Semaphore, time::advance};

const HEX: &str = "7468652d617263686976652d6b65792d69732d6e657665722d76697369626c65";
const BYTES: &[u8; 32] = b"the-archive-key-is-never-visible";
const OTHER: &str = "3030303030303030303030303030303030303030303030303030303030303030";

#[derive(Default)]
struct StandIn {
    records: Mutex<HashMap<String, Vec<u8>>>,
    gets: Mutex<Vec<String>>,
    listing: Mutex<Vec<ListedCredential>>,
    lists: AtomicUsize,
    held_get: Mutex<Option<(String, Arc<Semaphore>)>>,
    held_list: Mutex<Option<Arc<Semaphore>>>,
    refusal_detail: Mutex<String>,
}

impl StandIn {
    fn allow(&self, id: u64, text: &str) {
        self.records
            .lock()
            .unwrap()
            .insert(format!("{PREFIX}{id}"), text.as_bytes().to_vec());
    }

    fn list(&self, suffix: &str, operation: &str) {
        self.listing.lock().unwrap().push(ListedCredential {
            id: format!("{PREFIX}{suffix}"),
            operations: vec![operation.into()],
            ..ListedCredential::default()
        });
    }

    fn hold_get(&self, id: u64) -> Arc<Semaphore> {
        let gate = Arc::new(Semaphore::new(0));
        *self.held_get.lock().unwrap() = Some((format!("{PREFIX}{id}"), gate.clone()));
        gate
    }

    fn gets(&self) -> Vec<String> {
        self.gets.lock().unwrap().clone()
    }
}

impl CredentialResolver for StandIn {
    fn resolve<'a>(
        &'a self,
        _handle: &'a str,
        _min_ttl_ms: Option<u64>,
        _force_refresh: bool,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        panic!("archive keys use scoped reads")
    }

    fn get_scoped<'a>(
        &'a self,
        id: &'a str,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        Box::pin(async move {
            self.gets.lock().unwrap().push(id.into());
            let gate = self
                .held_get
                .lock()
                .unwrap()
                .as_ref()
                .filter(|(held, _)| held == id)
                .map(|(_, gate)| gate.clone());
            if let Some(gate) = gate {
                gate.acquire().await.unwrap().forget();
            }
            self.records
                .lock()
                .unwrap()
                .get(id)
                .map(|value| ResolvedCredential::new(value.clone(), "1".into(), None))
                .ok_or_else(|| {
                    CredentialResolverError::new(
                        CredentialErrorClass::CredentialAbsent,
                        &*self.refusal_detail.lock().unwrap(),
                    )
                })
        })
    }

    fn list_scoped(
        &self,
    ) -> CredentialResolverFuture<'_, Result<ScopedCredentialListing, CredentialResolverError>>
    {
        Box::pin(async {
            self.lists.fetch_add(1, Ordering::SeqCst);
            let gate = self.held_list.lock().unwrap().clone();
            if let Some(gate) = gate {
                gate.acquire().await.unwrap().forget();
            }
            Ok(ScopedCredentialListing {
                credentials: self.listing.lock().unwrap().clone(),
                ..ScopedCredentialListing::default()
            })
        })
    }

    fn report_auth_failure<'a>(
        &'a self,
        _id: &'a str,
        _record_version: u64,
        _status: u16,
    ) -> CredentialResolverFuture<'a, Result<bool, CredentialResolverError>> {
        panic!("archive keys do not change vault state")
    }
}

fn rig() -> (Arc<StandIn>, ArchiveKeys) {
    let vault = Arc::new(StandIn::default());
    let keys = ArchiveKeys::new(vault.clone());
    (vault, keys)
}

#[tokio::test]
async fn loads_on_demand_and_reuses_an_immutable_key() {
    let (vault, keys) = rig();
    vault.allow(1, HEX);
    assert!(vault.gets().is_empty());
    let key = keys.key(1).await.unwrap();
    assert_eq!(key.id, 1);
    assert_eq!(key.bytes(), BYTES);
    vault.records.lock().unwrap().clear();
    assert_eq!(keys.key(1).await.unwrap().bytes(), BYTES);
    assert_eq!(vault.gets(), ["opaque:broca-deployment:1"]);
    assert_eq!(vault.lists.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn rejects_short_and_long_values() {
    let (vault, keys) = rig();
    vault.allow(1, &HEX[..63]);
    vault.allow(2, &format!("{HEX}0"));
    assert_eq!(keys.key(1).await.unwrap_err(), KeyError::Broken);
    assert_eq!(keys.key(2).await.unwrap_err(), KeyError::Broken);
}

#[tokio::test]
async fn rejects_uppercase_hex() {
    let (vault, keys) = rig();
    vault.allow(1, &HEX.to_ascii_uppercase());
    assert_eq!(keys.key(1).await.unwrap_err(), KeyError::Broken);
}

#[tokio::test]
async fn rejects_non_hex_at_the_end_of_an_otherwise_valid_key() {
    let (vault, keys) = rig();
    vault.allow(1, &format!("{}g", &HEX[..63]));
    assert_eq!(keys.key(1).await.unwrap_err(), KeyError::Broken);
}

#[tokio::test(start_paused = true)]
async fn grant_recovers_only_after_thirty_seconds_and_only_on_demand() {
    let (vault, keys) = rig();
    assert_eq!(keys.key(1).await.unwrap_err(), KeyError::Unavailable);
    vault.allow(1, HEX);

    advance(Duration::from_millis(29_999)).await;
    assert_eq!(keys.key(1).await.unwrap_err(), KeyError::Unavailable);
    assert_eq!(vault.gets().len(), 1);
    advance(Duration::from_millis(1)).await;
    assert_eq!(vault.gets().len(), 1);

    assert_eq!(keys.key(1).await.unwrap().bytes(), BYTES);
    assert_eq!(vault.gets().len(), 2);
}

#[tokio::test]
async fn exact_numbers_do_not_use_a_neighbor_even_if_it_is_cached() {
    let (vault, keys) = rig();
    vault.allow(1, HEX);
    vault.allow(3, OTHER);
    assert_eq!(keys.key(1).await.unwrap().bytes(), BYTES);
    assert_eq!(keys.key(2).await.unwrap_err(), KeyError::Unavailable);
    let third = keys.key(3).await.unwrap();
    assert_eq!(third.id, 3);
    assert_eq!(third.bytes(), &[b'0'; 32]);
    assert_eq!(
        vault.gets(),
        [
            "opaque:broca-deployment:1",
            "opaque:broca-deployment:2",
            "opaque:broca-deployment:3",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn simultaneous_callers_share_one_read() {
    let (vault, keys) = rig();
    vault.allow(2, HEX);
    let gate = vault.hold_get(2);

    let mut first = std::pin::pin!(keys.key(2));
    assert!(poll!(&mut first).is_pending());
    let mut second = std::pin::pin!(keys.key(2));
    assert!(poll!(&mut second).is_pending());
    assert_eq!(vault.gets(), ["opaque:broca-deployment:2"]);

    gate.add_permits(1);
    assert_eq!(first.await.unwrap().bytes(), BYTES);
    assert_eq!(second.await.unwrap().bytes(), BYTES);
    assert_eq!(vault.gets().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn pending_vault_read_does_not_block_cached_key() {
    let (vault, keys) = rig();
    vault.allow(1, HEX);
    keys.key(1).await.unwrap();
    let _gate = vault.hold_get(2);
    let mut blocked = std::pin::pin!(keys.key(2));
    assert!(poll!(&mut blocked).is_pending());
    let cached = keys
        .key(1)
        .now_or_never()
        .expect("cached key waited on I/O");
    assert_eq!(cached.unwrap().bytes(), BYTES);
}

#[tokio::test]
async fn new_part_uses_lowest_readable_number_and_reuses_the_choice() {
    let (vault, keys) = rig();
    vault.list("1", "report");
    vault.list("10", "read");
    vault.list("2", "read");
    for malformed in ["0", "001", "+1", "1:other", "18446744073709551616"] {
        vault.list(malformed, "read");
    }
    vault.listing.lock().unwrap().push(ListedCredential {
        id: "opaque:other:1".into(),
        operations: vec!["read".into()],
        ..ListedCredential::default()
    });
    vault.allow(2, HEX);
    vault.allow(10, OTHER);

    let key = keys.key_for_new_part().await.unwrap();
    assert_eq!(key.id, 2);
    assert_eq!(key.bytes(), BYTES);
    vault.list("1", "read");
    vault.allow(1, OTHER);
    assert_eq!(keys.key_for_new_part().await.unwrap().id, 2);
    assert_eq!(vault.gets(), ["opaque:broca-deployment:2"]);
    assert_eq!(vault.lists.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn parallel_new_part_requests_share_the_listing_and_the_read() {
    let (vault, keys) = rig();
    vault.list("1", "read");
    vault.allow(1, HEX);
    let gate = Arc::new(Semaphore::new(0));
    *vault.held_list.lock().unwrap() = Some(gate.clone());

    let mut first = std::pin::pin!(keys.key_for_new_part());
    assert!(poll!(&mut first).is_pending());
    let mut second = std::pin::pin!(keys.key_for_new_part());
    assert!(poll!(&mut second).is_pending());
    assert_eq!(vault.lists.load(Ordering::SeqCst), 1);

    gate.add_permits(1);
    assert_eq!(first.await.unwrap().bytes(), BYTES);
    assert_eq!(second.await.unwrap().bytes(), BYTES);
    assert_eq!(vault.gets(), ["opaque:broca-deployment:1"]);
}

#[tokio::test(start_paused = true)]
async fn unavailable_selection_backs_off_until_a_grant_is_visible() {
    let (vault, keys) = rig();
    assert_eq!(
        keys.key_for_new_part().await.unwrap_err(),
        KeyError::Unavailable
    );
    vault.list("2", "read");
    vault.allow(2, HEX);
    advance(Duration::from_millis(29_999)).await;
    assert_eq!(
        keys.key_for_new_part().await.unwrap_err(),
        KeyError::Unavailable
    );
    assert_eq!(vault.lists.load(Ordering::SeqCst), 1);
    assert!(vault.gets().is_empty());
    advance(Duration::from_millis(1)).await;
    assert_eq!(keys.key_for_new_part().await.unwrap().id, 2);
    assert_eq!(vault.lists.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn failure_reading_the_selected_number_is_not_a_signal_to_use_a_higher_number() {
    let (vault, keys) = rig();
    vault.list("2", "read");
    vault.list("1", "read");
    vault.allow(2, HEX);
    assert_eq!(
        keys.key_for_new_part().await.unwrap_err(),
        KeyError::Unavailable
    );
    assert_eq!(vault.gets(), ["opaque:broca-deployment:1"]);
}

#[tokio::test(start_paused = true)]
async fn both_scoped_vault_calls_have_a_five_second_budget() {
    let (vault, keys) = rig();
    let _gate = vault.hold_get(1);
    let start = Instant::now();
    assert_eq!(keys.key(1).await.unwrap_err(), KeyError::Unavailable);
    assert_eq!(start.elapsed(), Duration::from_secs(5));
    *vault.held_list.lock().unwrap() = Some(Arc::new(Semaphore::new(0)));
    let start = Instant::now();
    assert_eq!(
        keys.key_for_new_part().await.unwrap_err(),
        KeyError::Unavailable
    );
    assert_eq!(start.elapsed(), Duration::from_secs(5));
}

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<String>>>);

impl crate::test_tracing::Capture for Logs {
    fn event(&self, event: &tracing::Event<'_>) {
        if event.metadata().target() != "archive_key" {
            return;
        }
        struct Fields(String);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn fmt::Debug) {
                use fmt::Write;
                write!(self.0, " {}={value:?}", field.name()).unwrap();
            }
        }
        let mut fields = Fields(String::new());
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }
}

fn assert_no_material(text: &str) {
    assert!(!text.contains(HEX), "printed the key's hex text");
    assert!(
        !text.contains(&HEX.to_ascii_uppercase()),
        "printed uppercase hex"
    );
    assert!(
        !text.contains(std::str::from_utf8(BYTES).unwrap()),
        "printed the decoded key"
    );
    assert!(
        !text.contains(&format!("{BYTES:?}")),
        "printed the key as a byte array"
    );
}

#[tokio::test]
async fn debug_and_error_text_do_not_print_material() {
    let (vault, keys) = rig();
    vault.allow(1, HEX);
    vault.allow(2, &HEX.to_ascii_uppercase());
    *vault.refusal_detail.lock().unwrap() = HEX.into();
    let key = keys.key(1).await.unwrap();
    let broken = keys.key(2).await.unwrap_err();
    let unavailable = keys.key(3).await.unwrap_err();
    assert_no_material(&format!(
        "{keys:?} {key:?} {broken:?} {broken} {unavailable:?} {unavailable}"
    ));
}

#[tokio::test(start_paused = true)]
async fn logs_each_load_once_per_attempt_without_printing_material() {
    let logs = Logs::default();
    let _capture = crate::test_tracing::enter(logs.clone());
    let (vault, keys) = rig();
    *vault.refusal_detail.lock().unwrap() = HEX.into();
    assert!(keys.key(1).await.is_err());
    assert!(keys.key(1).await.is_err());
    advance(Duration::from_secs(30)).await;
    vault.allow(1, HEX);
    assert!(keys.key(1).await.is_ok());
    assert!(keys.key(1).await.is_ok());
    vault.allow(2, &HEX.to_ascii_uppercase());
    assert!(keys.key(2).await.is_err());

    let lines = logs.0.lock().unwrap();
    assert_eq!(lines.len(), 3);
    for (line, id, message) in [
        (&lines[0], 1, "could not load an archive key"),
        (&lines[1], 1, "loaded an archive key"),
        (&lines[2], 2, "could not load an archive key"),
    ] {
        assert_no_material(line);
        assert!(line.contains(&format!(" id={id}")));
        assert!(line.contains(message));
    }
    assert!(lines[0].contains("unavailable"));
    assert!(lines[2].contains("lowercase hex"));
}

/// The files are written under the lowest number, and opened under any number that the vault
/// still gives.
#[tokio::test]
async fn the_ring_writes_with_the_lowest_key_and_reads_with_every_one() {
    let vault = Arc::new(StandIn::default());
    for id in [3, 2] {
        vault.allow(id, if id == 2 { HEX } else { OTHER });
        vault.list(&id.to_string(), "read");
    }
    let keys = ArchiveKeys::new(vault);
    let ring = thalamus_harness_archive::no_keys();
    keys.load(&ring, false).await.unwrap();
    assert_eq!(ring.write_key_state(), (Some(2), true));
    assert!(!ring.has_key(3));
    keys.load(&ring, true).await.unwrap();
    assert_eq!(ring.write_key_state(), (Some(2), true));
    assert!(ring.has_key(3));

    let locked = ArchiveKeys::new(Arc::new(StandIn::default()));
    for every in [false, true] {
        let ring = thalamus_harness_archive::no_keys();
        assert!(locked.load(&ring, every).await.is_err());
        assert!(!ring.has_loaded_keys());
    }
}
