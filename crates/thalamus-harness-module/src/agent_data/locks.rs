//! Reference locks are shared by all agent-data dispatch and background backup
//! on the same module store, whether continuous backup is enabled or disabled.
use super::*;
use cortexkit_store::SqliteStore;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock, Weak},
};

#[derive(Default)]
pub(crate) struct ReferenceLocks {
    references: Mutex<HashMap<String, Weak<Mutex<()>>>>,
    #[cfg(test)]
    pub(crate) acquisitions: Mutex<Option<std::sync::mpsc::Sender<(String, bool)>>>,
}
impl ReferenceLocks {
    pub(crate) fn reference(&self, reference: &str) -> Arc<Mutex<()>> {
        let mut locks = self.references.lock().unwrap();
        locks.retain(|_, lock| lock.strong_count() > 0);
        if let Some(lock) = locks.get(reference).and_then(Weak::upgrade) {
            return lock;
        }
        let lock = Arc::new(Mutex::new(()));
        locks.insert(reference.into(), Arc::downgrade(&lock));
        lock
    }
}
// Weak references let the registry release a per-store lock set after its last
// active dispatcher or background backup releases it.
static STORES: OnceLock<Mutex<HashMap<usize, Weak<ReferenceLocks>>>> = OnceLock::new();
pub(crate) fn for_store(store: &Arc<SqliteStore>) -> Arc<ReferenceLocks> {
    let mut stores = STORES.get_or_init(Mutex::default).lock().unwrap();
    stores.retain(|_, locks| locks.strong_count() > 0);
    let key = Arc::as_ptr(store) as usize;
    if let Some(locks) = stores.get(&key).and_then(Weak::upgrade) {
        return locks;
    }
    let locks = Arc::new(ReferenceLocks::default());
    stores.insert(key, Arc::downgrade(&locks));
    locks
}

pub(crate) fn request<T>(
    ledger: &mut thalamus_harness::Ledger,
    request: &Request,
    run: impl FnOnce(&mut thalamus_harness::Ledger) -> Result<T, ErrorBody>,
) -> Result<T, ErrorBody> {
    if request.op() == role::Op::Status {
        return run(ledger);
    }
    let shared = for_store(ledger.agent_data_store());
    let mut refs: Vec<_> = request
        .refs()
        .into_iter()
        .flatten()
        .map(|r| r.r#ref.clone())
        .collect();
    refs.sort();
    refs.dedup();
    let locks: Vec<_> = refs.iter().map(|r| shared.reference(r)).collect();
    let _guards: Vec<_> = refs
        .iter()
        .zip(&locks)
        .map(|(_reference, l)| {
            // Report actual contention before blocking, so concurrency tests can
            // wait for a competing request rather than guess when it was scheduled.
            #[cfg(test)]
            if let Some(observer) = shared.acquisitions.lock().unwrap().as_ref() {
                let blocked = matches!(l.try_lock(), Err(std::sync::TryLockError::WouldBlock));
                let _ = observer.send((_reference.clone(), blocked));
            }
            if request.op() == role::Op::Activate {
                l.try_lock().map_err(|e| match e {
                    std::sync::TryLockError::WouldBlock => {
                        ErrorBody::new(RefusalCode::Busy, "reference move in progress")
                    }
                    std::sync::TryLockError::Poisoned(_) => ErrorBody::new(
                        RefusalCode::Unavailable,
                        "agent-data reference mutex poisoned",
                    ),
                })
            } else {
                l.lock().map_err(|_| {
                    ErrorBody::new(
                        RefusalCode::Unavailable,
                        "agent-data reference mutex poisoned",
                    )
                })
            }
        })
        .collect::<Result<_, _>>()?;
    run(ledger)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    fn operation(method: &str, session: &str) -> Request {
        Request::decode(method, &json!({"cutId":"0123456789abcdef0123456789abcdef", "refs":[{"ref_kind":"pi-session","ref":thalamus_harness::frozen_ref::frozen_ref("pi","/project",session)}]})).unwrap()
    }
    #[test]
    fn dispatcher_serializes_one_session_but_other_sessions_and_status_proceed_without_backup() {
        let dir = tempfile::tempdir().unwrap();
        let (_, shared) = crate::tests::open(&dir.path().join("module.db"));
        let a = operation("agent_data.abort", "a");
        let b = operation("agent_data.abort", "b");
        let status = operation("agent_data.status", "a");
        let (tx, rx) = std::sync::mpsc::channel();
        let (release, wait) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let held = tx.clone();
            let shared_ref = &shared;
            let a_ref = &a;
            scope.spawn(move || {
                super::super::with_agent_data_handle(shared_ref, |ledger| {
                    request(ledger, a_ref, |_| {
                        held.send("first").unwrap();
                        wait.recv_timeout(std::time::Duration::from_secs(10))
                            .unwrap();
                        Ok(())
                    })
                })
                .unwrap()
            });
            assert_eq!(
                rx.recv_timeout(std::time::Duration::from_secs(3)).unwrap(),
                "first"
            );
            for (request, label) in [(&a, "same"), (&b, "other"), (&status, "status")] {
                let tx = tx.clone();
                scope.spawn(move || {
                    super::super::with_agent_data_handle(shared_ref, |ledger| {
                        self::request(ledger, request, |_| {
                            tx.send(label).unwrap();
                            Ok(())
                        })
                    })
                    .unwrap()
                });
            }
            let first = rx.recv_timeout(std::time::Duration::from_secs(2));
            let second = rx.recv_timeout(std::time::Duration::from_secs(2));
            let blocked = rx.try_recv().is_err();
            release.send(()).unwrap();
            assert_eq!(
                [first.unwrap(), second.unwrap()]
                    .into_iter()
                    .collect::<std::collections::HashSet<_>>(),
                std::collections::HashSet::from(["other", "status"])
            );
            assert!(blocked, "same-session participant I/O overlapped");
            assert_eq!(
                rx.recv_timeout(std::time::Duration::from_secs(3)).unwrap(),
                "same"
            );
        });
    }
}
