use super::{Connect, Connection, Failure, SessionScope};
use std::sync::atomic::{AtomicU64, Ordering};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use thalamus_harness::contract::ScopeId;
use tokio::{sync::watch, task::AbortHandle, time::Instant};

const CAPACITY: usize = 64;
const IDLE: Duration = Duration::from_secs(60);

#[derive(Clone, Default)]
pub(super) struct Pool(Arc<State>);

#[derive(Default)]
struct State {
    entries: Mutex<BTreeMap<ScopeId, Entry>>,
    changed: watch::Sender<()>,
    order: AtomicU64,
}

enum Entry {
    Opening,
    Open {
        connection: Arc<dyn Connection>,
        users: usize,
        retired: bool,
        idle: Option<Idle>,
    },
}

struct Idle {
    since: Instant,
    order: u64,
    timer: AbortHandle,
}

impl Drop for Idle {
    fn drop(&mut self) {
        self.timer.abort();
    }
}

impl Pool {
    pub(super) async fn acquire(
        &self,
        connector: &dyn Connect,
        scope: &SessionScope,
    ) -> Result<Lease, Failure> {
        let key = scope.ledger_id();
        let mut changed = self.0.changed.subscribe();
        loop {
            let opening = {
                let mut entries = self.0.entries.lock().unwrap_or_else(|p| p.into_inner());
                if let Some(entry) = entries.get_mut(&key) {
                    if let Entry::Open {
                        connection,
                        users,
                        idle,
                        retired: false,
                    } = entry
                    {
                        if idle.as_ref().is_none_or(|idle| idle.since.elapsed() < IDLE) {
                            *idle = None;
                            *users += 1;
                            return Ok(Lease {
                                pool: self.clone(),
                                key,
                                connection: Some(connection.clone()),
                                keep: false,
                            });
                        }
                        entries.remove(&key);
                    }
                } else if entries.len() == CAPACITY {
                    let oldest = entries
                        .iter()
                        .filter_map(|(key, entry)| match entry {
                            Entry::Open {
                                idle: Some(idle), ..
                            } => Some((idle.order, key)),
                            _ => None,
                        })
                        .min()
                        .map(|(_, key)| key.clone());
                    if let Some(oldest) = oldest {
                        entries.remove(&oldest);
                    }
                }
                if entries.len() < CAPACITY && !entries.contains_key(&key) {
                    entries.insert(key.clone(), Entry::Opening);
                    Some(Lease {
                        pool: self.clone(),
                        key: key.clone(),
                        connection: None,
                        keep: false,
                    })
                } else {
                    None
                }
            };
            if let Some(mut lease) = opening {
                let connection = connector.connect().await?;
                lease.connection = Some(connection.clone());
                self.0
                    .entries
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .insert(
                        key,
                        Entry::Open {
                            connection,
                            users: 1,
                            retired: false,
                            idle: None,
                        },
                    );
                self.0.changed.send_replace(());
                return Ok(lease);
            }
            if changed.changed().await.is_err() {
                return Err(Failure::Transport);
            }
        }
    }
}

pub(super) struct Lease {
    pool: Pool,
    key: ScopeId,
    connection: Option<Arc<dyn Connection>>,
    keep: bool,
}

impl Lease {
    pub(super) fn connection(&self) -> &dyn Connection {
        self.connection
            .as_deref()
            .expect("open lease has a connection")
    }

    /// A cancelled or transport-failed call never marks its consumer reusable.
    pub(super) fn keep(&mut self) {
        self.keep = true;
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let state = &self.pool.0;
        let mut entries = state.entries.lock().unwrap_or_else(|p| p.into_inner());
        // Drop this reference first so the slot isn't freed while a caller still
        // holds the connection. A retired connection keeps its slot until all
        // concurrent calls on it have settled.
        drop(self.connection.take());
        match entries.get_mut(&self.key) {
            Some(Entry::Open {
                users,
                retired,
                idle,
                ..
            }) => {
                *retired |= !self.keep;
                *users -= 1;
                if *users != 0 {
                    return;
                }
                if *retired {
                    entries.remove(&self.key);
                } else {
                    let since = Instant::now();
                    let weak = Arc::downgrade(state);
                    let key = self.key.clone();
                    let timer = tokio::spawn(async move {
                        tokio::time::sleep_until(since + IDLE).await;
                        let Some(state) = weak.upgrade() else { return };
                        let mut entries = state.entries.lock().unwrap_or_else(|p| p.into_inner());
                        if matches!(entries.get(&key), Some(Entry::Open { idle: Some(idle), .. }) if idle.since.elapsed() >= IDLE)
                        {
                            entries.remove(&key);
                            state.changed.send_replace(());
                        }
                    });
                    *idle = Some(Idle {
                        since,
                        order: state.order.fetch_add(1, Ordering::Relaxed),
                        timer: timer.abort_handle(),
                    });
                }
            }
            Some(Entry::Opening) => {
                entries.remove(&self.key);
            }
            None => unreachable!("a leased connection keeps its slot"),
        }
        state.changed.send_replace(());
    }
}
