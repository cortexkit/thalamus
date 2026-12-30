use super::{layout::Layout, ChangeMark, Error, Result};
use crate::host_db::{self, FileIdentity, Reader};
use rusqlite::{Connection, OptionalExtension};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const IDLE: Duration = Duration::from_secs(5 * 60);
static NEXT_EPOCH: AtomicU64 = AtomicU64::new(1);

pub(super) struct Store {
    requested: PathBuf,
    blob_directory: Option<PathBuf>,
    identity: FileIdentity,
    state: Mutex<State>,
    #[cfg(any(test, feature = "test-seams"))]
    pub(super) hydrations: std::sync::atomic::AtomicUsize,
}

struct State {
    open: Option<Open>,
    epoch: u64,
    last_use: Instant,
    reaper: bool,
}

struct Open {
    reader: Reader,
    layout: Option<(i64, Layout)>,
}

impl Store {
    pub(super) fn open(path: &Path, blob_directory: Option<&Path>) -> Result<Arc<Self>> {
        let requested = absolute(path)?;
        let blob_directory = blob_directory.map(absolute).transpose()?;
        let reader = host_db::open_readonly(&requested).map_err(named)?;
        let identity = identity(&reader)?;
        let store = Arc::new(Self {
            requested,
            blob_directory,
            identity,
            state: Mutex::new(State {
                open: Some(Open {
                    reader,
                    layout: None,
                }),
                epoch: epoch(),
                last_use: Instant::now(),
                reaper: false,
            }),
            #[cfg(any(test, feature = "test-seams"))]
            hydrations: Default::default(),
        });
        store.read(|_, _, _| Ok(()))?;
        Ok(store)
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub(super) fn count_hydration(&self) {
        self.hydrations.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn read<T>(
        self: &Arc<Self>,
        op: impl FnOnce(&Connection, &Layout, u64) -> crate::host_db::Result<T>,
    ) -> Result<T> {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if state
            .open
            .as_ref()
            .is_some_and(|open| open.reader.validate().is_err())
        {
            state.open = None;
        }
        if state.open.is_none() {
            let reader = host_db::open_readonly(&self.requested).map_err(named)?;
            if identity(&reader)? != self.identity {
                return Err(Error::new(
                    "opencode_database_replaced",
                    "open a new store handle",
                ));
            }
            state.open = Some(Open {
                reader,
                layout: None,
            });
            state.epoch = epoch();
        }
        let current_epoch = state.epoch;
        let Open { reader, layout } = state.open.as_mut().expect("connection is open");
        #[cfg(test)]
        super::tests::count_page();
        let result = reader.read(|conn| {
            let tx = conn.unchecked_transaction()?;
            // Reading main first pins this page's snapshot before sampling data_version.
            let schema_version =
                tx.query_row("PRAGMA main.schema_version", [], |row| row.get(0))?;
            if layout
                .as_ref()
                .is_none_or(|(version, _)| *version != schema_version)
            {
                *layout = Some((
                    schema_version,
                    Layout::read(&tx, &self.requested, self.blob_directory.as_deref())?,
                ));
            }
            op(
                &tx,
                &layout.as_ref().expect("layout was read").1,
                current_epoch,
            )
        });
        state.last_use = Instant::now();
        match result {
            Ok(value) => {
                if let Err(error) = self.arm_reaper(&mut state) {
                    state.open = None;
                    return Err(error);
                }
                Ok(value)
            }
            Err(error) => {
                if !state.reaper {
                    state.open = None;
                }
                Err(named(error))
            }
        }
    }

    fn arm_reaper(self: &Arc<Self>, state: &mut State) -> Result<()> {
        if state.reaper {
            return Ok(());
        }
        let store = Arc::downgrade(self);
        std::thread::Builder::new()
            .name("opencode-store-idle".into())
            .spawn(move || {
                let mut delay = IDLE;
                loop {
                    std::thread::sleep(delay);
                    let Some(store) = store.upgrade() else {
                        return;
                    };
                    let mut state = store.state.lock().unwrap_or_else(|p| p.into_inner());
                    delay = IDLE.saturating_sub(state.last_use.elapsed());
                    if delay.is_zero() {
                        state.open = None;
                        state.reaper = false;
                        return;
                    }
                }
            })
            .map_err(|error| named(error.into()))?;
        state.reaper = true;
        Ok(())
    }
}

fn absolute(path: &Path) -> Result<PathBuf> {
    if path.is_absolute() {
        Ok(path.to_owned())
    } else {
        Ok(std::env::current_dir()
            .map_err(|error| named(error.into()))?
            .join(path))
    }
}

fn epoch() -> u64 {
    NEXT_EPOCH.fetch_add(1, Ordering::Relaxed)
}

fn identity(reader: &Reader) -> Result<FileIdentity> {
    reader.file_identity().ok_or_else(|| {
        Error::new(
            "opencode_database_unreadable",
            "database identity is missing",
        )
    })
}

fn named(error: crate::Error) -> Error {
    match error.downcast::<Error>() {
        Ok(error) => *error,
        Err(error) => {
            let detail = error.to_string();
            let code = match detail.as_str() {
                "database_wal_pair_incomplete" => "database_wal_pair_incomplete",
                "database_read_busy" => "database_read_busy",
                _ if error
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) =>
                {
                    "opencode_database_missing"
                }
                _ if error
                    .downcast_ref::<rusqlite::Error>()
                    .and_then(rusqlite::Error::sqlite_error_code)
                    .is_some_and(|code| {
                        matches!(
                            code,
                            rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
                        )
                    }) =>
                {
                    "database_read_busy"
                }
                _ => "opencode_database_unreadable",
            };
            Error::new(code, detail)
        }
    }
}

pub(super) fn mark(
    conn: &Connection,
    layout: &Layout,
    epoch: u64,
    id: &str,
) -> crate::host_db::Result<ChangeMark> {
    let event_seq = if layout.event_counter {
        conn.query_row(
            "SELECT seq FROM event_sequence WHERE aggregate_id=?1",
            [id],
            |row| row.get(0),
        )
        .optional()?
    } else {
        None
    };
    let data_version = conn.query_row("PRAGMA main.data_version", [], |row| row.get(0))?;
    Ok(ChangeMark {
        epoch,
        event_seq,
        has_event_counter: layout.event_counter,
        data_version,
    })
}
