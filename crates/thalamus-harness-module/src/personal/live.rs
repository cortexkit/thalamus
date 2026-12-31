//! What the module knows of a chat while a person's app has it open.
use super::intake::pi::PiChat;
use crate::{
    management::OpenModel,
    pi_head::MARKER_DETAIL,
    runner::{
        host::HostState,
        person_store::{Error, OpenCodeChat, RawMessage},
        store::harness_content::Row,
    },
};
use serde_json::Value;
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Mutex, MutexGuard,
    },
    time::Duration,
};
use tokio::time::Instant;

/// How long a wanted marker isn't named again. The app writes it after its running turn, which
/// can take long, and each report in the meantime would ask it for another.
const MARKER_AGAIN: Duration = Duration::from_secs(10 * 60);

/// Where the app keeps the chat.
pub(super) enum Store {
    OpenCode(OpenCodeChat),
    Pi(PiChat),
}

impl Store {
    /// The chat's id in the app.
    pub(super) fn chat_id(&self) -> &str {
        match self {
            Self::OpenCode(chat) => chat.id(),
            Self::Pi(chat) => chat.id(),
        }
    }
}

/// Provider and model.
type ModelName = (String, String);
/// The context, and the largest answer where the app knows it.
type ModelLimits = (u64, Option<u64>);

pub(super) struct Live {
    pub(super) store: Store,
    /// Held while the chat's messages are brought in and a request is planned, so that two
    /// windows of one chat don't do either at the same time.
    pub(super) turn: tokio::sync::Mutex<()>,
    limits: Mutex<HashMap<ModelName, ModelLimits>>,
    /// Whether the app compacts the chat by itself when it gets full, as its last request said.
    compacts: AtomicBool,
    marker: Mutex<Option<Wanted>>,
    #[cfg(test)]
    pub(super) intake_observer: Mutex<Option<IntakeObserver>>,
    /// The id of the chat's newest compaction, when it's known: `Some(None)` for none. `None`
    /// has the next intake look for it.
    compaction: Mutex<Option<Option<String>>>,
    copied_marker: AtomicBool,
    pub(super) side: AtomicBool,
    pub(super) fork_check_running: AtomicBool,
    pub(super) fork: tokio::sync::OnceCell<Option<super::intake::fork::Origin>>,
}

#[cfg(test)]
pub(super) struct IntakeObserver {
    pub(super) largest: std::sync::atomic::AtomicUsize,
    pub(super) stop: bool,
}

struct Wanted {
    id: String,
    named: Option<Instant>,
}

fn locked<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    value.lock().unwrap_or_else(|p| p.into_inner())
}

/// Reads the app's store away from the tasks that answer it.
pub(super) async fn blocking<T: Send + 'static>(
    chat: &OpenCodeChat,
    read: impl FnOnce(&OpenCodeChat) -> Result<T, Error> + Send + 'static,
) -> Result<T, Error> {
    let chat = chat.clone();
    super::finished(
        tokio::task::spawn_blocking(move || read(&chat)).await,
        |detail| Error {
            code: "module_stopping",
            detail,
        },
    )
}

impl Live {
    pub(super) fn new(store: Store) -> Self {
        Self {
            store,
            turn: tokio::sync::Mutex::new(()),
            limits: Mutex::default(),
            compacts: AtomicBool::new(false),
            marker: Mutex::default(),
            #[cfg(test)]
            intake_observer: Mutex::default(),
            compaction: Mutex::default(),
            copied_marker: AtomicBool::new(false),
            side: AtomicBool::new(false),
            fork_check_running: AtomicBool::new(false),
            fork: tokio::sync::OnceCell::new(),
        }
    }

    #[cfg(test)]
    pub(super) fn note_intake_page(&self, rows: usize) -> Result<(), crate::Error> {
        use std::sync::atomic::Ordering;
        if let Some(observer) = &*locked(&self.intake_observer) {
            observer.largest.fetch_max(rows, Ordering::Relaxed);
            if observer.stop {
                return Err("test stopped the intake after one page".into());
            }
        }
        Ok(())
    }

    pub(super) fn limits(&self, model: &OpenModel) -> Option<(u64, Option<u64>)> {
        locked(&self.limits)
            .get(&(model.provider.clone(), model.id.clone()))
            .copied()
    }

    pub(super) fn note_limits(&self, model: &OpenModel, context: u64, output: Option<u64>) {
        locked(&self.limits).insert(
            (model.provider.clone(), model.id.clone()),
            (context, output),
        );
    }

    pub(super) fn note_compacts(&self, compacts: bool) {
        self.compacts.store(compacts, Ordering::Relaxed);
    }

    pub(super) fn compacts(&self) -> bool {
        self.compacts.load(Ordering::Relaxed)
    }

    /// Whether the chat's newest compaction has to be looked for.
    pub(super) fn compaction_unknown(&self) -> bool {
        locked(&self.compaction).is_none()
    }

    pub(super) fn compaction_found(&self, id: Option<String>, copied: bool) {
        self.copied_marker.store(copied, Ordering::Relaxed);
        *locked(&self.compaction) = Some(id);
    }

    pub(super) fn copied_marker(&self) -> bool {
        self.copied_marker.load(Ordering::Relaxed)
    }

    /// Messages left the chat, and its newest compaction can be among them.
    pub(super) fn look_for_compaction(&self) {
        *locked(&self.compaction) = None;
    }

    pub(super) fn want_marker(&self, id: &str) {
        let mut wanted = locked(&self.marker);
        if wanted.as_ref().is_none_or(|wanted| wanted.id != id) {
            *wanted = Some(Wanted {
                id: id.to_owned(),
                named: None,
            });
        }
    }

    /// The marker the app should write now, if one is wanted and wasn't named lately.
    pub(super) fn marker_to_name(&self) -> Option<String> {
        let mut wanted = locked(&self.marker);
        let wanted = wanted.as_mut()?;
        if wanted
            .named
            .is_some_and(|named| named.elapsed() < MARKER_AGAIN)
        {
            return None;
        }
        wanted.named = Some(Instant::now());
        Some(wanted.id.clone())
    }

    /// `rows` were stored: a wanted marker among them needs no naming any more, and a
    /// compaction that isn't the newest known one has to be looked at.
    pub(super) fn stored(&self, rows: &[Value]) {
        for row in rows.iter().filter(|row| row["type"] == "compaction") {
            // Pi writes only finished ones.
            if !matches!(row["status"].as_str(), None | Some("completed")) {
                continue;
            }
            let mut known = locked(&self.compaction);
            if !matches!(&*known, Some(Some(id)) if row["id"] == *id) {
                *known = None;
            }
        }
        let mut wanted = locked(&self.marker);
        if wanted.as_ref().is_some_and(|wanted| {
            rows.iter().any(|row| {
                row["type"] == "compaction"
                    && (row["id"] == wanted.id || row["details"][MARKER_DETAIL] == wanted.id)
            })
        }) {
            *wanted = None;
        }
    }

    pub(super) fn wanted_marker(&self) -> Option<String> {
        locked(&self.marker)
            .as_ref()
            .map(|wanted| wanted.id.clone())
    }

    pub(super) async fn state(&self) -> HostState {
        let chat = match &self.store {
            Store::OpenCode(chat) => chat,
            Store::Pi(chat) => return chat.state().await,
        };
        match blocking(chat, OpenCodeChat::newest).await {
            Ok(Some(newest)) => state_after(&newest),
            Ok(None) => HostState::Idle,
            Err(_) => HostState::Unknown,
        }
    }
}

/// Whether OpenCode still works on a chat that ends with `newest`. It writes an `idle` row at
/// the end of each turn; older versions end a turn with its finished reply.
fn state_after(newest: &RawMessage) -> HostState {
    match newest.kind.as_str() {
        "idle" => HostState::Idle,
        "assistant" if newest.finished => {
            let row: Value = newest
                .json
                .as_ref()
                .ok()
                .and_then(|json| serde_json::from_str(json).ok())
                .unwrap_or_default();
            if row["finish"] == "tool-calls" {
                HostState::Busy
            } else {
                HostState::Idle
            }
        }
        _ => HostState::Busy,
    }
}

/// The ids of the compaction markers among `rows` that have `status`. Pi writes only finished
/// ones, and names a marker that the runner wanted in the entry's details.
pub(super) fn markers(rows: &[Row], status: &str) -> Vec<String> {
    rows.iter()
        .filter(|row| row["type"] == "compaction")
        .filter_map(|row| match row["details"][MARKER_DETAIL].as_str() {
            Some(wanted) => (status == "completed").then_some(wanted),
            None => row["id"].as_str().filter(|_| row["status"] == status),
        })
        .map(str::to_owned)
        .collect()
}
