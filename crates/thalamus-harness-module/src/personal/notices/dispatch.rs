use super::{db, now, Answer, Apps, Handover, HANDOVER, MODES};
use crate::{
    personal::{
        intake::pi,
        live::{Live, Store},
        AppRequestError, AppRoute, BeforeSend,
    },
    runner::{
        host::HostState, person_store::OpenCodeStore, store::harness_content::ContentLocator,
    },
};
use cortexkit_role_llm_runner::delivery_order::{self, Boundary, Mode};
use futures_util::{stream, StreamExt};
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    path::Path,
    sync::Arc,
    time::Duration,
};
use thalamus_harness::process_identity::proven_gone;

const RETRY: Duration = Duration::from_secs(30);
const APP_WAIT: Duration = Duration::from_secs(5);

pub(super) async fn serve(apps: Arc<Apps>) {
    let mut tick = tokio::time::interval(RETRY);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = apps.notices_wake() => {},
            _ = tick.tick() => {},
        }
        match db::chats(apps.db(), now()) {
            Ok(chats) => {
                stream::iter(chats).for_each_concurrent(16, |(chat, harness)| {
                    let apps = &apps;
                    async move {
                        if let Err(error) = dispatch(apps, &chat, &harness).await {
                            tracing::debug!(target: "personal", %error, "a chat notice is still waiting");
                        }
                    }
                }).await;
            }
            Err(error) => {
                tracing::warn!(target: "personal", reason=%error.message, "chat notices could not be read")
            }
        }
    }
}

async fn dispatch(apps: &Apps, chat: &str, harness: &str) -> Result<(), crate::Error> {
    let db = apps.db();
    let first = db::waiting(db, chat).map_err(|error| error.message)?;
    let mut windows = apps.notice_windows(chat).await;
    let is_pi = harness == "pi";
    let to_check: HashSet<_> = first
        .iter()
        .filter(|row| row.handing_to.is_some())
        .map(|row| row.message_id.clone())
        .collect();
    if windows.is_empty() && (!is_pi || to_check.is_empty()) {
        return Ok(());
    }
    let reference = crate::runner::route_session_ref(harness, chat);
    let Some(content) = apps
        .runner
        .session(&reference)
        .map_err(|error| error.message)?
        .and_then(|session| session.content)
    else {
        return Ok(());
    };
    let native = match &content {
        ContentLocator::Pi { session, .. } | ContentLocator::PersonOpencode2 { session, .. } => {
            session
        }
        _ => return Ok(()),
    };
    if let ContentLocator::Pi { file, session } = &content {
        if let Some(offset) = first
            .iter()
            .filter(|row| row.handing_to.is_some())
            .map(|row| row.pi_offset.unwrap_or(0))
            .min()
        {
            let (file, session) = (file.clone(), session.clone());
            let offset = u64::try_from(offset)?;
            let disconnected: HashSet<_> = first
                .iter()
                .filter_map(|row| row.handing_to.as_ref().map(|owner| (row, owner)))
                .filter(|(row, owner)| {
                    // Without a verifiable PID, a disconnected window may still hold the
                    // notice. Prefer a possible duplicate to leaving it stuck when another
                    // window is ready. A live route of the owner still excludes all others.
                    row.process_identity.is_none()
                        && !windows.is_empty()
                        && !windows.iter().any(|route| route.process == owner.as_str())
                })
                .map(|(row, _)| row.receipt)
                .collect();
            let identities: Vec<_> = first
                .iter()
                .filter_map(|row| Some((row.receipt, row.process_identity.clone()?)))
                .collect();
            let (observed, gone) = tokio::task::spawn_blocking(move || {
                // Check for death before reading: the process may append just before it exits.
                let mut checked = HashMap::new();
                let gone: HashSet<_> = identities
                    .iter()
                    .filter_map(|(receipt, identity)| {
                        checked
                            .entry((identity.pid, identity.start.as_str()))
                            .or_insert_with(|| proven_gone(identity))
                            .then_some(*receipt)
                    })
                    .collect();
                Ok::<_, crate::Error>((
                    pi::notices::entries(&file, &session, offset, &to_check)?,
                    gone,
                ))
            })
            .await??;
            windows = apps.notice_windows(chat).await;
            for row in &first {
                if let Some(id) = observed.entries.get(&row.message_id) {
                    db::delivered(db, row.receipt, id).map_err(|error| error.message)?;
                } else if row.window_closed
                    || gone.contains(&row.receipt)
                    || disconnected.contains(&row.receipt)
                        && !windows.is_empty()
                        && !windows
                            .iter()
                            .any(|route| Some(route.process.as_str()) == row.handing_to.as_deref())
                {
                    db::unhand(db, row.receipt).map_err(|error| error.message)?;
                }
            }
            // Record entries before advancing: a restart between those writes must be able
            // to see every entry whose receipt still says pending.
            db::advance_pi(db, chat, i64::try_from(observed.end)?)
                .map_err(|error| error.message)?;
        }
    }
    let Some(newest) = windows.first() else {
        return Ok(());
    };
    let pi_file = match &content {
        ContentLocator::Pi { file, .. } => Some(file.as_path()),
        _ => None,
    };
    let live = apps.person.chat(chat);
    let live = match live {
        Some(live) => live,
        None => Arc::new(Live::new(match &content {
            ContentLocator::Pi { file, session } => Store::Pi(pi::PiChat::new(file, session)),
            ContentLocator::PersonOpencode2 {
                database,
                blobs,
                session,
            } => {
                let store = OpenCodeStore::open_with_blob_directory(database, blobs)?;
                Store::OpenCode(store.chat(session))
            }
            _ => return Ok(()),
        })),
    };
    for row in db::waiting(db, chat).map_err(|error| error.message)? {
        let route = match (is_pi, row.handing_to.as_deref()) {
            (true, Some(owner)) => match windows.iter().find(|route| route.process == owner) {
                Some(route) if !row.window_closed => route,
                _ => continue,
            },
            _ => newest,
        };
        let boundary = match live.state().await {
            HostState::Idle => Boundary::default().with_idle(),
            HostState::Busy => Boundary::default().with_run_in_progress(),
            _ => break,
        };
        let mut modes: Vec<Mode> = serde_json::from_str(&row.modes)?;
        modes.retain(|mode| MODES.contains(mode));
        if delivery_order::choose(&modes, &boundary).is_none() {
            continue;
        }
        // Also while a turn runs: it can end before the app has the notice, and the model would
        // then hear of it only with the person's next message.
        let start = modes.contains(&Mode::IdleStart);
        if !offer(db, route, native, row, pi_file, start).await? {
            break;
        }
    }
    Ok(())
}

async fn offer(
    db: &Arc<cortexkit_store::SqliteStore>,
    route: &Arc<AppRoute>,
    native: &str,
    row: db::Stored,
    pi_file: Option<&Path>,
    start: bool,
) -> Result<bool, crate::Error> {
    let Some(text) = &row.text else {
        return Ok(true);
    };
    let body = json!(Handover {
        session_id: native,
        message_id: &row.message_id,
        text,
        label: Some(&row.label),
        source: &row.source,
        start,
    });
    let receipt = row.receipt;
    let pi_offset = match (pi_file, row.pi_offset) {
        (Some(file), None) => {
            let (file, session) = (file.to_owned(), native.to_owned());
            let end =
                tokio::task::spawn_blocking(move || pi::notices::end(&file, &session)).await??;
            Some(i64::try_from(end)?)
        }
        (_, offset) => offset,
    };
    let before: BeforeSend = {
        let (db, route) = (db.clone(), route.clone());
        let native = native.to_owned();
        Box::new(move || {
            let queued = route
                .notice_while_open(&native)
                .ok_or(AppRequestError::Canceled)?;
            match db::hand(
                &db,
                receipt,
                &route.process,
                pi_offset,
                pi_offset.and(route.identity.get()),
            ) {
                Ok(true) => Ok(queued),
                Ok(false) => Err(AppRequestError::Canceled),
                Err(_) => Err(AppRequestError::Invalid),
            }
        })
    };
    let answer = route
        .notice
        .request(HANDOVER, body, APP_WAIT, Some(before))
        .await;
    let resume = match answer {
        Ok(body) => match serde_json::from_value(body) {
            Ok(Answer::In) if pi_file.is_none() => {
                db::delivered(db, receipt, &row.message_id).map_err(|error| error.message)?;
                true
            }
            Ok(Answer::Handed) if pi_file.is_some() => true,
            Ok(Answer::Gone) => {
                db::gone(db, receipt).map_err(|error| error.message)?;
                true
            }
            Ok(Answer::Later) if pi_file.is_none() || row.handing_to.is_none() => {
                db::unhand(db, receipt).map_err(|error| error.message)?;
                false
            }
            _ => false,
        },
        Err(AppRequestError::Remote(error))
            if (error["unsent"] == Value::Bool(true)
                || error["detail"]["unsent"] == Value::Bool(true))
                && row.handing_to.is_none() =>
        {
            db::unhand(db, receipt).map_err(|error| error.message)?;
            false
        }
        Err(_) => false,
    };
    Ok(resume)
}
