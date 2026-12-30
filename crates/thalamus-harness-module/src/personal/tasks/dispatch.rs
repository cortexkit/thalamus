use super::super::AppRequestError;
use super::{db, failure, models::Inventory, Apps, Chat, Question, Refusal, Window, PLUGIN_BUDGET};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::task::JoinSet;

const PER_PROCESS: usize = 4;
const STOP_NOTICES: usize = 16;
const RECONNECT_MS: i64 = 120_000;
const KEEP_MS: i64 = 86_400_000;

pub(super) struct Work {
    pub receipt: i64,
    pub window: Window,
    pub question: Question,
    pub chat: Chat,
}

pub(super) fn now() -> i64 {
    i64::try_from(crate::now().0).unwrap_or(i64::MAX)
}

pub(in super::super) fn startup(apps: &Apps) -> Result<(), Refusal> {
    let now = now();
    db::startup(&apps.db, now.saturating_add(RECONNECT_MS), now)?;
    db::prune(&apps.db, now.saturating_sub(KEEP_MS))?;
    Ok(())
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Process(String, String);

impl From<&Window> for Process {
    fn from(window: &Window) -> Self {
        Self(window.harness.clone(), window.process.clone())
    }
}

pub(in super::super) async fn serve(apps: Arc<Apps>) {
    let mut changes = apps.tasks.changes.subscribe();
    let mut jobs = JoinSet::new();
    let mut stopping = JoinSet::new();
    let mut stop_after = BTreeMap::<i64, i64>::new();
    let mut notices = BTreeSet::new();
    let mut active = BTreeMap::<i64, (Process, Arc<AtomicBool>)>::new();
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = changes.changed() => {},
            _ = tick.tick() => {
                if db::prune(&apps.db, now().saturating_sub(KEEP_MS)).is_ok_and(|n| n != 0) {
                    apps.tasks.changed();
                }
            }
            Some(Ok(receipt)) = jobs.join_next(), if !jobs.is_empty() => {
                active.remove(&receipt);
            }
            Some(Ok(receipt)) = stopping.join_next(), if !stopping.is_empty() => {
                notices.remove(&receipt);
            }
        }
        let mut occupied = BTreeMap::<Process, usize>::new();
        let mut preparing = BTreeSet::new();
        for (process, sent) in active.values() {
            *occupied.entry(process.clone()).or_default() += 1;
            if !sent.load(Ordering::Acquire) {
                preparing.insert(process.clone());
            }
        }
        let now = now();
        stop_after.retain(|_, retry| *retry > now);
        let stops = db::stops(&apps.db).unwrap_or_default();
        let recovering = db::recovering(&apps.db).unwrap_or_default();
        let mut state = apps.tasks.state();
        for row in stops {
            if stopping.len() >= STOP_NOTICES {
                break;
            }
            if notices.contains(&row.receipt) || stop_after.contains_key(&row.receipt) {
                continue;
            }
            // A stop must go behind a question already committed to the route's queue.
            if active
                .get(&row.receipt)
                .is_some_and(|(_, sent)| !sent.load(Ordering::Acquire))
            {
                continue;
            }
            let Some(route) = state
                .windows
                .iter()
                .rev()
                .filter(|window| window.matches(&row))
                .find_map(Window::live)
            else {
                continue;
            };
            let receipt = row.receipt;
            notices.insert(receipt);
            stop_after.insert(receipt, now.saturating_add(5_000));
            let db = apps.db.clone();
            stopping.spawn(async move {
                let result = route
                    .notice
                    .request(
                        "personal_app/task_ended",
                        json!({"conversation":row.conversation}),
                        PLUGIN_BUDGET,
                        None,
                    )
                    .await;
                if result.is_ok() {
                    let _ = db::stopped(&db, receipt);
                }
                receipt
            });
        }
        for row in recovering {
            if active.contains_key(&row.receipt) {
                continue;
            }
            if row.recover_by.is_some_and(|deadline| deadline <= now) {
                let result = failure(&row.id, "interrupted", "maybe");
                if db::finish(&apps.db, row.receipt, &result, now).is_ok() {
                    apps.tasks.changed();
                }
                continue;
            }
            let Some(window) = state
                .windows
                .iter()
                .rev()
                .find(|window| window.matches(&row) && window.live().is_some())
                .cloned()
            else {
                continue;
            };
            let process = Process::from(&window);
            let slots = occupied.entry(process.clone()).or_default();
            if *slots < PER_PROCESS {
                *slots += 1;
                active.insert(row.receipt, (process, Arc::new(AtomicBool::new(true))));
                let apps = apps.clone();
                jobs.spawn(async move {
                    let receipt = row.receipt;
                    resume(&apps, row, window).await;
                    receipt
                });
            }
        }
        let mut later = std::mem::take(&mut state.pending);
        while let Some(work) = later.pop_front() {
            let process = Process::from(&work.window);
            let slots = occupied.entry(process.clone()).or_default();
            if *slots >= PER_PROCESS || preparing.contains(&process) {
                state.pending.push_back(work);
                continue;
            }
            *slots += 1;
            preparing.insert(process.clone());
            let sent = Arc::new(AtomicBool::new(false));
            active.insert(work.receipt, (process, sent.clone()));
            let apps = apps.clone();
            jobs.spawn(async move {
                let receipt = work.receipt;
                start(&apps, work, sent).await;
                receipt
            });
        }
    }
}

async fn start(apps: &Apps, work: Work, sent: Arc<AtomicBool>) {
    let Work {
        receipt,
        window,
        question,
        chat,
    } = work;
    let task_id = question.task_id.clone();
    let id = task_id.as_str();
    let Some(route) = window.live() else {
        return finish(apps, receipt, failure(id, "app_closed", "no"));
    };
    let inventory = match Inventory::read(&route).await {
        Ok(inventory) => inventory,
        Err(AppRequestError::Closed) => {
            return finish(apps, receipt, failure(id, "app_closed", "no"))
        }
        Err(_) => return finish(apps, receipt, failure(id, "model_unavailable_now", "no")),
    };
    let Ok(key) = db::key(&apps.db) else {
        return finish(apps, receipt, failure(id, "failed", "no"));
    };
    let Some(raw_sign_in) = inventory.local_sign_in(&key, &window.profile, &question.entry) else {
        return finish(apps, receipt, failure(id, "model_unavailable_now", "no"));
    };
    let mut entry = json!(&question.entry);
    entry["sign_in"] = raw_sign_in;
    drop(inventory);
    let params = json!({
        "task_id":id,"conversation":question.conversation,"entry":entry,"system":question.system,"chat":chat.native,
        "messages":question.messages,"max_output_tokens":question.max_output_tokens,"ms":question.timeout_ms,
    });
    let db = apps.db.clone();
    let handoff = sent.clone();
    let changes = apps.tasks.changes.clone();
    let limit = Duration::from_millis(question.timeout_ms) + PLUGIN_BUDGET;
    drop(question);
    let answer = route
        .notice
        .request(
            "personal_app/task",
            params,
            limit,
            Some(Box::new(move || {
                // Record that the app may have the question before writing it to the route.
                // A crash between those steps cannot prove that the model never worked.
                let now = now();
                if !db::handed(
                    &db,
                    receipt,
                    now,
                    now.saturating_add(i64::try_from(limit.as_millis()).unwrap_or(i64::MAX)),
                )
                .map_err(|_| AppRequestError::Invalid)?
                {
                    return Err(AppRequestError::Canceled);
                }
                Ok(Box::new(move || {
                    handoff.store(true, Ordering::Release);
                    changes.send_replace(());
                }))
            })),
        )
        .await;
    settled(apps, receipt, id, sent.load(Ordering::Acquire), answer);
}

async fn resume(apps: &Apps, row: db::Stored, window: Window) {
    let Some(route) = window.live() else { return };
    let remaining = row.answer_by.unwrap_or_default().saturating_sub(now());
    let limit =
        Duration::from_millis(u64::try_from(remaining).unwrap_or_default()).max(PLUGIN_BUDGET);
    let answer = route
        .notice
        .request(
            "personal_app/task",
            json!({
                "task_id":row.id,"conversation":row.conversation,"only_result":true,
            }),
            limit,
            None,
        )
        .await;
    settled(apps, row.receipt, &row.id, true, answer);
}

fn settled(
    apps: &Apps,
    receipt: i64,
    id: &str,
    sent: bool,
    answer: Result<Value, AppRequestError>,
) {
    let started = if sent { "maybe" } else { "no" };
    let result = match answer {
        Ok(body) => plugin_result(id, body),
        Err(AppRequestError::Closed) if sent => {
            let _ = db::recover_by(&apps.db, receipt, now().saturating_add(RECONNECT_MS));
            return;
        }
        Err(AppRequestError::Closed) => failure(id, "app_closed", started),
        Err(AppRequestError::TimedOut) => failure(id, "timed_out", started),
        Err(AppRequestError::Canceled) => return,
        Err(AppRequestError::Remote(body)) => {
            // Only recognize the fixed error kind; the body can contain private text.
            let code = if body["code"] == "interrupted" {
                "interrupted"
            } else {
                "failed"
            };
            failure(id, code, started)
        }
        Err(AppRequestError::Invalid) => failure(id, "failed", started),
    };
    finish(apps, receipt, result);
}

fn finish(apps: &Apps, receipt: i64, result: Value) {
    if db::finish(&apps.db, receipt, &result, now()).is_ok() {
        tracing::debug!(target: "personal", "recorded a background task result");
        apps.tasks.changed();
    }
}

#[derive(Deserialize, serde::Serialize)]
struct Usage {
    input: u64,
    output: u64,
    cache_read: u64,
    cache_write: u64,
}

#[derive(Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
enum PluginResult {
    Done {
        text: String,
        cut: bool,
        usage: Usage,
    },
    Failed {
        code: String,
        started: String,
        retry_after_ms: Option<u64>,
    },
}

fn plugin_result(id: &str, body: Value) -> Value {
    match serde_json::from_value(body) {
        Ok(PluginResult::Done { text, cut, usage }) => json!({
            "task_id":id,"state":"done","text":text,"cut":cut,"usage":usage,
        }),
        Ok(PluginResult::Failed {
            code,
            started,
            retry_after_ms,
        }) => {
            let code = match code.as_str() {
                code @ ("model_unavailable_now"
                | "sign_in"
                | "limit"
                | "too_long"
                | "content_refused"
                | "refused"
                | "offline"
                | "overloaded"
                | "timed_out"
                | "ended"
                | "interrupted") => code,
                _ => "failed",
            };
            let mut answer = failure(
                id,
                code,
                if started == "no" && code != "interrupted" {
                    "no"
                } else {
                    "maybe"
                },
            );
            if let Some(after) = retry_after_ms.filter(|_| code == "limit") {
                answer["retry_after_ms"] = json!(after);
            }
            answer
        }
        Err(_) => failure(id, "failed", "maybe"),
    }
}
