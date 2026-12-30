//! A real Tracker rolls its daily totals while a Claude Code turn is between paid steps.
use super::*;
use crate::routing_rig::write_json;
use rusqlite::{Connection, OpenFlags};

const HOUR_MS: u64 = 3_600_000;
const DAY_MS: u64 = 24 * HOUR_MS;
const LEAD_MS: u64 = 50_000;
const FIRST_STEP_MS: u64 = 10_000;
const PLACEMENT_NANOS: u64 = 160_000_000;
const INCREMENT_NANOS: u64 = 2_250_000;

struct Midnight {
    wall_ms: u64,
    tracker_ms: u64,
    offset_ms: u64,
    zone: String,
    env: Value,
}

impl Midnight {
    fn schedule() -> Self {
        let now = now_ms();
        let tracker_ms = (now + LEAD_MS).div_ceil(HOUR_MS) * HOUR_MS;
        let library = std::env::var_os("THALAMUS_TRACKER_FAKETIME");
        let offset_s = if library.is_some() {
            (tracker_ms - now - LEAD_MS) / 1000
        } else {
            assert!(
                tracker_ms - now <= 120_000,
                "start 50–120 seconds before a full UTC hour or set THALAMUS_TRACKER_FAKETIME"
            );
            0
        };
        let env = if library.is_some() {
            let library = staged("THALAMUS_TRACKER_FAKETIME", "libfaketime.so.1");
            // Shift only the Tracker's wall clock, never its monotonic timers or the runner's clock.
            json!({"LD_PRELOAD":library,"FAKETIME":format!("+{offset_s}s"),
                   "FAKETIME_DONT_FAKE_MONOTONIC":"1"})
        } else {
            json!({})
        };
        let hour = ((tracker_ms % DAY_MS) / HOUR_MS) as i32;
        let zone = match hour {
            0 => "UTC".into(),
            1..=12 => format!("Etc/GMT+{hour}"),
            _ => format!("Etc/GMT{}", hour - 24),
        };
        Self {
            wall_ms: tracker_ms - offset_s * 1000,
            tracker_ms,
            offset_ms: offset_s * 1000,
            zone,
            env,
        }
    }

    async fn until(&self, delta_ms: i64) {
        let at = self.wall_ms.checked_add_signed(delta_ms).unwrap();
        sleep(Duration::from_millis(at.saturating_sub(now_ms()))).await;
    }

    fn check_expiry(&self, expiry: &Value) {
        let expiry = expiry.as_u64().expect("Tracker hold expiry");
        let now = now_ms();
        let wall_ttl_ms = expiry
            .checked_sub(now)
            .expect("hold already expired for runner");
        let tracker_ttl_ms = wall_ttl_ms.checked_sub(self.offset_ms).unwrap();
        assert!(wall_ttl_ms < 2 * HOUR_MS, "runner hold TTL: {wall_ttl_ms}");
        assert!(
            (1_700_000..=1_860_000).contains(&tracker_ttl_ms),
            "expected a live ~30-minute Tracker hold, got {tracker_ttl_ms} ms"
        );
        trace(
            "hold_expiry",
            json!({"expiry_ms":expiry,"checked_wall_ms":now,
            "runner_ttl_ms":wall_ttl_ms,"tracker_ttl_ms":tracker_ttl_ms}),
        );
    }
}

fn now_ms() -> u64 {
    thalamus_harness_module::now().0
}

fn trace(event: &str, detail: Value) {
    eprintln!(
        "DAY_CHANGE {}",
        json!({"event":event,"wall_ms":now_ms(),"detail":detail})
    );
}

async fn tracker_call(trial: &Trial, method: &str, params: Value) -> Value {
    let ask = json!({"method":method,"params":params});
    let mailbox = trial.rig.root.join("day-change-budget");
    let reply = mailbox.join("reply.json");
    assert!(!reply.exists(), "unread Tracker reply");
    write_json(&mailbox, "request.json", &ask);
    let reply = timeout(Duration::from_secs(5), async {
        while !reply.is_file() {
            sleep(Duration::from_millis(10)).await;
        }
        let body = std::fs::read(&reply).unwrap();
        std::fs::remove_file(reply).unwrap();
        serde_json::from_slice::<Value>(&body).unwrap()
    })
    .await
    .expect("the reserved fixture did not return the Tracker reply");
    trace("tracker_call", json!({"ask":ask,"reply":reply}));
    reply
}

fn write_lock(path: &Path) -> Connection {
    let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE).unwrap();
    connection.busy_timeout(Duration::from_millis(200)).unwrap();
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .expect("take the trial store's writer lock");
    connection
}

async fn seed_grants(midnight: &Midnight, trial: &Trial, seeds: &mut Vec<Value>, slots: &[i64]) {
    for &delta in slots {
        midnight.until(delta).await;
        assert!(
            now_ms() < midnight.wall_ms.checked_add_signed(delta + 500).unwrap(),
            "missed the pre-midnight grant slot"
        );
        let reply = timeout(
            Duration::from_millis(450),
            tracker_call(
                trial,
                "budget.verdict",
                json!({"kind":"model","request_id":format!("midnight-seed-{}", seeds.len()),
                    "credential_id":"unrelated-midnight-seed","est_cost_nanos":1}),
            ),
        )
        .await
        .expect("a seed grant did not answer before the next slot");
        assert_eq!(reply["result"]["decision"], "allow", "{reply}");
        assert!(reply["result"]["hold_id"].is_string(), "{reply}");
        seeds.push(reply["result"]["hold_id"].clone());
    }
}

async fn day_change(locked: bool) {
    let midnight = Midnight::schedule();
    let label = if locked {
        "day-change-locked"
    } else {
        "day-change-control"
    };
    trace(
        "schedule",
        json!({"case":label,"zone":midnight.zone,"offset_ms":midnight.offset_ms,
        "midnight_wall_ms":midnight.wall_ms,"midnight_tracker_ms":midnight.tracker_ms}),
    );
    let trial = Trial::start_day_change(label, midnight.env.clone(), midnight.zone.clone()).await;
    let outage = Outage::warmed(trial, true).await;
    let trial = &outage.trial;
    let status = tracker_call(trial, "spend.limits.status", json!({})).await;
    assert_eq!(status["result"]["time_zone"], midnight.zone, "{status}");
    assert_eq!(
        status["result"]["overall"]["day"]["resets_at_ms"], midnight.tracker_ms,
        "{status}"
    );
    assert!(
        now_ms() + FIRST_STEP_MS <= midnight.wall_ms,
        "rig started too late for midnight"
    );

    midnight.until(-(FIRST_STEP_MS as i64)).await;
    let run = outage.send(true, false).await;
    trial.wait_step_usage(&run, 1).await;
    outage.requests(1);
    let hold = outage.one_hold(None, false).await;
    let routes = lines(&trial.rig.root, "routing.jsonl");
    let (route, placement) = routes
        .iter()
        .skip(outage.warm_routes)
        .find_map(|line| {
            let reply: Value = serde_json::from_str(line["reply"]["response"].as_str()?).ok()?;
            (reply["result"]["budget_hold"]["hold_id"] == hold).then_some((line, reply))
        })
        .expect("Routing's placement");
    trace("routing_placement", json!({"run_id":run,"route":route}));
    // The pinned Routing doesn't advertise the billing capability needed for those
    // runner capabilities. The follow-up asks the Tracker directly.
    let words = route["consumer_capabilities"].as_array().unwrap();
    assert!(!words.contains(&json!("spend-check-wait/v1")), "{route}");
    assert!(
        !words.contains(&json!("account-final-on-resume/v1")),
        "{route}"
    );
    midnight.check_expiry(&placement["result"]["budget_hold"]["expires_at_ms"]);

    // Give the Tracker fresh grants to persist in the old day. None belong to the case turn.
    let mut seeds = Vec::new();
    seed_grants(&midnight, trial, &mut seeds, &[-5_500, -4_500, -3_500]).await;

    midnight.until(-3_000).await;
    let writer = if locked {
        let path = trial.rig.root.join("data/cortexkit/astrocyte/store.db");
        let unlock_at = midnight.wall_ms + 9_000;
        let (ready, acquire) = tokio::sync::oneshot::channel();
        let task = tokio::task::spawn_blocking(move || {
            let connection = write_lock(&path);
            trace("BEGIN IMMEDIATE", Value::Null);
            let _ = ready.send(());
            // A timer releases the trial lock whether or not a budget reply arrives.
            std::thread::sleep(Duration::from_millis(unlock_at.saturating_sub(now_ms())));
            connection.execute_batch("ROLLBACK").unwrap();
            trace("ROLLBACK", Value::Null);
        });
        acquire.await.expect("writer lock was not acquired");
        Some(task)
    } else {
        None
    };
    assert!(
        now_ms() < midnight.wall_ms - 2_500,
        "writer setup missed the rollover window"
    );
    seed_grants(&midnight, trial, &mut seeds, &[-2_500, -1_500, -500]).await;
    midnight.until(50).await;
    // The first step already recorded usage. Unblocking the synthetic tool puts its priced
    // follow-up just after midnight, without a tester waking the run once it asks for spending.
    std::fs::write(trial.rig.root.join("synthetic-case-0.txt"), "").unwrap();
    trace("tool_result_enabled", json!({"run_id":run,"hold_id":hold}));

    let (release, reply) = trial
        .budget_exchange(|ask, reply| {
            ask["request"]["method"] == "budget.release"
                && ask["request"]["params"]["hold_id"] == hold
                && ask["request"]["params"]["ended_run_id"] == run
                && reply["result"]["released"] == true
        })
        .await;
    trace("hold_released", json!({"ask":release,"reply":reply}));
    let state = outage.completed(&run, 2).await;
    if let Some(writer) = writer {
        writer.await.unwrap();
    }
    let asks = case_questions(trial, &run);
    trace("follow_up_verdicts", json!(asks));
    let (priced_question, allowed) = asks.last().expect("priced follow-up was not checked");
    assert_eq!(priced_question["hold_id"], hold, "{asks:?}");
    assert_eq!(
        priced_question["est_cost_nanos"], INCREMENT_NANOS,
        "{asks:?}"
    );
    assert!(priced_question["request_id"].is_string(), "{asks:?}");
    assert_eq!(allowed["result"]["decision"], "allow", "{asks:?}");
    assert_eq!(allowed["result"]["hold_id"], hold, "{asks:?}");
    midnight.check_expiry(&allowed["result"]["hold_expires_at_ms"]);
    let waits = &asks[..asks.len() - 1];
    assert_eq!(
        !waits.is_empty(),
        locked,
        "unexpected intermediate verdicts: {asks:?}"
    );
    for (question, wait) in waits {
        assert_eq!(
            question, priced_question,
            "runner changed the waiting question"
        );
        assert_eq!(wait["result"]["decision"], "wait", "{wait}");
        assert!(
            wait["result"]["retry_after_ms"]
                .as_u64()
                .is_some_and(|ms| ms > 0),
            "{wait}"
        );
    }

    let rows = trial
        .wait_rows("the midnight turn's released grant rows", |rows| {
            rows.holds
                .iter()
                .any(|row| row["hold_id"] == hold && released(row))
        })
        .await;
    let grants: Vec<_> = outage
        .new_holds(&rows)
        .into_iter()
        .filter(|row| !seeds.contains(&row["hold_id"]))
        .collect();
    trace("rows", json!({"reservations":grants,"cards":rows.cards}));
    let requests = trial.requests();
    let case = &requests[outage.warm_requests.len()..];
    trace("model_requests", json!(case));
    let boundary_s = midnight.wall_ms as f64 / 1000.0;
    assert!(case[0]["t"].as_f64().unwrap() < boundary_s, "{case:?}");
    assert!(case[1]["t"].as_f64().unwrap() > boundary_s, "{case:?}");
    trace(
        "run_state",
        json!({"run_id":run,"state":state["state"],"spend_limit":state["spend_limit"]}),
    );
    assert_eq!(grants.len(), 2, "{grants:?}");
    assert!(
        grants.iter().all(|row| row["hold_id"] == hold),
        "{grants:?}"
    );
    assert_eq!(
        grants[0]["placement"], grants[0]["grant_request"],
        "{grants:?}"
    );
    assert_eq!(grants[0]["grant_nanos"], PLACEMENT_NANOS, "{grants:?}");
    assert_eq!(grants[1]["placement"], grants[0]["placement"], "{grants:?}");
    assert_eq!(
        grants[1]["grant_request"], priced_question["request_id"],
        "{grants:?}"
    );
    assert_eq!(grants[1]["grant_nanos"], INCREMENT_NANOS, "{grants:?}");
    assert!(grants.iter().all(|row| released(row)), "{grants:?}");
    assert!(
        rows.cards.is_empty() && state["spend_limit"].is_null(),
        "{rows:?} {state}"
    );
    let approvals = lines(&trial.rig.root, "approvals.jsonl");
    assert!(
        approvals
            .iter()
            .all(|row| row["request"]["method"] != "consent.request"),
        "{approvals:?}"
    );
    let status = tracker_call(trial, "spend.limits.status", json!({})).await;
    assert_eq!(
        status["result"]["overall"]["day"]["resets_at_ms"],
        midnight.tracker_ms + DAY_MS,
        "{status}"
    );
}

#[tokio::test]
#[ignore = "needs Linux, public Spending Tracker, controlled Approvals, pinned daemon, Routing and Claude Code"]
async fn a_paid_turn_retries_a_real_day_change_wait() {
    timeout(CASE_LIMIT, day_change(true))
        .await
        .expect("day-change trial timed out");
}

#[tokio::test]
#[ignore = "needs the same real components as the locked day-change trial"]
async fn a_paid_turn_crosses_midnight_without_the_writer_lock() {
    timeout(CASE_LIMIT, day_change(false))
        .await
        .expect("day-change control timed out");
}

fn case_questions(trial: &Trial, run: &Value) -> Vec<(Value, Value)> {
    let trace = lines(&trial.rig.root, "budget.jsonl");
    trace
        .iter()
        .filter(|line| {
            line["module_id"] == TRACKER
                && line["request"]["method"] == "budget.verdict"
                && line["request"]["params"]["run_id"] == *run
        })
        .map(|ask| {
            let answer = trace
                .iter()
                .find(|line| {
                    line.get("reply").is_some()
                        && line["pid"] == ask["pid"]
                        && line["seq"] == ask["seq"]
                })
                .expect("every question on the ended turn must have an answer");
            let reply = &answer["reply"];
            let response = reply["response"]
                .as_str()
                .unwrap_or_else(|| panic!("Tracker did not answer: {reply}"));
            (
                ask["request"]["params"].clone(),
                serde_json::from_str(response).unwrap(),
            )
        })
        .collect()
}
