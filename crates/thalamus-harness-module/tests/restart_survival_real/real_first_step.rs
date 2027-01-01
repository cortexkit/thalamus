//! Real first-step pricing with the public Routing and Spending Tracker 0.1.8.
use super::real_approval::{released, Trial};
use super::routing_rig::{self, lines, plan, write_json, MODEL};
use super::*;

const INPUT_NANOS_PER_TOKEN: u64 = 2_000;
const CACHE_NANOS_PER_TOKEN: u64 = 200;
const LATER_STEP_NANOS: u64 = 210_000;
const LIMIT_NANOS: u64 = 1_000_000_000;

struct Case {
    trial: Trial,
    before: usize,
}

impl Drop for Case {
    fn drop(&mut self) {
        // Keep the failed exchange too; a failed assertion must not hide the preceding wire.
        for event in self.wire() {
            eprintln!("first-step wire {event}");
        }
        self.trial.snapshot("final first-step observation");
    }
}

impl Case {
    async fn start(label: &str, prior: i64, tool_steps: u32) -> Self {
        let trial = Trial::start_first_step(label, prior, tool_steps).await;
        Self { trial, before: 0 }
    }

    fn root(&self) -> &Path {
        &self.trial.rig.root
    }

    fn wire(&self) -> Vec<Value> {
        lines(self.root(), "first-step-wire.jsonl")
    }

    async fn wait_wire(&self, what: &str, found: impl Fn(&Value) -> bool) -> Value {
        let deadline = Instant::now() + Duration::from_secs(85);
        loop {
            if let Some(event) = self.wire().into_iter().find(&found) {
                return event;
            }
            assert!(Instant::now() < deadline, "did not observe {what}");
            sleep(Duration::from_millis(50)).await;
        }
    }

    async fn management(&self, method: &str, params: Value) -> Value {
        let mailbox = self.root().join("day-change-budget");
        let reply = mailbox.join("reply.json");
        assert!(!reply.exists());
        let ask = json!({"method":method,"params":params});
        write_json(&mailbox, "request.json", &ask);
        let deadline = Instant::now() + Duration::from_secs(20);
        let answer: Value = loop {
            if let Ok(bytes) = std::fs::read(&reply) {
                std::fs::remove_file(&reply).unwrap();
                break serde_json::from_slice(&bytes).unwrap();
            }
            assert!(Instant::now() < deadline, "Tracker did not answer {ask}");
            sleep(Duration::from_millis(25)).await;
        };
        eprintln!("first-step management {ask} -> {answer}");
        answer
    }

    async fn send(&self, send: &str, prompt: String, tools: bool) -> Value {
        let accepted = self
            .trial
            .call(
                "session.send",
                json!({"send_id":send,"prompt":prompt,
            "model":{"provider":"anthropic","model":MODEL}, "plan":plan(tools)}),
            )
            .await;
        assert!(accepted["run_id"].is_string(), "{accepted}");
        accepted["run_id"].clone()
    }

    async fn warmed(label: &str, tool_steps: u32) -> Self {
        let mut case = Self::start(label, 1, tool_steps).await;
        let warmup = case
            .send("warmup", "warmup long chat context ".repeat(2800), true)
            .await;
        case.completed(&warmup).await;
        let warmup_release = case
            .wait_wire("the Tracker's release of the completed warm-up", |event| {
                event["method"] == "budget.release"
                    && event["ask"]["ended_run_id"] == warmup
                    && event["answer"]["released"] == true
            })
            .await;
        let hold = &warmup_release["ask"]["hold_id"];
        case.trial
            .wait_rows("the warm-up hold released", |rows| {
                rows.holds
                    .iter()
                    .any(|row| row["hold_id"] == *hold && released(row))
            })
            .await;
        case.before = case.trial.requests().len();
        assert!(
            case.before >= 1,
            "the long chat did not reach Claude's model"
        );
        // Tracker can still count a released warm-up while its usage is unsettled.
        // Force a refusal and read counted spend without asking the person about the fixture's reserve.
        let room = case
            .management(
                "budget.verdict",
                json!({"kind":"model","request_id":"measure-room",
            "credential_id":"unrelated-synthetic-job","est_cost_nanos":LIMIT_NANOS,"card":"never"}),
            )
            .await;
        assert_eq!(room["result"]["decision"], "refuse", "{room}");
        assert_eq!(
            room["result"]["limit"]["limit_nanos"], LIMIT_NANOS,
            "{room}"
        );
        let spent = room["result"]["limit"]["spent_nanos"].as_u64().unwrap();
        let filling = (LIMIT_NANOS - 1_000_000)
            .checked_sub(spent)
            .expect("the warm-up must leave room for the unrelated reservation");
        let seed = case
            .management(
                "budget.verdict",
                json!({"kind":"model","request_id":"fill-limit",
            "credential_id":"unrelated-synthetic-job","est_cost_nanos":filling,"card":"never"}),
            )
            .await;
        assert_eq!(seed["result"]["decision"], "allow", "{seed}");
        let hold = &seed["result"]["hold_id"];
        case.trial
            .wait_rows(
                "the reservation that puts the next message at its limit",
                |rows| {
                    rows.holds
                        .iter()
                        .any(|row| row["hold_id"] == *hold && !released(row))
                },
            )
            .await;
        case
    }

    async fn completed(&self, run: &Value) -> Value {
        self.trial.wait_status(run, "completed", |_| true).await
    }

    async fn account_allow(&self, run: &Value) -> Value {
        self.wait_wire("Routing's priced placement answer", |event| {
            event["method"] == "route.account_for"
                && event["ask"]["run_id"] == *run
                && event["answer"]["budget_hold"]["hold_id"].is_string()
        })
        .await
    }

    fn model_ordinals(&self) -> Vec<Value> {
        self.trial
            .requests()
            .into_iter()
            .skip(self.before)
            .filter(|send| send["main"] == true || send["next"] == true)
            .map(|send| {
                assert_eq!(send["key"], "initial", "{send}");
                send["turn_tool_results"].clone()
            })
            .collect()
    }

    async fn open_card(&self, run: &Value) -> Value {
        let (_, card) = self.trial.filed_card(run).await;
        self.trial.snapshot("open first-step trial card");
        assert!(card["first_use_ms"].is_null(), "{card}");
        card
    }

    async fn cached_card(&self, run: &Value) -> (Value, Value) {
        let card = self.open_card(run).await;
        let account = self.check_cached_card(run, &card).await;
        (card, account)
    }

    async fn check_cached_card(&self, run: &Value, card: &Value) -> Value {
        // Keep the management view of this card even if the price assertion below fails.
        self.management("spend.limits.events", json!({})).await;
        assert!(
            self.model_ordinals().is_empty(),
            "the model was sent a request before approval"
        );
        let placed = self
            .wait_wire("Routing's pending priced verdict for the card", |event| {
                event["from"] == "striatum"
                    && event["method"] == "budget.verdict"
                    && event["answer"]["card_id"] == card["card_id"]
            })
            .await;
        let ask = &placed["ask"];
        assert_eq!(ask["strict_placement"], true, "{placed}");
        assert_eq!(ask["key"], "initial", "{placed}");
        assert_eq!(
            ask["est_cost_nanos"], card["estimated_nanos"],
            "{placed}; {card}"
        );
        let account = self
            .wait_wire("the admission that priced the card", |event| {
                event["method"] == "route.account_for"
                    && event["ask"]["admission_id"] == ask["request_id"]
            })
            .await;
        assert_eq!(
            account["ask"]["run_id"], *run,
            "Runner's placement did not name the run: {account}"
        );
        assert!(
            account["capabilities"]
                .as_array()
                .unwrap()
                .contains(&json!("account-final-on-resume/v1")),
            "{account}"
        );
        let total = account["ask"]["request_input_tokens"].as_u64().unwrap();
        let cached = account["ask"]["expected_cache_read_tokens"]
            .as_u64()
            .unwrap();
        assert_eq!(
            ask["run"],
            json!({"runner": MODULE_ID, "run_id": run}),
            "Routing did not pass the run to Tracker: {placed}"
        );
        let priced = ask["est_cost_nanos"].as_u64().unwrap();
        assert!(
            total >= 150_000 && (145_000..=total).contains(&cached),
            "{account}"
        );
        // Even with zero output, full-price input would exceed the actual input-plus-output quote.
        assert!(
            priced < total * INPUT_NANOS_PER_TOKEN,
            "cache did not lower {placed} for {account}"
        );
        let without_cache = priced + cached * (INPUT_NANOS_PER_TOKEN - CACHE_NANOS_PER_TOKEN);
        eprintln!("first-step price {priced}; same output allowance, cold input: {without_cache}");
        account
    }

    fn no_first_step_reask(&self, run: &Value, placement: &Value) {
        let wire = self.wire();
        let first = wire
            .iter()
            .position(|event| event["model_request"].is_u64() && event["warmup"] == false)
            .expect("the first case model request");
        assert!(
            !wire[..first].iter().any(|event| event["from"] == "runner"
                && event["method"] == "budget.verdict"
                && (event["ask"]["run_id"] == *run
                    || event["ask"]["hold_id"] == placement["answer"]["budget_hold"]["hold_id"])),
            "Runner asked Tracker again before sending the priced first step"
        );
    }

    fn gate_placement(&self, gate: bool) {
        let path = self.root().join("gate-first-placement");
        if gate {
            std::fs::write(path, "").unwrap();
        } else {
            std::fs::remove_file(path).unwrap();
        }
    }

    async fn terminal_hold(&self, placement: &Value, card: Option<&Value>, sent_to_model: bool) {
        let hold_id = &placement["answer"]["budget_hold"]["hold_id"];
        let rows = self
            .trial
            .wait_rows("the placement returned and its card retired", |rows| {
                let mut matching = rows
                    .holds
                    .iter()
                    .filter(|row| row["hold_id"] == *hold_id)
                    .peekable();
                matching.peek().is_some()
                    && matching.all(released)
                    && card.is_none_or(|card| {
                        rows.cards.iter().any(|row| {
                            row["card_id"] == card["card_id"]
                                && row["state"] == "abandoned"
                                && (!sent_to_model || !row["first_use_ms"].is_null())
                        })
                    })
            })
            .await;
        if !sent_to_model {
            // Converting an approval to a placement can mark first use even before a model
            // request. The unused run may have the placement grant, but no step grant.
            let grants: Vec<_> = rows
                .holds
                .iter()
                .filter(|row| row["hold_id"] == *hold_id)
                .collect();
            assert_eq!(
                grants.len(),
                1,
                "the unsent run extended its placement: {grants:?}"
            );
            assert_eq!(grants[0]["grant_request"], placement["ask"]["admission_id"]);
        }
        eprintln!("first-step terminal: {rows:?}");
    }

    /// The Tracker's feed has one row for each limit and period, when it was first reached. A card
    /// isn't in it: Approvals lists the cards.
    async fn limit_reached_once(&self) {
        let reply = self.management("spend.limits.events", json!({})).await;
        let rows = reply["result"]["rows"]
            .as_array()
            .expect("Tracker must return its spend-limit events");
        assert_eq!(rows.len(), 1, "{reply}");
        assert_eq!(rows[0]["request_id"], "measure-room", "{reply}");
    }
}

async fn run_approval(label: &str, restart: bool) {
    let case = Case::warmed(label, 10).await;
    let run = case
        .send(
            "case",
            "routing-case-prompt finish the long chat".into(),
            true,
        )
        .await;
    let card = case.open_card(&run).await;
    if restart {
        let pid = routing_rig::stop_routing(&case.trial.rig).await;
        assert_eq!(case.open_card(&run).await["card_id"], card["card_id"]);
        routing_rig::start_routing(&case.trial.rig, &pid, None).await;
        assert_eq!(
            case.open_card(&run).await["elicitation_id"],
            card["elicitation_id"]
        );
        assert!(case.model_ordinals().is_empty());
    }
    let original_account = case.check_cached_card(&run, &card).await;
    case.trial.answer_card(&card, "allow_run");
    let placement = case.account_allow(&run).await;
    assert_eq!(
        placement["ask"], original_account["ask"],
        "the admission replay changed"
    );
    assert_eq!(
        placement["answer"]["budget_hold"]["first_step_nanos"], card["estimated_nanos"],
        "{placement}"
    );
    for ordinal in 1..=10 {
        case.trial.release_tool(&run, false, ordinal).await;
    }
    case.completed(&run).await;
    assert_eq!(
        case.model_ordinals(),
        (0..=10).map(|ordinal| json!(ordinal)).collect::<Vec<_>>()
    );
    case.no_first_step_reask(&run, &placement);
    let later: Vec<Value> = case
        .wire()
        .into_iter()
        .filter(|event| {
            event["from"] == "runner"
                && event["method"] == "budget.verdict"
                && event["ask"]["run_id"] == run
        })
        .collect();
    assert!(!later.is_empty());
    for step in &later {
        assert_eq!(step["ask"]["est_cost_nanos"], LATER_STEP_NANOS, "{step}");
    }
    case.terminal_hold(&placement, Some(&card), true).await;
    assert_eq!(case.trial.rows().cards.len(), 1);
    case.limit_reached_once().await;
}

#[tokio::test]
#[ignore = "needs Routing and Spending Tracker 0.1.8, pinned daemon and Claude Code"]
async fn one_cached_first_step_card_covers_ten_more_steps_and_retires() {
    run_approval("first-step-one-card", false).await;
}

#[tokio::test]
#[ignore = "needs Routing and Spending Tracker 0.1.8, pinned daemon and Claude Code"]
async fn routing_restart_keeps_the_same_first_step_card_and_price() {
    run_approval("first-step-restart", true).await;
}

#[tokio::test]
#[ignore = "needs Routing and Spending Tracker 0.1.8, pinned daemon and Claude Code"]
async fn cancelling_an_approved_unsent_first_step_returns_its_hold_and_next_run_asks() {
    let case = Case::warmed("first-step-stop", 0).await;
    let run = case
        .send(
            "case",
            "routing-case-prompt stop before sending".into(),
            true,
        )
        .await;
    let (card, _) = case.cached_card(&run).await;
    case.gate_placement(true);
    case.trial.answer_card(&card, "allow_run");
    let placement = case.account_allow(&run).await;
    assert_eq!(placement["held"], true, "{placement}");
    case.trial
        .wait_rows("the granted placement before cancellation", |rows| {
            rows.holds.iter().any(|row| {
                row["hold_id"] == placement["answer"]["budget_hold"]["hold_id"] && !released(row)
            })
        })
        .await;
    assert!(case.model_ordinals().is_empty());
    let stopped = case.trial.call("run.cancel", json!({"run_id":run})).await;
    eprintln!("first-step cancel: {stopped}");
    case.gate_placement(false);
    case.trial
        .wait_status(&run, "cancelled", |status| status["usage"]["steps"] == 0)
        .await;
    case.terminal_hold(&placement, Some(&card), false).await;
    let hold = &placement["answer"]["budget_hold"]["hold_id"];
    let release = case
        .wait_wire("the release of the unused hold", |event| {
            event["method"] == "budget.release" && event["ask"]["hold_id"] == *hold
        })
        .await;
    assert_eq!(release["ask"]["nothing_sent"], true, "{release}");
    assert!(
        case.model_ordinals().is_empty(),
        "the stopped run reached the model"
    );
    let next = case
        .send(
            "next",
            "routing-next-turn ask the person again".into(),
            true,
        )
        .await;
    assert_ne!(next, run);
    let (fresh, _) = case.cached_card(&next).await;
    assert_ne!(
        fresh["card_id"], card["card_id"],
        "a new run reused the stopped run's card"
    );
    assert_eq!(case.trial.rows().cards.len(), 2);
    // What the stopped run would have cost doesn't count against the next one.
    let spent = |card: &Value| {
        let card = card["card_id"].clone();
        let case = &case;
        async move {
            let priced = case
                .wait_wire("the verdict that filed a card", |event| {
                    event["method"] == "budget.verdict" && event["answer"]["card_id"] == card
                })
                .await;
            let spent = priced["answer"]["limit"]["spent_nanos"].clone();
            assert!(spent.is_u64(), "{priced}");
            spent
        }
    };
    assert_eq!(spent(&fresh).await, spent(&card).await);
}

#[tokio::test]
#[ignore = "needs Routing and Spending Tracker 0.1.8, pinned daemon and Claude Code"]
async fn a_placement_card_offers_one_yes_up_to_an_amount_for_the_run() {
    let case = Case::warmed("first-step-choices", 1).await;
    let run = case
        .send(
            "case",
            "routing-case-prompt what the card offers".into(),
            true,
        )
        .await;
    let card = case.open_card(&run).await;
    let filed = case.trial.filed_consent(&card);
    let offered: Vec<&str> = filed["request"]["params"]["options"]
        .as_array()
        .unwrap()
        .iter()
        .map(|option| option["id"].as_str().unwrap())
        .collect();
    // "Allow once" is only for a card whose run can't be allowed: without a price, or at
    // several limits at once.
    assert_eq!(offered, ["allow_run", "deny"], "{filed}");
    case.trial.answer_card(&card, "deny");
    case.trial
        .wait_rows("the refused card", |rows| {
            rows.cards
                .iter()
                .any(|row| row["card_id"] == card["card_id"] && row["state"] != "pending")
        })
        .await;
    assert!(case.model_ordinals().is_empty());
}

async fn outgrows(asks: bool) {
    let (label, prior) = if asks {
        ("first-step-added-asks", 800_000_000)
    } else {
        ("first-step-added-fits", 300_000_000)
    };
    let case = Case::start(label, prior, 0).await;
    case.gate_placement(true);
    let run = case
        .send("case", "routing-case-prompt brief question".into(), false)
        .await;
    let placement = case
        .wait_wire(
            "Routing's held placement before the Runner sends to Claude",
            |event| event["method"] == "route.account_for" && event["held"] == true,
        )
        .await;
    assert!(case.model_ordinals().is_empty());
    assert_eq!(
        placement["ask"]["run_id"], run,
        "Runner's placement did not name the run: {placement}"
    );
    let first_tokens = placement["ask"]["request_input_tokens"]
        .as_u64()
        .expect("Runner must name input tokens");
    let first_price = placement["answer"]["budget_hold"]["first_step_nanos"]
        .as_u64()
        .unwrap();
    assert!(first_price > 0);
    let hold = &placement["answer"]["budget_hold"]["hold_id"];
    let rows = case
        .trial
        .wait_rows("the original placement before the joined message", |rows| {
            rows.holds.iter().any(|row| {
                row["hold_id"] == *hold && row["grant_nanos"] == first_price && !released(row)
            })
        })
        .await;
    eprintln!("first-step before join: {rows:?}");
    let prompt = "first-step-joined-message ".repeat(18_000);
    let original_len = "routing-case-prompt brief question".len();
    let added = ((original_len + prompt.len()) / 4 - original_len / 4) as u64;
    assert!(
        added > first_tokens,
        "the joined send did not more than double {placement}"
    );
    let joined = case
        .trial
        .call(
            "session.send",
            json!({"send_id":"joined","prompt":prompt,"delivery":"steer"}),
        )
        .await;
    assert_eq!(
        joined["run_id"], run,
        "the second message did not join: {joined}"
    );
    case.gate_placement(false);

    let verdict = case
        .wait_wire("the Tracker's verdict on the added input", |event| {
            event["from"] == "runner"
                && event["method"] == "budget.verdict"
                && event["ask"]["run_id"] == run
                && event.get("answer").is_some()
                && (!asks || event["ask"]["card"] != "never")
        })
        .await;
    assert_eq!(
        verdict["ask"]["est_cost_nanos"],
        added * INPUT_NANOS_PER_TOKEN,
        "not just the added input: {verdict}"
    );
    assert_eq!(
        verdict["ask"]["hold_id"], placement["answer"]["budget_hold"]["hold_id"],
        "{verdict}"
    );
    assert_eq!(verdict["ask"]["key"], "initial", "{verdict}");
    assert_eq!(
        verdict["answer"]["decision"],
        if asks { "pending" } else { "allow" },
        "{verdict}"
    );
    if asks {
        let card = case.open_card(&run).await;
        assert_eq!(card["card_id"], verdict["answer"]["card_id"]);
        assert_eq!(card["estimated_nanos"], verdict["ask"]["est_cost_nanos"]);
        assert!(case.model_ordinals().is_empty());
        assert_eq!(case.trial.rows().cards.len(), 1);
        case.management("spend.limits.events", json!({})).await;
    } else {
        case.completed(&run).await;
        assert!(case.trial.rows().cards.is_empty());
        // Claude Code had built its first request before the message joined, so the joined words
        // go out with the next one. They were asked about before the first.
        let sent: Vec<bool> = case
            .wire()
            .iter()
            .filter(|event| event["model_request"].is_u64())
            .map(|event| event["joined"] == true)
            .collect();
        assert_eq!(sent, [false, true]);
        case.terminal_hold(&placement, None, true).await;
        case.management("spend.limits.events", json!({})).await;
    }
}

#[tokio::test]
#[ignore = "needs Routing and Spending Tracker 0.1.8, pinned daemon and Claude Code"]
async fn a_join_that_more_than_doubles_first_input_and_fits_extends_the_same_hold_without_a_card() {
    outgrows(false).await;
}

#[tokio::test]
#[ignore = "needs Routing and Spending Tracker 0.1.8, pinned daemon and Claude Code"]
async fn a_join_that_more_than_doubles_first_input_at_the_limit_asks_only_for_the_added_part() {
    outgrows(true).await;
}
