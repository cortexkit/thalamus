//! A build from before questions without an estimate must read every run this build stores.
//! The structs copy that build's stored shapes, with `cortexkit-role-budget` 0.1.4's
//! question, which requires an estimate and refuses members it doesn't know.
use super::unpriced::{owner_reads_unpriced, unpriced_rig};
use super::*;
use crate::runner::stand_in;
use cortexkit_role_budget::{Kind, SpendLimitReached};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::collections::BTreeMap;
use std::num::NonZeroU64;

fn present<'de, T: Deserialize<'de>, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(deserializer).map(Some)
}

macro_rules! old {
    ($(#[$attribute:meta])* struct $name:ident { $($(#[$member:meta])* $field:ident: $ty:ty,)* }) => {
        #[derive(Clone, Debug, Deserialize, Serialize)]
        $(#[$attribute])*
        struct $name { $($(#[$member])* $field: $ty,)* }
    };
}

old! {
    #[serde(deny_unknown_fields)]
    struct OldQuestion {
        request_id: String,
        kind: Kind,
        est_cost_nanos: u64,
        #[serde(default, deserialize_with = "present", skip_serializing_if = "Option::is_none")]
        agent_id: Option<String>,
        #[serde(default, deserialize_with = "present", skip_serializing_if = "Option::is_none")]
        project_id: Option<String>,
        #[serde(default, deserialize_with = "present", skip_serializing_if = "Option::is_none")]
        credential_id: Option<String>,
        #[serde(default, deserialize_with = "present", skip_serializing_if = "Option::is_none")]
        decision_id: Option<String>,
        #[serde(default, deserialize_with = "present", skip_serializing_if = "Option::is_none")]
        hold_id: Option<String>,
    }
}
old! {
    struct OldStepCheck {
        ordinal: u64,
        estimate: Option<NonZeroU64>,
        questions: BTreeMap<String, OldQuestion>,
    }
}
old! {
    struct OldPlacement {
        admission_id: String,
        credential_id: String,
    }
}
old! {
    struct OldChecks {
        revision: u64,
        credential_id: Option<String>,
        ordinal: u64,
        steps: BTreeMap<String, OldStepCheck>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        claude_placements: BTreeMap<String, OldPlacement>,
    }
}
old! {
    struct OldVerdictPause {
        ordinal: u64,
        plugin_request_id: Option<String>,
        question: OldQuestion,
        spend_limit: SpendLimitReached,
        budget_verdict: OldDenial,
    }
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum OldDenial {
    Refuse,
    Pending,
}
#[derive(Clone, Debug, Default, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum OldKind {
    #[default]
    Restart,
    Spend,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum OldGrant {
    Routing { choice: Value, admission_id: String },
    Verdict { ordinal: u64, question: OldQuestion },
}
old! {
    struct OldResumeGrant {
        denied_request: Option<String>,
        refusal: Value,
        armed: bool,
        request: Option<String>,
        kind: OldGrant,
    }
}
old! {
    struct OldRestart {
        through: Option<String>,
        cuts: u8,
        #[serde(default)]
        kind: OldKind,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        spend: Option<OldVerdictPause>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        routing_spend: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reask: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        spend_grant: Option<OldResumeGrant>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        since_ms: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        trigger: Option<String>,
        #[serde(default)]
        awaiting_step: bool,
        #[serde(default)]
        indeterminate_tool_calls: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        kept_reply: Option<String>,
    }
}
old! {
    struct OldRun {
        #[serde(default)]
        restart: Option<OldRestart>,
        #[serde(default)]
        spend_checks: Option<OldChecks>,
        /// Every other stored member, kept so the run can be written back whole.
        #[serde(flatten)]
        rest: serde_json::Map<String, Value>,
    }
}

/// The stored text, not a value: a rolled-back build reads what is in the row.
fn read<T: DeserializeOwned>(rig: &Rig) -> T {
    let row: String = rig
        .f
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT summary FROM harness_runner_run WHERE session_ref=?1 AND run_id=?2",
                [&rig.session, &rig.run],
                |row| row.get(0),
            )
        })
        .unwrap();
    serde_json::from_str(&row).expect("the stored run is readable")
}

async fn allowed(rig: &Rig) {
    *rig.fake.verdict_reply.lock().unwrap() = Ok(json!({"decision":"allow"}));
    rig.f.clock.fetch_add(30_000, SeqCst);
    rig.f.runner.schedule_spend_reask(&rig.session).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while rig.stored().is_spend_paused() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn budget_check_unpriced_records_are_read_by_the_build_before_them() {
    let rig = unpriced_rig(stand_in::owner()).await;

    // An asked step: the old build sees one without an estimate and without a question,
    // which it lets go out unasked.
    rig.main("two").await;
    assert_eq!(rig.calls("budget.verdict").len(), 1);
    let run: OldRun = read(&rig);
    let step = &run.spend_checks.as_ref().unwrap().steps["two"];
    assert_eq!(step.ordinal, 2);
    assert!(step.estimate.is_none() && step.questions.is_empty());

    // A step after a free one carries neither an estimate nor the marker.
    rig.counted_on("step-two", "free");
    rig.main("three").await;
    let run: OldRun = read(&rig);
    let step = &run.spend_checks.as_ref().unwrap().steps["three"];
    assert!(step.estimate.is_none() && step.questions.is_empty());

    // A paused step: still a run paused by spending, never one with a made-up estimate.
    rig.counted_on("step-three", "unpriced");
    *rig.fake.verdict_reply.lock().unwrap() = Ok(pending());
    assert!(rig.main("four").await["refused"].is_object());
    assert_eq!(rig.calls("budget.verdict").len(), 2);
    let run: OldRun = read(&rig);
    let restart = run.restart.as_ref().unwrap();
    assert_eq!(restart.kind, OldKind::Spend);
    assert!(restart.spend.is_none() && restart.routing_spend.is_none());
    assert!(restart.since_ms.is_some());

    // A granted step: an ordinary resume.
    allowed(&rig).await;
    let run: OldRun = read(&rig);
    let restart = run.restart.as_ref().unwrap();
    assert_eq!(restart.kind, OldKind::Restart);
    assert!(restart.spend_grant.is_none() && restart.since_ms.is_some());

    // The old build writes the run back without the members it doesn't know. This build
    // still reads it, and doesn't ask about the granted step again in another form.
    let asked = rig.calls("budget.verdict");
    assert!(asked
        .iter()
        .all(|body| body.get("est_cost_nanos").is_none()));
    rig.pricing.all_priced.store(true, SeqCst);
    let written = serde_json::to_value(&run).unwrap();
    rig.rewrite(|run| *run = serde_json::from_value(written).unwrap());
    assert!(!rig.stored().is_spend_paused());
    assert_eq!(rig.main("four").await["choice"]["credential_id"], "key-a");
    assert_eq!(rig.calls("budget.verdict"), asked);
}

#[tokio::test(start_paused = true)]
async fn budget_check_priced_records_keep_their_form_for_the_build_before_them() {
    let rig = Rig::start(stand_in::owner(), false, true).await;
    owner_reads_unpriced(&rig, true);
    rig.pause().await;
    let sent = rig.calls("budget.verdict")[0].clone();
    let question = |question: &OldQuestion| serde_json::to_value(question).unwrap();
    let run: OldRun = read(&rig);
    let pause = run.restart.as_ref().unwrap().spend.as_ref().unwrap();
    assert_eq!(question(&pause.question), sent);
    let step = &run.spend_checks.as_ref().unwrap().steps["two"];
    assert_eq!(
        question(&step.questions[sent["request_id"].as_str().unwrap()]),
        sent
    );
    allowed(&rig).await;
    let run: OldRun = read(&rig);
    let grant = run.restart.unwrap().spend_grant.unwrap();
    let OldGrant::Verdict { question: kept, .. } = &grant.kind else {
        panic!("a verdict grant");
    };
    assert_eq!(question(kept), sent);
}
