//! A model step's `step answer` line says how long the step waited on its compaction
//! provider: `setup_ms` for its Setup calls, `ride_ms` for its rides, each `-` when the
//! step made no such call. Each step here is answered as the hosts answer one: the step,
//! then its waits taken and handed to the line ([`crate::logging::StepPhases`]).

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

use serde_json::{json, Value};

use crate::runner::compaction::rig::{surface, Rig, Shape};

/// One model step of `rig`'s session, answered as a host answers it. Answers whether the
/// step was refused, and the fields of its `step answer` line. Unless `taken`, the
/// answer is abandoned before the host takes the step's waits, as when the host goes
/// away mid-step, and no line is logged.
async fn step_line(rig: &mut Rig, taken: bool) -> (bool, Option<BTreeMap<String, String>>) {
    let (lines, _guard) = crate::logging::tests::Lines::of(&["step answer"]);
    let (system, tools) = surface();
    let digest =
        crate::runner::store::transcript::digest(&json!({"system": system, "tools": tools}));
    rig.at_ms += 1_000;
    let mut phases = crate::logging::StepPhases::new("ses_1", taken);
    let tools: Value = serde_json::from_str(&tools).unwrap();
    let planned = rig
        .runner
        .compaction_step(
            &rig.key,
            &digest,
            Some((&system, &tools)),
            Some(rig.at_ms),
            None,
        )
        .await;
    if taken {
        phases.provider(rig.runner.take_step_waits(&rig.key));
    }
    drop(phases);
    let mut logged = lines.taken();
    assert!(logged.len() <= 1, "{logged:?}");
    (planned.is_err(), logged.pop().map(|line| line.fields))
}

fn is_ms(fields: &BTreeMap<String, String>, field: &str) -> bool {
    fields[field].parse::<u64>().is_ok()
}

/// A session's first step sets the session up with its provider: its line carries the
/// Setup's time, and `-` for the ride it didn't make. The next step makes neither call,
/// and its line says so.
#[tokio::test]
async fn a_step_reports_the_setup_it_made_and_none_it_didnt() {
    let shape = Shape::Opencode2;
    let mut rig = Rig::new(shape, shape.turns(0, 2, 1, 1_000)).await;
    let (refused, fields) = step_line(&mut rig, true).await;
    let fields = fields.expect("a step answer is logged");
    assert!(!refused);
    assert!(is_ms(&fields, "setup_ms"), "{fields:?}");
    assert_eq!(fields["ride_ms"], "-", "{fields:?}");

    let (refused, fields) = step_line(&mut rig, true).await;
    let fields = fields.expect("a step answer is logged");
    assert!(!refused);
    assert_eq!(fields["setup_ms"], "-", "{fields:?}");
    assert_eq!(fields["ride_ms"], "-", "{fields:?}");
}

/// A step abandoned before its host took its waits leaves them with the session; the
/// next step starts afresh, so its line doesn't report the Setup the abandoned step made.
#[tokio::test]
async fn an_abandoned_steps_waits_dont_reach_the_next_steps_line() {
    let shape = Shape::Opencode2;
    let mut rig = Rig::new(shape, shape.turns(0, 2, 1, 1_000)).await;
    let (refused, fields) = step_line(&mut rig, false).await;
    assert!(!refused && fields.is_none());
    let (refused, fields) = step_line(&mut rig, true).await;
    let fields = fields.expect("a step answer is logged");
    assert!(!refused);
    assert_eq!(fields["setup_ms"], "-", "{fields:?}");
    assert_eq!(fields["ride_ms"], "-", "{fields:?}");
}

/// A step refused because its Setup failed still reports the time that Setup took.
#[tokio::test]
async fn a_step_refused_for_a_failed_setup_reports_its_time() {
    let shape = Shape::Opencode2;
    let mut rig = Rig::new(shape, shape.turns(0, 2, 1, 1_000)).await;
    rig.mc.down.store(true, Ordering::SeqCst);
    let (refused, fields) = step_line(&mut rig, true).await;
    let fields = fields.expect("a step answer is logged");
    assert!(refused, "a step whose Setup failed is refused");
    assert!(is_ms(&fields, "setup_ms"), "{fields:?}");
    assert_eq!(fields["ride_ms"], "-", "{fields:?}");
    assert_eq!(rig.runner.take_step_waits(&rig.key), Default::default());
}
