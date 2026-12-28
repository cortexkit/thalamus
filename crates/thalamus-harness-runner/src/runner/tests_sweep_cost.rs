//! Opt-in CPU accounting for the sweep's stand-in measurement. The hooks do no clock
//! reads unless the measuring test has enabled them on its current thread.
use super::*;
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::panic::Location;

#[derive(Default)]
pub struct Profile {
    cohort: Option<BTreeSet<String>>,
    active_visit: bool,
    counts: BTreeMap<&'static str, usize>,
    reads: BTreeMap<String, (usize, u64)>,
    decodes: BTreeMap<&'static str, (usize, usize)>,
    work: BTreeMap<&'static str, (usize, u64)>,
}

impl Profile {
    fn measuring(&self) -> bool {
        self.cohort.is_none() || self.active_visit
    }

    pub(super) fn count_of(&self, name: &str) -> usize {
        self.counts.get(name).copied().unwrap_or(0)
    }

    /// How many reads of the store were made.
    pub(super) fn read_calls(&self) -> usize {
        self.reads.values().map(|(calls, _)| calls).sum()
    }

    /// How many times a value of the type or kind `name` was decoded.
    pub(in crate::runner) fn decode_calls(&self, name: &str) -> usize {
        self.decodes.get(name).map_or(0, |(calls, _)| *calls)
    }

    pub(super) fn work_calls(&self, name: &str) -> usize {
        self.work.get(name).map_or(0, |(calls, _)| *calls)
    }
}

thread_local! {
    pub static PROFILE: RefCell<Option<Profile>> = const { RefCell::new(None) };
}

pub(super) async fn measure_visits(
    sessions: BTreeSet<String>,
    visits: impl std::future::Future<Output = ()>,
) -> Profile {
    PROFILE.with_borrow_mut(|slot| {
        assert!(slot.is_none());
        *slot = Some(Profile {
            cohort: Some(sessions),
            ..Profile::default()
        });
    });
    visits.await;
    PROFILE.with_borrow_mut(|slot| slot.take().unwrap())
}

pub(super) struct VisitCost;

/// Count only the selected visits, not the pass's store-wide reconciliation or other cohorts.
pub(super) fn visit_cost(session_ref: &str) -> Option<VisitCost> {
    PROFILE.with_borrow_mut(|slot| {
        let profile = slot.as_mut()?;
        if !profile.cohort.as_ref()?.contains(session_ref) {
            return None;
        }
        assert!(!profile.active_visit);
        profile.active_visit = true;
        Some(VisitCost)
    })
}

impl Drop for VisitCost {
    fn drop(&mut self) {
        PROFILE.with_borrow_mut(|slot| {
            slot.as_mut().unwrap().active_visit = false;
        });
    }
}

pub(super) fn count(name: &'static str, n: usize) {
    PROFILE.with_borrow_mut(|profile| {
        if let Some(profile) = profile.as_mut().filter(|profile| profile.measuring()) {
            *profile.counts.entry(name).or_default() += n;
        }
    });
}

pub(super) fn decoded(name: &'static str, bytes: usize) {
    PROFILE.with_borrow_mut(|profile| {
        if let Some(profile) = profile.as_mut().filter(|profile| profile.measuring()) {
            let entry = profile.decodes.entry(name).or_default();
            entry.0 += 1;
            entry.1 += bytes;
        }
    });
}

pub fn cpu_us() -> u64 {
    crate::tests::process_cpu_us()
}

pub(super) struct WorkCost(&'static str, u64);

pub(super) fn work(name: &'static str) -> Option<WorkCost> {
    PROFILE.with_borrow(|slot| {
        slot.as_ref()
            .filter(|profile| profile.measuring())
            .map(|_| WorkCost(name, cpu_us()))
    })
}

impl Drop for WorkCost {
    fn drop(&mut self) {
        let elapsed = cpu_us() - self.1;
        PROFILE.with_borrow_mut(|slot| {
            let entry = slot.as_mut().unwrap().work.entry(self.0).or_default();
            entry.0 += 1;
            entry.1 += elapsed;
        });
    }
}

pub(super) struct ReadCost {
    caller: &'static Location<'static>,
    cpu: u64,
}

#[track_caller]
pub(super) fn read() -> Option<ReadCost> {
    let caller = Location::caller();
    PROFILE.with_borrow(|profile| {
        profile
            .as_ref()
            .filter(|profile| profile.measuring())
            .map(|_| ReadCost {
                caller,
                cpu: cpu_us(),
            })
    })
}

impl Drop for ReadCost {
    fn drop(&mut self) {
        let spent = cpu_us() - self.cpu;
        PROFILE.with_borrow_mut(|profile| {
            if let Some(profile) = profile {
                let caller = format!("{}:{}", self.caller.file(), self.caller.line());
                let entry = profile.reads.entry(caller).or_default();
                entry.0 += 1;
                entry.1 += spent;
            }
        });
    }
}

pub fn owner_of(n: usize) -> Binding {
    let mut owner = stand_in::owner();
    owner.identity = BindIdentity::new(crate::runner::host::OPENCODE2, format!("cost{n}"));
    owner
}

pub fn large_plan(rig: &stand_in::Fixture) -> Value {
    let mut tools = Vec::new();
    for n in 0..50 {
        let name = format!("tool{n:02}");
        tools.push(json!({"name": name, "capabilities": []}));
        rig.provider.tool_descriptions.lock().unwrap().insert(
            ("aft".into(), name.clone()),
            "Read or update the selected project resource. Validate the path and report errors without changing unrelated resources. ".repeat(17),
        );
        rig.provider.tool_schemas.lock().unwrap().insert(
            ("aft".into(), name),
            json!({"type": "object", "properties": {
                "path": {"type": "string", "description": "The project-relative resource path. ".repeat(5)},
                "content": {"type": "string", "description": "The replacement resource content. ".repeat(5)},
                "mode": {"type": "string", "enum": ["read", "update", "create"]}
            }, "required": ["path"], "additionalProperties": false}),
        );
    }
    let mut plan = tests::worker_plan();
    plan["tool_items"] = json!([{"provider": "aft", "params": {}}]);
    plan["composition"]["providers"] = json!([
        {"provider": "aft", "tools": tools},
        {"provider": "prefrontal-core", "tools": []}
    ]);
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    plan
}

/// Give `session` a plan-change state as large as the largest live ones were: about
/// 80 KB plus 12 KB per `n`. Live records once carried that much as the last request's
/// first item (a view's summary); they now keep only its digest, so the bulk rides in
/// the plan note's texts here, which are inline in the record as that item was.
pub fn large_change(session: &mut SessionRecord, n: usize) {
    let bulk = "The earlier conversation established the following project context. "
        .repeat((80_000 + n * 12_300) / 68);
    let first: cortexkit_compaction_view::render::PlanItem = serde_json::from_value(json!({
        "item": "insert", "id": "summary", "role": "user", "texts": [bulk.clone()]
    }))
    .unwrap();
    session.change.last_request = Some(super::plan_notes::RequestMark {
        selection: None,
        route: Some("provider/model".into()),
        first: Some(super::plan_notes::First::Plan {
            digest: Some(super::plan_notes::item_digest(&first)),
        }),
        run_id: Some("prior-run".into()),
        view_version: None,
    });
    session.change.refreshes = (0..10).map(|generation| super::session_change::AcceptedRefresh {
        generation, plan_identity: format!("prior-plan-{generation}"), policy: "notes_until_rebuild".into(),
        answer: json!({"generation": generation, "detail": "Earlier accepted plan change. ".repeat(110)}),
        required: false, system_note: None, refetch: None, model_choice: Default::default(),
    }).collect();
    session.change.pending = Some(serde_json::from_value(json!({
        "generation": 11, "policy": "notes_until_rebuild", "plan_identity": "pending-plan",
        "accepted_lineage": session.lineage, "selections": [], "tools": [],
        "tools_changed": false, "baseline": session.baseline, "system_changed": false,
        "removed": [], "system_note": "The pending plan keeps the current behaviour. ".repeat(200)
    })).unwrap());
    session.change.pending_since_ms = Some(session.last_activity);
    session.change.notes = vec![super::plan_notes::PlanNote {
        generation: 11,
        run_id: "prior-run".into(),
        after: "prior-prompt".into(),
        texts: vec![
            "The owner's pending plan change is described here. ".repeat(100),
            bulk,
        ],
        form: "system".into(),
        route: "provider/model".into(),
        at_ms: session.last_activity,
        lost_at_ms: None,
    }];
}

pub fn decoded_bytes<T>(read: impl FnOnce() -> T) -> (T, usize) {
    PROFILE.with_borrow_mut(|slot| {
        assert!(slot.is_none());
        *slot = Some(Profile::default());
    });
    let value = read();
    let profile = PROFILE.with_borrow_mut(|slot| slot.take().unwrap());
    (
        value,
        profile.decodes.values().map(|(_, bytes)| bytes).sum(),
    )
}

pub(super) fn count_work<T>(name: &str, read: impl FnOnce() -> T) -> (T, usize) {
    PROFILE.with_borrow_mut(|slot| {
        assert!(slot.is_none());
        *slot = Some(Profile::default());
    });
    let value = read();
    let profile = PROFILE.with_borrow_mut(|slot| slot.take().unwrap());
    (value, profile.counts.get(name).copied().unwrap_or(0))
}

/// [`count_work`] for a future, which must run on this thread.
pub(super) async fn count_work_async<F: std::future::Future>(
    name: &str,
    read: F,
) -> (F::Output, usize) {
    PROFILE.with_borrow_mut(|slot| {
        assert!(slot.is_none());
        *slot = Some(Profile::default());
    });
    let value = read.await;
    let profile = PROFILE.with_borrow_mut(|slot| slot.take().unwrap());
    (value, profile.counts.get(name).copied().unwrap_or(0))
}

/// The whole session records `read` decoded on this thread, and the bytes of every
/// session read it decoded (whole records and projections alike).
pub(super) fn session_decodes<T>(read: impl FnOnce() -> T) -> (T, usize, usize) {
    PROFILE.with_borrow_mut(|slot| {
        assert!(slot.is_none());
        *slot = Some(Profile::default());
    });
    let value = read();
    let (records, bytes) = session_profile();
    (value, records, bytes)
}

/// [`session_decodes`] for a future, which must run on this thread.
pub(super) async fn session_decodes_async<F: std::future::Future>(
    read: F,
) -> (F::Output, usize, usize) {
    PROFILE.with_borrow_mut(|slot| {
        assert!(slot.is_none());
        *slot = Some(Profile::default());
    });
    let value = read.await;
    let (records, bytes) = session_profile();
    (value, records, bytes)
}

fn session_profile() -> (usize, usize) {
    let profile = PROFILE.with_borrow_mut(|slot| slot.take().unwrap());
    let records = profile
        .decodes
        .iter()
        .filter(|(name, _)| name.ends_with("::SessionRecord"))
        .map(|(_, (count, _))| count)
        .sum();
    (
        records,
        profile.decodes.values().map(|(_, bytes)| bytes).sum(),
    )
}

pub(super) fn cache_hits<T>(read: impl FnOnce() -> T) -> (T, usize) {
    count_work("session projection cache hit", read)
}

impl Runner {
    pub async fn turn_ending_io_for_test(&self, reference: &str) -> usize {
        PROFILE.with_borrow_mut(|slot| {
            assert!(slot.is_none());
            *slot = Some(Profile::default());
        });
        self.host_reported(reference).await;
        let profile = PROFILE.with_borrow_mut(|slot| slot.take().unwrap());
        profile
            .counts
            .get("turn ending host I/O")
            .copied()
            .unwrap_or(0)
    }
}

pub(super) async fn decoded_bytes_async<F: std::future::Future>(read: F) -> (F::Output, usize) {
    PROFILE.with_borrow_mut(|slot| {
        assert!(slot.is_none());
        *slot = Some(Profile::default());
    });
    let value = read.await;
    let profile = PROFILE.with_borrow_mut(|slot| slot.take().unwrap());
    (
        value,
        profile.decodes.values().map(|(_, bytes)| bytes).sum(),
    )
}

pub fn print_profile(profile: Profile, ticks: usize) {
    for (name, n) in profile.counts {
        println!(
            "cause {name}: {n} total, {:.2}/tick",
            n as f64 / ticks as f64
        );
    }
    for (name, (n, bytes)) in profile.decodes {
        println!("decode {name}: {n} rows, {bytes} bytes");
    }
    let mut reads: Vec<_> = profile.reads.into_iter().collect();
    reads.sort_by_key(|(_, (_, cpu))| std::cmp::Reverse(*cpu));
    for (caller, (n, cpu)) in reads {
        println!("read {caller}: {n} calls, {cpu} us CPU");
    }
    let mut work: Vec<_> = profile.work.into_iter().collect();
    work.sort_by_key(|(_, (_, cpu))| std::cmp::Reverse(*cpu));
    for (name, (n, cpu)) in work {
        println!("work {name}: {n} calls over {ticks} samples, {cpu} us CPU");
    }
}
