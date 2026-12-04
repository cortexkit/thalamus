//! Opt-in CPU accounting for the sweep's stand-in measurement. The hooks do no clock
//! reads unless the measuring test has enabled them on its current thread.
use super::*;
use crate::sqlite_integer::read_usize;
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::panic::Location;
use std::time::Duration;

#[derive(Default)]
pub(super) struct Profile {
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

    pub(super) fn work_calls(&self, name: &str) -> usize {
        self.work.get(name).map_or(0, |(calls, _)| *calls)
    }
}

thread_local! {
    static PROFILE: RefCell<Option<Profile>> = const { RefCell::new(None) };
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

fn cpu_us() -> u64 {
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

fn owner_of(n: usize) -> Binding {
    let mut owner = stand_in::owner();
    owner.identity = BindIdentity::new(crate::opencode2::HARNESS, format!("cost{n}"));
    owner
}

fn large_plan(rig: &stand_in::Fixture) -> Value {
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
pub(super) fn large_change(session: &mut SessionRecord, n: usize) {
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
    });
    session.change.refreshes = (0..10).map(|generation| super::session_change::AcceptedRefresh {
        generation, plan_identity: format!("prior-plan-{generation}"), policy: "notes_until_rebuild".into(),
        answer: json!({"generation": generation, "detail": "Earlier accepted plan change. ".repeat(110)}),
        required: false, system_note: None, refetch: None,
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

pub(super) fn decoded_bytes<T>(read: impl FnOnce() -> T) -> (T, usize) {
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
    pub(crate) async fn turn_ending_io_for_test(&self, reference: &str) -> usize {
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

fn print_profile(profile: Profile, ticks: usize) {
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

/// One minute's backstop pass, with intake writes five times per watcher tick. Both
/// clocks advance without sleeping; CPU is measured only while the sweep runs, not
/// during setup or intake. Run alone in release mode with `--ignored --nocapture`.
/// Set `THALAMUS_MEASURE_DRAIN_TICK` to measure just one drain check on the same fixture.
#[tokio::test(start_paused = true)]
#[ignore = "a measurement: run in release mode with --ignored --nocapture"]
async fn sweep_cost_with_frozen_plans_and_intake() {
    let rig = stand_in::fixture();
    rig.host
        .in_place
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let plan = large_plan(&rig);
    let mut busy = Vec::new();
    for n in 0..1_330 {
        let owner = owner_of(n);
        rig.call(
            &owner,
            "session.send",
            json!({"prompt": "hello", "send_id": "first", "plan": plan}),
        )
        .await
        .unwrap();
        let reference = owner.session_ref().unwrap();
        rig.handover_finished(&reference).await;
        rig.observe(&reference).await;
        let native = rig
            .runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .host
            .unwrap()
            .id;
        if n < 10 {
            busy.push((reference, native.0));
        } else {
            rig.host.answer(&native.0, "done");
            rig.observe(&reference).await;
        }
        if n < 30 {
            let mut session = rig
                .runner
                .session(&owner.session_ref().unwrap())
                .unwrap()
                .unwrap();
            session.head = true;
            if n < 25 {
                large_change(&mut session, 24);
            }
            rig.runner
                .store
                .write(&owner.session_ref().unwrap(), |tx| {
                    tx.put_session(&session, rig.runner.now())
                })
                .unwrap();
        }
    }
    let sample = rig.runner.session(&busy[0].0).unwrap().unwrap();
    let row_bytes: usize = rig
        .store
        .with_conn(|c| {
            c.query_row(
                "SELECT length(record) FROM harness_runner_session WHERE session_ref=?1",
                [&busy[0].0],
                |r| read_usize(r, 0),
            )
        })
        .unwrap();
    println!("sessions=1330 busy=10 tools={} tool_bytes={} whole_record_bytes={} stored_record_bytes={row_bytes}",
        sample.frozen[super::session_change::HOST_TOOLS].as_array().unwrap().len(),
        serde_json::to_vec(&sample.frozen[super::session_change::HOST_TOOLS]).unwrap().len(),
        serde_json::to_vec(&sample).unwrap().len());
    let mut history_sends = 0;
    for (n, (reference, _)) in busy.iter().enumerate() {
        let count = 1_500 + n * (3_821 - 1_500) / 9;
        let mut seed: SendRecord = rig
            .runner
            .store
            .snapshot(reference, |tx| Ok(tx.sends::<SendRecord>()?.pop()))
            .unwrap()
            .unwrap();
        seed.prompt = None;
        seed.reconcile_deadline_ms = None;
        for field in 0..10 {
            seed.fields
                .insert(format!("historical-field-{field}"), "a".repeat(64));
        }
        rig.runner
            .store
            .write(reference, |tx| {
                for i in 0..count {
                    let mut send = seed.clone();
                    send.send_id = format!("history-{i}");
                    send.run_id = format!("history-run-{i}");
                    send.delivery_id = format!("history-delivery-{i}");
                    send.delivered = Some(Delivered::new(if i % 3 == 0 { "step" } else { "turn" }));
                    tx.put_send(&send.send_id, &send)?;
                }
                Ok(())
            })
            .unwrap();
        history_sends += count;
    }
    println!("historical accepted/delivered sends={history_sends}, per busy session=1500..3821");
    let large_rows: (usize, usize, usize) = rig.store.with_conn(|c| c.query_row(
        "SELECT count(*), min(length(record)), max(length(record)) FROM harness_runner_session WHERE length(record)>100000", [],
        |r| Ok((read_usize(r, 0)?, read_usize(r, 1)?, read_usize(r, 2)?))
    )).unwrap();
    println!(
        "large inline change rows: {large_rows:?}; sample change bytes={}",
        serde_json::to_vec(&sample.change).unwrap().len()
    );
    let live_send_index: String = rig
        .store
        .with_conn(|c| {
            c.query_row(
                "SELECT sql FROM sqlite_schema WHERE name='harness_runner_live_send'",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    println!("live-send index: {live_send_index}");
    // Long-idle sessions have already stopped their private host. Keep thirty heads,
    // ten of them running; the other 1,300 are parked before timing starts.
    rig.clock
        .fetch_add(61_000, std::sync::atomic::Ordering::SeqCst);
    for _ in 0..4 {
        rig.runner.sweep().await;
    }
    // Skip the initial full sweep; measure a whole subsequent backstop pass.
    tokio::time::advance(Duration::from_secs(60)).await;
    // Measure the production path; functional tests still compare hits with SQLite.
    let _no_shadow = store::session_facts::without_shadow();
    if std::env::var_os("THALAMUS_MEASURE_DRAIN_TICK").is_some() {
        measure_drain_tick(&rig);
        return;
    }
    let mut ticks = Vec::new();
    let mut profile = Profile::default();
    for tick in 0..60 {
        for pass in 0..5 {
            tokio::time::advance(Duration::from_millis(200)).await;
            rig.clock
                .fetch_add(200, std::sync::atomic::Ordering::SeqCst);
            for (reference, native) in &busy {
                rig.host.sessions.lock().unwrap().get_mut(native).unwrap().rows.push(json!({
                    "id": format!("cost-{tick}-{pass}"), "type": "assistant",
                    "time": {"created": tick * 1000 + pass * 200, "completed": tick * 1000 + pass * 200},
                    "finish": "tool-calls", "content": [{"type": "text", "text": "Working on the next part."}]
                }));
                rig.runner.catch_up(reference).await;
            }
        }
        PROFILE.with_borrow_mut(|slot| *slot = Some(profile));
        let cpu = cpu_us();
        rig.runner.sweep().await;
        ticks.push(cpu_us() - cpu);
        profile = PROFILE.with_borrow_mut(|slot| slot.take().unwrap());
    }
    let total: u64 = ticks.iter().sum();
    ticks.sort_unstable();
    println!(
        "sweep CPU: {} ticks, mean {} us, p50 {} us, p95 {} us, max {} us",
        ticks.len(),
        total / ticks.len() as u64,
        ticks[30],
        ticks[57],
        ticks[59]
    );
    print_profile(profile, ticks.len());

    let health = crate::health::Health::default();
    health.runner(&rig.runner);
    let checks = 2_000;
    PROFILE.with_borrow_mut(|slot| *slot = Some(Profile::default()));
    let cpu = cpu_us();
    for _ in 0..checks {
        std::hint::black_box(health.report());
    }
    let total = cpu_us() - cpu;
    println!(
        "health CPU: {checks} checks, mean {:.2} us",
        total as f64 / checks as f64
    );
    print_profile(PROFILE.with_borrow_mut(|slot| slot.take().unwrap()), checks);
}

fn measure_drain_tick(rig: &stand_in::Fixture) {
    let host = crate::opencode2::held::HOST_ID;
    rig.runner.begin_host_drain(
        host,
        held_ends::HeldHost::Opencode2,
        "measure a changed launch".into(),
        Duration::from_secs(600),
    );
    let started = std::time::Instant::now();
    let cpu = cpu_us();
    let idle = rig.runner.host_drain_idle(host).unwrap();
    println!(
        "drain tick: {} us CPU, {} us wall",
        cpu_us() - cpu,
        started.elapsed().as_micros()
    );
    assert!(!idle, "the ten running turns must keep the old server busy");
    assert_eq!(rig.runner.host_drain_health()[host]["running_turns"], 10);
}
