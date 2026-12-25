//! A chat that began on Antigravity goes on in OpenCode 2 and comes back, with the real programs.
//! The agent numbers the steps of the new conversation from 0 again.
use super::super::harness_move_agy::{antigravity_host, start_antigravity, upstream, MODEL};
use super::packaged::cover_older_turns;
use super::*;
use crate::antigravity::host::AntigravityHost;
use crate::neutral::antigravity::{call_key, StepNames};
use crate::opencode2::Opencode2Host;
use crate::runner::host::{Host, ANTIGRAVITY, OPENCODE2};
use crate::runner::test_providers::{attach_with_moved_views, Mc};

/// The stand-in model calls a tool in a turn whose prompt holds this.
const TOOL_TURN: &str = "ANTIGRAVITY-AFTER-MOVE/NEWEST-SYNTHETIC-ANSWER";
const TOOL_ANSWER: &str = "MOVED-TOOL-ANSWER";
/// What another module says while that tool runs.
const NOTE: &str = "A-NOTE-FOR-THE-RUNNING-TURN";

/// One runner that serves both harnesses for real.
struct Module {
    runner: Arc<Runner>,
    agy: Arc<AntigravityHost>,
    watcher: tokio::task::JoinHandle<()>,
    _gateway: crate::wire::Antigravity,
}

/// Start the module on `rig`'s store, as after a restart when it ran there before.
async fn module(rig: &mut Rig, mc: &Arc<Mc>, model: std::net::SocketAddr) -> Module {
    rig.generation += 1;
    let agy = antigravity_host(
        rig,
        std::env::var_os("THALAMUS_ANTIGRAVITY_BIN").expect("set THALAMUS_ANTIGRAVITY_BIN"),
    );
    let opencode = Arc::new(Opencode2Host::new(
        rig.ledger.clone(),
        rig.config.clone(),
        &rig.root,
    ));
    opencode.set_generation(rig.generation);
    opencode.set_secrets(rig.secrets.clone());
    let runner = Runner::with_hosts(
        rig.store.clone(),
        crate::high_water::test_handle(&rig.store),
        rig.ledger.clone(),
        BTreeMap::from([
            (OPENCODE2.into(), opencode.clone() as Arc<dyn Host>),
            (ANTIGRAVITY.into(), agy.clone() as Arc<dyn Host>),
        ]),
        Some(Arc::new(ProviderHandle(rig.provider.clone()))),
    )
    .unwrap();
    let views = rig.root.join("translated-moved-views");
    attach_with_moved_views(&runner, &rig.store, mc, Some(views));
    runner.set_harness_move_root(rig.root.clone());
    seal_under(&runner, &rig.root);
    rig.running = crate::opencode2::start(&runner, opencode.clone())
        .await
        .unwrap();
    opencode.start_server().await.unwrap();
    let gateway = start_antigravity(&runner, rig, &agy, model).await;
    runner.background_recovery().await;
    let watcher = runner.spawn_watcher();
    Module {
        runner,
        agy,
        watcher,
        _gateway: gateway,
    }
}

/// `entry` without what a count or a later look at the chat may change.
fn lasting(entry: &Value) -> Value {
    fn strip(value: &mut Value) {
        match value {
            Value::Object(members) => {
                members.retain(|name, _| !name.contains("tokens"));
                members.values_mut().for_each(strip);
            }
            Value::Array(items) => items.iter_mut().for_each(strip),
            _ => {}
        }
    }
    let mut entry = entry.clone();
    strip(&mut entry);
    entry
}

fn mids(entries: &[Value]) -> Vec<String> {
    let mids = entries.iter().map(|entry| entry["mid"].as_str().unwrap());
    mids.map(str::to_owned).collect()
}

/// The words of the prompt or reply `entry`, if it has any.
fn words(entry: &Value) -> Option<&str> {
    let parts = entry["parts"].as_array().unwrap();
    parts.iter().find_map(|part| part["text"].as_str())
}

/// Read the whole chat in pages and each message by its id. `first` are the entries of the first
/// stay as they were read there, of which the first `closed` are sealed now.
async fn reads(case: &str, module: &Module, back: &Moved, first: &[Value]) -> Vec<Value> {
    let runner = &module.runner;
    let all = entries(runner, &back.binding, 0).await;
    let numbers: Vec<_> = all.iter().map(|entry| entry["ordinal"].as_u64()).collect();
    let counted: Vec<_> = (1..=all.len() as u64).map(Some).collect();
    assert_eq!(numbers, counted, "{case}: the pages follow each other");
    let ids = mids(&all);
    let different: std::collections::BTreeSet<_> = ids.iter().collect();
    assert_eq!(
        different.len(),
        ids.len(),
        "{case}: an id is used twice: {ids:?}"
    );
    for (now, then) in all.iter().zip(first) {
        assert_eq!(now["mid"], then["mid"], "{case}");
        assert_eq!(words(now), words(then), "{case}: {}", now["mid"]);
    }

    let provider = provider_of(&back.binding);
    for asked in all.chunks(8) {
        let select = json!({"by":"mids","mids":mids(asked)});
        let params = json!({"select":select,"detail":"full"});
        let page = call(runner, &provider, "session.entries", params)
            .await
            .unwrap();
        let found: Vec<_> = page["entries"]
            .as_array()
            .unwrap()
            .iter()
            .map(lasting)
            .collect();
        assert_eq!(found.len(), asked.len(), "{case}");
        for entry in asked {
            assert!(found.contains(&lasting(entry)), "{case}: {}", entry["mid"]);
        }
    }
    let (mut shown, mut from) = (Vec::new(), Some(1));
    while let Some(at) = from {
        let params = json!({"from_ordinal":at,"limit":7,"include_sealed":true});
        let page = call(runner, &back.binding, "session.read", params)
            .await
            .unwrap();
        shown.extend(page["messages"].as_array().unwrap().iter().cloned());
        from = page["next_from_ordinal"].as_u64();
    }
    for entry in &all {
        let Some(words) = words(entry) else { continue };
        let row = shown.iter().find(|row| row["mid"] == entry["mid"]);
        let row = row.unwrap_or_else(|| panic!("{case}: {} isn't shown", entry["mid"]));
        let words = serde_json::to_string(words).unwrap();
        assert!(
            row.to_string().contains(words.trim_matches('"')),
            "{case}: {row}"
        );
    }
    all
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, the module image and python3; loopback models"]
async fn real_harness_move_after_a_border_back_to_antigravity() {
    let mc = Arc::new(Mc::default());
    mc.provides
        .lock()
        .unwrap()
        .push(cortexkit_role_compaction::COMPACTION_SEALED_HISTORY_PROVIDES.into());
    let mut rig = Rig::start_with("return-to-agy", Some(mc.clone())).await;
    rig._watcher.abort();
    rig.running.release().await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("prefrontal-core".into(), "knowhow".into()),
        json!({"content":[{"type":"text","text":TOOL_ANSWER}]}),
    );
    let out = rig.root.join("agy-upstream");
    let (_model, addr) = upstream(&out);
    let mut both = module(&mut rig, &mc, addr).await;

    let mut source = rig.binding("antigravity-first");
    source.identity = BindIdentity::new(ANTIGRAVITY, "antigravity-first");
    let stamp = source.stamp.as_mut().unwrap();
    stamp.kind = subc_protocol::scope::ScopeKind::Head;
    stamp.owner_authorized = true;
    stamp.attributes.agent_id = Some("synthetic-agent".into());
    stamp.project_id = Some("synthetic-project".into());
    let folder = source.project_root().unwrap().canonicalize().unwrap();
    source.set_folder(folder.to_str().unwrap());
    let mut plan = plan(&["prefrontal-core"]);
    plan["compaction_item"] = json!({"provider":"magic-context","preset":"head"});
    plan["senders"] = json!([{"module":"aft","idle_start":true}]);
    plan.as_object_mut().unwrap().remove("model");
    let google = json!({"provider":"google","model":MODEL});
    // The agent names a conversation that begins with it, so the first message starts the chat.
    let start =
        json!({"send_id":"FIRST-STAY-1","prompt":"FIRST-STAY-1","plan":plan,"model":google});
    finish(&both.runner, &source, start).await;
    turn(&both.runner, &source, &format!("{TOOL_TURN} FIRST-STAY-2")).await;
    for n in 3..=6 {
        turn(&both.runner, &source, &format!("FIRST-STAY-{n}")).await;
    }
    let covered = cover_older_turns(&both.runner, &source, 1, 0, "FIRST-STAY-7").await;
    let stay = entries(&both.runner, &source, 0).await;
    let plain: Vec<_> = (0..)
        .map(|at| StepNames::plain().mid(at))
        .take(stay.len())
        .collect();
    assert_eq!(
        mids(&stay),
        plain,
        "a chat that began here names steps by their number"
    );

    let there = switch(&both.runner, &source, OPENCODE2, &model(), &plan, covered).await;
    let closed = there.list.sealed_through.ordinal;
    let first = &stay[..closed as usize];
    goes_on(&both.runner, &there, "OPENCODE", &|| {
        let captures = rig.captures().into_iter();
        captures.map(|request| request["body"].clone()).collect()
    })
    .await;
    let covered =
        cover_older_turns(&both.runner, &there.binding, 3, closed, "OPENCODE-TURN-4").await;
    let back = switch(
        &both.runner,
        &there.binding,
        ANTIGRAVITY,
        &google,
        &plan,
        covered,
    )
    .await;
    let border = back.list.sealed_through.clone();
    assert!(border.ordinal > closed, "messages closed on OpenCode 2 too");
    let reference = back.binding.session_ref().unwrap();
    let native = |module: &Module| {
        let session = module.runner.session(&reference).unwrap().unwrap();
        session.host.unwrap().native_id.0
    };
    let conversation = native(&both);
    let names = StepNames::after_border(conversation.parse().unwrap());
    let own: Vec<_> = (0..)
        .map(|at| names.mid(at))
        .take(back.list.messages.len())
        .collect();
    let listed = back.list.messages.iter().map(|row| row.entry.mid.clone());
    assert_eq!(listed.collect::<Vec<_>>(), own);
    let taken_in = entries(&both.runner, &back.binding, border.ordinal).await;
    assert_eq!(mids(&taken_in), own, "the module reads what the move wrote");

    turn(&both.runner, &back.binding, "SECOND-STAY-1").await;
    // The next step of this conversation has the number of one from the first stay.
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let before = rig.provider.requests.lock().unwrap().len();
    let held = format!("{TOOL_TURN} SECOND-STAY-2");
    let turn_with_note = turn(&both.runner, &back.binding, &held);
    let note = async {
        let called = || {
            let requests = rig.provider.requests.lock().unwrap();
            let mut new = requests[before..].iter();
            new.any(|(_, request)| request["name"] == "knowhow")
        };
        while !called() {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        let mut sender = back.binding.clone();
        sender.principal = Some(subc_protocol::Principal::Reserved {
            module_id: "aft".into(),
        });
        let note = json!({"send_id":"note","prompt":NOTE,"delivery":["tool_result","steer"]});
        call(&both.runner, &sender, "session.send", note)
            .await
            .unwrap();
        gate.add_permits(1);
    };
    tokio::join!(turn_with_note, note);
    *rig.provider.tool_gate.lock().unwrap() = None;
    // Cut at the border, a view covers nothing of the new conversation.
    apply(&both.runner, &back.binding, view(2, &border.mid)).await;
    turn(&both.runner, &back.binding, "SECOND-STAY-3").await;
    let sent = std::fs::read_to_string(out.join("requests.jsonl")).unwrap();
    let request = sent
        .lines()
        .find(|line| line.contains("SECOND-STAY-3"))
        .unwrap();
    assert_eq!(request.matches(NOTE).count(), 1, "{request}");
    let moved = taken_in.iter().filter_map(words);
    for text in moved.filter(|text| text.starts_with("OPENCODE-TURN-")) {
        assert!(request.contains(text), "{text} is missing: {request}");
    }

    let all = reads("after the return", &both, &back, first).await;
    let new = &all[border.ordinal as usize..];
    let own: Vec<_> = (0..).map(|at| names.mid(at)).take(new.len()).collect();
    assert_eq!(mids(new), own);
    let taken_twice = own.len().min(first.len());
    assert!(
        taken_twice > 3,
        "both stays have steps with the same numbers"
    );
    let calls = |entries: &[Value]| {
        let calls = entries
            .iter()
            .filter(|entry| entry.to_string().contains(TOOL_ANSWER));
        calls.count()
    };
    assert_eq!(calls(new), 1, "the new call has its result");
    let (at, call) = (0..)
        .zip(new)
        .flat_map(|(at, entry)| {
            let parts = entry["parts"].as_array().unwrap().iter();
            parts.map(move |part| (at, part))
        })
        .find(|(_, part)| part["kind"] == "tool")
        .unwrap();
    assert_eq!(call["delivered"][0]["text"], NOTE, "{call}");
    assert_eq!(call["output"], TOOL_ANSWER, "the tool's own words: {call}");
    let noted = all.iter().filter(|entry| entry.to_string().contains(NOTE));
    assert_eq!(noted.count(), 1, "no other call has the note");
    let key = call_key(&conversation, &names.mid(at), call["id"].as_str().unwrap());
    let record = both.runner.tool_call_record(&reference, &key).unwrap();
    assert!(record.is_some(), "the call was dispatched as {key}");
    assert_eq!(calls(&all), calls(first) + 1, "and the old one its own");

    both.watcher.abort();
    both.agy.shutdown().await;
    rig.running.release().await;
    both = module(&mut rig, &mc, addr).await;
    let again = reads("after a restart", &both, &back, first).await;
    let lasting = |entries: &[Value]| entries.iter().map(self::lasting).collect::<Vec<_>>();
    assert_eq!(lasting(&again), lasting(&all));
    turn(&both.runner, &back.binding, "SECOND-STAY-4").await;
    assert_eq!(
        native(&both),
        conversation,
        "the agent goes on in its conversation"
    );
    let longer = reads("after a turn", &both, &back, first).await;
    let own: Vec<_> = (0..)
        .map(|at| names.mid(at))
        .take(longer.len() - border.ordinal as usize)
        .collect();
    assert_eq!(mids(&longer[border.ordinal as usize..]), own);
    assert_eq!(lasting(&longer[..all.len()]), lasting(&all));
    assert!(longer.len() > all.len());

    both.watcher.abort();
    both.agy.shutdown().await;
    rig.running.shutdown().await;
}
