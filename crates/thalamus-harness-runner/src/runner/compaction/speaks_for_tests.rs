//! Whose words a relayed message carries, on the compaction entries the session's
//! provider is served (compaction contract W1.4 and W7, llm-runner §9.7.3a). The
//! `speaks_for` mark kept on the send that wrote a user message goes on that message's
//! entry, with the agent's name when the send gave one, only while the provider's
//! catalog entry declared `compaction-entry-speaks-for/v1` at the runner's last Setup.
//! The mark is in no checksum, so marks stored before entries carried them are served
//! with no digest, history version or view changing.

use std::sync::atomic::Ordering;

use cortexkit_role_compaction::COMPACTION_ENTRY_SPEAKS_FOR_PROVIDES;
use serde_json::{json, Value};

use super::rig::{mid, surface, Rig, Shape};

/// The rows of the rig's prompts, oldest first.
fn prompts(rig: &Rig) -> Vec<usize> {
    rig.host
        .rows
        .lock()
        .unwrap()
        .iter()
        .enumerate()
        .filter(|(_, row)| row["type"] == "user" || row["message"]["role"] == "user")
        .map(|(n, _)| n)
        .collect()
}

/// A two-turn session whose first prompt is an agent's words relayed as a notice, sent
/// with the agent's name, and whose second is another agent's words as a build from
/// before names stored them: `agent_id` alone, and no `notice_maps`. The provider's
/// catalog entry lists the capability when `declares` says so. One step has set the
/// provider up. Answers the two prompts' rows.
async fn relayed(shape: Shape, declares: bool) -> (Rig, [usize; 2]) {
    let mut rig = Rig::new(shape, shape.turns(0, 2, 1, 1_000)).await;
    rig.mc.unrecorded.store(false, Ordering::Relaxed);
    // The runner's index holds the session's messages, as intake writes it for every real
    // session: a read before a window looks its messages up there.
    rig.index();
    if declares {
        declare(&rig);
    }
    let rows = prompts(&rig);
    assert_eq!(rows.len(), 2, "{rows:?}");
    let (first, second) = (rows[0], rows[1]);
    rig.deliver_with(
        "prefrontal-core",
        first,
        json!({"notice_maps": true,
            "marks": {"notice": true, "speaks_for": {"agent_id": "agent-a", "name": "Ada"}}}),
    );
    rig.deliver_with(
        "prefrontal-core",
        second,
        json!({"marks": {"speaks_for": {"agent_id": "agent-b"}}}),
    );
    let (system, tools) = surface();
    rig.step(&system, &tools).await;
    (rig, [first, second])
}

/// The provider's catalog entry lists `compaction-entry-speaks-for/v1` from now on.
fn declare(rig: &Rig) {
    rig.mc
        .provides
        .lock()
        .unwrap()
        .push(COMPACTION_ENTRY_SPEAKS_FOR_PROVIDES.into());
}

/// The marks the two prompts of [`relayed`] carry, as a declaring provider is served them.
fn marks(first: usize, second: usize) -> Vec<(String, Value)> {
    vec![
        (mid(first), json!({"agent_id": "agent-a", "name": "Ada"})),
        (mid(second), json!({"agent_id": "agent-b"})),
    ]
}

/// The provider's `session.entries` read of the whole transcript in `detail` form.
async fn page(rig: &Rig, detail: &str) -> Value {
    rig.runner
        .compaction_serve(
            &rig.provider,
            cortexkit_role_compaction::ops::SESSION_ENTRIES,
            json!({"select": {"by": "after"}, "detail": detail}),
        )
        .await
        .unwrap_or_else(|refusal| panic!("session.entries refused: {refusal:?}"))
}

/// The provider's `session.applied_view` read.
async fn applied_view(rig: &Rig) -> Value {
    rig.runner
        .compaction_serve(
            &rig.provider,
            cortexkit_role_compaction::ops::SESSION_APPLIED_VIEW,
            json!({}),
        )
        .await
        .unwrap()
}

/// The session's history version, as its record stores it.
fn history_version(rig: &Rig) -> Value {
    rig.runner
        .store
        .read(&rig.key, |tx| tx.session::<Value>())
        .unwrap()
        .unwrap()["history_version"]
        .clone()
}

/// Each entry of `entries` that names an agent: its message id and the member.
fn speakers(entries: &Value) -> Vec<(String, Value)> {
    entries
        .as_array()
        .unwrap_or_else(|| panic!("no entries: {entries}"))
        .iter()
        .filter_map(|entry| {
            Some((
                entry["mid"].as_str()?.to_owned(),
                entry.get("speaks_for")?.clone(),
            ))
        })
        .collect()
}

/// `entries` with every `speaks_for` member taken out.
fn unattributed(entries: &Value) -> Value {
    let mut entries = entries.clone();
    for entry in entries.as_array_mut().unwrap() {
        entry.as_object_mut().unwrap().remove("speaks_for");
    }
    entries
}

/// The entries of the newest notice the provider was sent.
fn noticed(rig: &Rig) -> Value {
    rig.mc
        .calls_to("compaction.notice")
        .last()
        .expect("the provider was sent a notice")["params"]["entries"]
        .clone()
}

/// A provider that declared the capability is served each relayed message's agent on its
/// entry, in full and compact pages and in notices: the named agent with its name, and an
/// agent whose mark a build from before names stored with its id alone. A provider that
/// didn't is served the same entries without the member, byte for byte otherwise.
async fn an_entry_names_its_agent_only_for_a_provider_that_declared_it(shape: Shape) {
    let mut served = Vec::new();
    for declares in [false, true] {
        let (mut rig, [first, second]) = relayed(shape, declares).await;
        assert_eq!(rig.stored().setup.entry_speaks_for, declares);
        // A third relayed prompt, written after the step that set the provider up: a
        // notice carries only the entries newer than the one Setup named, so this is the
        // entry the notice brings.
        let third = rig.next();
        rig.prompt();
        let cy = json!({"agent_id": "agent-c", "name": "Cy"});
        rig.deliver_with(
            "prefrontal-core",
            third,
            json!({"notice_maps": true, "marks": {"notice": true, "speaks_for": cy}}),
        );
        let (system, tools) = surface();
        rig.step(&system, &tools).await;
        rig.runner.compaction_notify(&rig.key).await.unwrap();
        let (full, compact, notice) = (
            page(&rig, "full").await["entries"].clone(),
            page(&rig, "compact").await["entries"].clone(),
            noticed(&rig),
        );
        let (paged, in_notice) = if declares {
            let mut paged = marks(first, second);
            paged.push((mid(third), cy.clone()));
            (paged, vec![(mid(third), cy)])
        } else {
            (Vec::new(), Vec::new())
        };
        for entries in [&full, &compact] {
            assert_eq!(speakers(entries), paged, "declared: {declares}: {entries}");
        }
        assert_eq!(
            speakers(&notice),
            in_notice,
            "declared: {declares}: {notice}"
        );
        served.push([full, compact, notice]);
    }
    let [undeclared, declared] = [&served[0], &served[1]];
    for (undeclared, declared) in undeclared.iter().zip(declared) {
        assert_eq!(
            serde_json::to_vec(undeclared).unwrap(),
            serde_json::to_vec(&unattributed(declared)).unwrap()
        );
    }
}

#[tokio::test]
async fn opencode2_an_entry_names_its_agent_only_for_a_provider_that_declared_it() {
    an_entry_names_its_agent_only_for_a_provider_that_declared_it(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_an_entry_names_its_agent_only_for_a_provider_that_declared_it() {
    an_entry_names_its_agent_only_for_a_provider_that_declared_it(Shape::Pi).await;
}

/// Marks stored while the provider didn't declare the capability are served once a later
/// Setup finds it declared (the provider restarted on a release that reads them), and
/// nothing else moves: every entry's digest, the newest entry the head names, the applied
/// view, the session's history version, and no notice reports a refused view.
async fn stored_marks_are_served_once_declared_and_nothing_else_moves(shape: Shape) {
    let (mut rig, [first, second]) = relayed(shape, false).await;
    let (system, tools) = surface();
    // The view cuts through the first turn, so the session's window starts at the second
    // prompt.
    rig.hand_over(rig.next() - second).await;
    assert_eq!(rig.step(&system, &tools).await.view_version, Some(1));
    let before = (
        page(&rig, "full").await,
        applied_view(&rig).await,
        history_version(&rig),
    );
    assert!(speakers(&before.0["entries"]).is_empty(), "{}", before.0);
    assert_eq!(before.1["view"]["version"], 1, "{}", before.1);

    // The provider lost the session (it restarted), so the next step sets it up again.
    declare(&rig);
    rig.compaction()
        .sessions
        .setup_again(&rig.key)
        .await
        .unwrap();
    assert_eq!(
        rig.step(&system, &tools).await.view_version,
        Some(1),
        "the applied view still applies"
    );
    assert_eq!(rig.mc.calls_to("compaction.setup").len(), 2);
    assert!(rig.stored().setup.entry_speaks_for);
    let after = page(&rig, "full").await;
    assert_eq!(speakers(&after["entries"]), marks(first, second), "{after}");
    let mut stripped = after.clone();
    stripped["entries"] = unattributed(&after["entries"]);
    assert_eq!(stripped, before.0);
    assert_eq!(applied_view(&rig).await, before.1);
    assert_eq!(history_version(&rig), before.2);

    rig.runner.compaction_notify(&rig.key).await.unwrap();
    // The notice after the new Setup replays no entry: the provider reads them itself,
    // as the page above, and that is where it finds the marks.
    assert!(
        noticed(&rig).as_array().is_none_or(Vec::is_empty),
        "{}",
        noticed(&rig)
    );
    for notice in rig.mc.calls_to("compaction.notice") {
        let events = notice["params"]["events"].to_string();
        assert!(!events.contains("view_refused"), "{notice}");
    }
}

#[tokio::test]
async fn opencode2_stored_marks_are_served_once_declared_and_nothing_else_moves() {
    stored_marks_are_served_once_declared_and_nothing_else_moves(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_stored_marks_are_served_once_declared_and_nothing_else_moves() {
    stored_marks_are_served_once_declared_and_nothing_else_moves(Shape::Pi).await;
}

/// Every Setup reads the declaration again: after the provider restarts on a release
/// without it, its entries go without agents; a Setup whose catalog read fails counts as
/// no declaration, and still sets the provider up; the next Setup that reads it serves
/// the agents again. What the last Setup read is kept in the session's stored state.
#[tokio::test]
async fn each_setup_reads_the_declaration_again() {
    let (mut rig, [first, second]) = relayed(Shape::Opencode2, true).await;
    let (system, tools) = surface();
    let set_up_again = |rig: &mut Rig| {
        let compaction = rig.compaction();
        let key = rig.key.clone();
        async move { compaction.sessions.setup_again(&key).await.unwrap() }
    };
    assert_eq!(
        speakers(&page(&rig, "full").await["entries"]),
        marks(first, second)
    );

    rig.mc.provides.lock().unwrap().clear();
    set_up_again(&mut rig).await;
    rig.step(&system, &tools).await;
    // Without the declaration the stored Setup state is what it was before the member
    // existed; with it, the member is kept beside it.
    assert_eq!(
        serde_json::to_value(&rig.stored().setup).unwrap(),
        json!({"ready": true})
    );
    assert!(speakers(&page(&rig, "full").await["entries"]).is_empty());

    declare(&rig);
    rig.mc.catalog_down.store(true, Ordering::SeqCst);
    set_up_again(&mut rig).await;
    rig.step(&system, &tools).await;
    let stored = rig.stored();
    assert!(stored.setup.ready && !stored.setup.entry_speaks_for);
    assert!(speakers(&page(&rig, "full").await["entries"]).is_empty());

    rig.mc.catalog_down.store(false, Ordering::SeqCst);
    set_up_again(&mut rig).await;
    rig.step(&system, &tools).await;
    assert_eq!(
        serde_json::to_value(&rig.stored().setup).unwrap(),
        json!({"ready": true, "entry_speaks_for": true})
    );
    assert_eq!(
        speakers(&page(&rig, "full").await["entries"]),
        marks(first, second)
    );
    assert_eq!(rig.mc.calls_to("compaction.setup").len(), 4);
}
