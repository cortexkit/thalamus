//! The first half of the Pi move proof, compiled into the tests of the build at base
//! f4b1bf49e, where Pi heads still run as their own module, `thalamus-pi`: a head takes
//! turns with a plan tool call and an applied compaction view, Pi writes its marker, and
//! the head's store, session file and reads are saved to `$PI_MOVE_OUT`. The second half,
//! `pi_head::open::tests::moved` in the merged build, moves the session and compares.
//! `run.sh` beside this file puts it in place and runs both halves. Cargo builds no
//! test target from this folder: the file compiles only inside that base build.
use super::*;

/// Every page of `method` from `params` on, as `binding` reads it: `session.read` pages
/// by `next_from_ordinal`; `session.history` is read as one page, since its cursors are
/// opaque and name the session's reference.
pub(super) async fn pages(
    runner: &crate::runner::Runner,
    binding: &crate::runner::Binding,
    method: &str,
    params: Value,
) -> Vec<Value> {
    let mut params = params;
    let mut pages = Vec::new();
    for _ in 0..50 {
        let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
        let reply = runner
            .dispatch(binding, &body)
            .await
            .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"));
        let page: Value = serde_json::from_str(&reply).unwrap();
        let next = page["next_from_ordinal"].as_u64();
        pages.push(page);
        match next {
            Some(next) if method == "session.read" => params["from_ordinal"] = json!(next),
            _ => return pages,
        }
    }
    panic!("{method} never finished paging")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), python3 and PI_MOVE_OUT"]
async fn real_pi_head_before_the_move() {
    use crate::runner::test_providers::{attach_to_runner, Mc};
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    let out = PathBuf::from(std::env::var("PI_MOVE_OUT").expect("PI_MOVE_OUT names a folder"));
    std::fs::create_dir_all(&out).unwrap();
    let f = fixture();
    f.source.compaction.store(true, Ordering::SeqCst);
    let mc = Arc::new(Mc::default());
    attach_to_runner(&f.endpoint.runner, &f.store, &mc);
    let mut pi = start_real_pi(&f).await;
    let port = pi.port;
    let session = pi.session.clone();
    let core = head_binding(&session, "prefrontal-core");
    let runner = f.endpoint.runner.clone();
    let call = |binding: crate::runner::Binding, method: &'static str, params: Value| {
        let runner = runner.clone();
        async move {
            let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
            let reply = runner
                .dispatch(&binding, &body)
                .await
                .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"));
            serde_json::from_str::<Value>(&reply).unwrap()
        }
    };
    let plan = head_plan(true, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call(
        core.clone(),
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await;
    core_turn(&runner, &core, &mut pi, "first", "FIRST_TURN").await;
    core_turn(&runner, &core, &mut pi, "tool", "TOOL_TURN before the move").await;
    core_turn(&runner, &core, &mut pi, "third", "THIRD_TURN").await;

    // The provider cuts the first turn and puts a summary at the start.
    let mut provider = core.clone();
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    let page = call(
        provider.clone(),
        "session.entries",
        json!({"select": {"by": "after"}, "detail": "full"}),
    )
    .await;
    let entries = page["entries"].as_array().unwrap().clone();
    let mid_at = |ordinal: u64| -> String {
        entries
            .iter()
            .find(|entry| entry["ordinal"] == ordinal)
            .unwrap_or_else(|| panic!("no entry {ordinal}"))["mid"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let through = mid_at(3);
    let view = View::seal(
        1,
        vec![
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "head",
                        Role::User,
                        vec!["SUMMARY_MARKER of the first turn.".into()],
                    ),
                },
            ),
            Edit::new(
                1,
                EditOp::Cut {
                    through: through.clone(),
                },
            ),
        ],
    );
    let accepted = call(provider.clone(), "session.apply_view", json!({"view": view})).await;
    assert_eq!(accepted["answer"], "accepted", "{accepted}");
    core_turn(&runner, &core, &mut pi, "fourth", "FOURTH_TURN").await;
    // Pi writes its marker at the next turn boundary.
    core_turn(&runner, &core, &mut pi, "fifth", "FIFTH_TURN").await;
    let last_request = captures(port)
        .last()
        .expect("the model saw requests")["body"]["messages"]
        .clone();
    assert!(last_request.to_string().contains("SUMMARY_MARKER"));
    assert!(!last_request.to_string().contains("FIRST_TURN"));

    let reference = cortexkit_role_llm_runner::session_ref(
        &cortexkit_role_llm_runner::SessionIdentity {
            runner: "thalamus-pi",
            harness: "pi",
            session: &session,
        },
    );
    let observed = json!({
        "session": session,
        "session_ref": reference,
        "cwd": pi.root.path().join("work"),
        "through": through,
        "read": pages(&runner, &core, "session.read",
            json!({"from_ordinal": 1, "include_display_facts": true})).await,
        "history": pages(&runner, &core, "session.history",
            json!({"from_ordinal": 1, "limit": 100, "form": "display"})).await,
        "applied_view": call(provider.clone(), "session.applied_view", json!({})).await,
        "entries_head": call(provider.clone(), "session.entries",
            json!({"select": {"by": "after"}, "detail": "full"})).await["head"].clone(),
        "window_base": runner.compaction().unwrap().sessions.window_base(&reference).unwrap(),
        "last_request": last_request,
    });
    // Pi stops before its file is copied, so nothing is half written.
    let file = session_file(pi.root.path());
    let _ = pi.child.kill().await;
    let _ = pi.child.wait().await;
    std::fs::copy(&file, out.join("session.jsonl")).unwrap();
    // A consistent copy of the store, as a stopped module leaves it.
    let copy = out.join("store.db");
    let _ = std::fs::remove_file(&copy);
    rusqlite::Connection::open_with_flags(
        f._dir.path().join("store.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap()
    .execute("VACUUM INTO ?1", [copy.to_str().unwrap()])
    .unwrap();
    std::fs::write(
        out.join("before.json"),
        serde_json::to_vec_pretty(&observed).unwrap(),
    )
    .unwrap();
    eprintln!("PI_MOVE_BEFORE_SAVED {}", out.display());
}
