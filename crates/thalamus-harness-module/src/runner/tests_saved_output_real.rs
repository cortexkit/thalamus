//! The file with the whole text of a cut tool result on a real host: the model gets the note
//! that names it in its next request, and the file opens on the route of the tool's calls. Each
//! host's own test starts its host and hands the chat over; what must hold is the same for all
//! four.
use crate::pi_head::open::tests::{call_as, run_end, went_out};
use crate::runner::tests_pre_tool_real::Chat;
use cortexkit_role_llm_runner::saved_output::{self, Opens};
use serde_json::{json, Value};
use std::path::Path;

pub(crate) async fn the_note_names_the_file_with_the_whole_text(mut chat: Chat<'_>) {
    let data = tempfile::tempdir().unwrap();
    let folder = data.path().canonicalize().unwrap();
    chat.runner.save_outputs_below(folder.clone());
    let (module, name, _) = chat.tool;
    let whole = "A line of the answer.\n".repeat(60 * 1024 / 22 + 1);
    chat.provider.tool_replies.lock().unwrap().insert(
        (module.into(), name.into()),
        json!({"content": [{"type": "text", "text": whole}]}),
    );
    let mut plan = chat.plan.take();
    let providers = plan["composition"]["providers"].as_array_mut().unwrap();
    let tools = providers
        .iter_mut()
        .filter(|provider| provider["provider"] == module)
        .flat_map(|provider| provider["tools"].as_array_mut().unwrap());
    for tool in tools.filter(|tool| tool["name"] == name) {
        let tags = tool["capabilities"].as_array_mut().unwrap();
        tags.push(json!(cortexkit_role_tool_provider::OUTPUT_READ_TOOL_TAG));
        tags.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
    }
    let digest = cortexkit_role_tool_provider::catalog::composition_digest;
    plan["composition_digest"] = json!(digest(&plan["composition"]).unwrap());

    let send = json!({"prompt": chat.prompt, "send_id": "long", "model": chat.model, "plan": plan});
    let sent = went_out(chat.runner, chat.owner, &send).await;
    let status = run_end(chat.runner, chat.owner, &sent["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");

    // The one file, below this module's folder.
    let own = folder.join(saved_output::FOLDER).join(crate::MODULE_ID);
    let below = |folder: &Path| -> Vec<_> {
        let entries = std::fs::read_dir(folder).unwrap();
        entries.map(|entry| entry.unwrap().path()).collect()
    };
    let files: Vec<_> = below(&own)
        .iter()
        .flat_map(|session| below(session))
        .collect();
    let [path] = files.as_slice() else {
        panic!("{files:?}");
    };
    assert_eq!(std::fs::read_to_string(path).unwrap(), whole);

    // The tool's own route opens it, and no other session's does.
    let bound = {
        let opened = chat.provider.opened.lock().unwrap();
        let routes = opened.iter().filter(|(to, ..)| to == module);
        let mut routes = routes.filter_map(|(_, session, _)| session.clone());
        routes.next_back().expect("the call had a route")
    };
    let harness = &chat.owner.identity.harness;
    let opens = |session: &str| saved_output::opens(&folder, harness, session, path);
    assert_eq!(opens(&bound), Opens::Yes);
    assert_eq!(opens("another"), Opens::OtherSession);

    // The request after the call has the note, whole.
    let named = format!("The output is saved in {}", path.display());
    let requests: Vec<Value> = (chat.requests)();
    let after = requests.last().unwrap().to_string();
    assert!(after.contains("[The runner cut this result: "), "{after}");
    assert!(after.contains(&named), "{after}");
    assert!(after.contains("at the latest; read it with a line range.]"));

    let calls = json!({"run_id": sent["run_id"]});
    let calls = call_as(chat.runner, chat.owner, "run.tool_calls", calls).await;
    let calls = calls.unwrap_or_else(|refusal| panic!("{refusal:?}"));
    assert_eq!(calls["calls"][0]["outcome"], "succeeded", "{calls}");
    let describe = call_as(chat.runner, chat.owner, "role.describe", json!({})).await;
    let describe = describe.unwrap_or_else(|refusal| panic!("{refusal:?}"));
    let declared = describe["capabilities"].as_array().unwrap();
    assert!(declared.contains(&json!("saved_output")), "{describe}");
}
