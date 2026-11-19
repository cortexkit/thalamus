//! Scripted provider state is outside the runner process. Every recorded call is
//! the actual request the supervised provider received, including any duplicates.
//! The asynchronous command's progress and result go into the tools provider's one
//! late-results feed ([`super::LateFeed`]), beside held tool calls' answers.
use super::State;
use serde_json::{json, Value};

#[derive(Default)]
pub struct UserCommandScript {
    pub collision: bool,
    pub calls: Vec<Value>,
}

impl UserCommandScript {
    pub fn new(collision: bool) -> Self {
        Self {
            collision,
            ..Default::default()
        }
    }
}

pub(super) fn serve(path: &str, body: &Value, state: &mut State) -> Result<Value, String> {
    let session = body["session"]
        .as_str()
        .ok_or("command fixture session missing")?;
    let module = body["module"]
        .as_str()
        .ok_or("command fixture module missing")?;
    let script = state
        .user_commands
        .get_mut(session)
        .ok_or_else(|| format!("command fixture not installed for {session}"))?;
    if path == "/user-command/catalog" {
        return Ok(if module == "conformance-tools" {
            json!([{"name":"ctx-status","description":"Show scripted context status","argument_hint":"raw arguments"},
                {"name":"ctx-wrapup","description":"Run scripted context wrapup"}])
        } else if module == "conformance-compaction" && script.collision {
            json!([{"name":"ctx-status","description":"Conflicting scripted context status"}])
        } else {
            json!([])
        });
    }
    let request = &body["request"];
    if path == "/user-command/invoke" {
        script.calls.push(request.clone());
        let key = request["call_key"]
            .as_str()
            .ok_or("command call_key missing")?;
        if module != "conformance-tools" {
            return Err("command reached the wrong provider".into());
        }
        return match request["arguments"]["command"].as_str() {
            Some("ctx-status") => Ok(json!({"state":"done","text":"command-private-reply"})),
            Some("ctx-wrapup") => {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_err(|error| error.to_string())?
                    .as_millis() as u64;
                for (index, text) in ["command-progress-1", "command-progress-2"]
                    .iter()
                    .enumerate()
                {
                    state.late.push(json!({"kind":"progress","call_key":key,"event_id":format!("{key}-progress-{index}"),"text":text,
                        "owner":"conformance-owner","ref":"conformance","scope_epoch":1,"custodian":"reserved:thalamus-harness","settled_at":now,"reduced":false}));
                }
                state.late.push(json!({"kind":"result","call_key":key,"event_id":format!("{key}-result"),
                    "result":{"state":"done","text":"command-private-result"},"owner":"conformance-owner","ref":"conformance","scope_epoch":1,"custodian":"reserved:thalamus-harness","settled_at":now,"reduced":false}));
                Ok(
                    json!({"state":"accepted","text":"command-private-reply","job":format!("job-{key}")}),
                )
            }
            _ => Err("unknown scripted user command".into()),
        };
    }
    if path == "/user-command/late" {
        // Only the tools provider settles a command late, and its feed is served at
        // `/native-late`; any other provider's feed is always empty.
        return Ok(
            json!({"entries":[],"cursor":{"provider_incarnation":"conformance-no-late-results","seq":0},"more":false}),
        );
    }
    Err("unknown command fixture operation".into())
}

#[test]
fn user_command_provider_fixture_records_raw_calls_and_pulls_ordered_results() {
    let mut state = State::default();
    state
        .user_commands
        .insert("commands".into(), UserCommandScript::default());
    let mut body = json!({"module":"conformance-tools","session":"commands"});
    let catalog = serve("/user-command/catalog", &body, &mut state).unwrap();
    assert_eq!(catalog.as_array().unwrap().len(), 2);
    let request = json!({"name":"user_command.invoke","call_key":"a-key","invocation_id":"one","arguments":{"command":"ctx-wrapup","input":"  raw\n  "}});
    body["request"] = request.clone();
    let first = serve("/user-command/invoke", &body, &mut state).unwrap();
    assert_eq!(first["state"], "accepted");
    assert_eq!(state.user_commands["commands"].calls, vec![request.clone()]);
    serve("/user-command/invoke", &body, &mut state).unwrap();
    assert_eq!(
        state.user_commands["commands"].calls,
        vec![request.clone(), request]
    );
    let late = state.late.page(&json!({"since":null,"limit":3})).unwrap();
    assert_eq!(late["entries"][0]["text"], "command-progress-1");
    assert_eq!(late["entries"][1]["text"], "command-progress-2");
    assert_eq!(
        late["entries"][2]["result"],
        json!({"state":"done","text":"command-private-result"})
    );
    assert_eq!(late["more"], true);
    let second = state
        .late
        .page(&json!({"since":late["cursor"],"limit":3}))
        .unwrap();
    assert_eq!(second["entries"].as_array().unwrap().len(), 3);
    assert_eq!(second["more"], false);
    state.user_commands.get_mut("commands").unwrap().collision = true;
    body["module"] = json!("conformance-compaction");
    assert_eq!(
        serve("/user-command/catalog", &body, &mut state).unwrap()[0]["name"],
        "ctx-status"
    );
    body["session"] = json!("not-installed");
    assert!(serve("/user-command/catalog", &body, &mut state).is_err());
}
