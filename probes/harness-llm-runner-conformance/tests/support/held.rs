//! Provider-side held replies. Observations come from incoming tool requests;
//! publishing a late answer never writes runner state or host history.
use super::*;
use cortexkit_role_llm_runner_conformance::ScriptedLateEntry;
use cortexkit_role_tool_provider::late_results::{Cursor, LateEntry, LateResultsReply};

pub struct HeldScript {
    pub reason: String,
    pub call: Option<Value>,
    pub session: Option<String>,
    pub entry: Option<LateEntry>,
}

pub fn first(state: &mut State, body: &Value) -> Option<Value> {
    let call = &body["native_call"];
    let script = state.held.get_mut(&call["arguments"].to_string())?;
    let capabilities = body["bind"]["consumer_capabilities"].as_array()?;
    if ![
        cortexkit_role_tool_provider::TOOL_RESULT_V1_CAPABILITY,
        cortexkit_role_tool_provider::HELD_REPLY_V1,
    ]
    .iter()
    .all(|cap| capabilities.iter().any(|v| v.as_str() == Some(*cap)))
    {
        return None;
    }
    script.call = Some(call.clone());
    script.session = body["bind"]["identity"]["session"]
        .as_str()
        .map(str::to_owned);
    Some(
        json!({"conformance_mcp_result":{"content":[{"type":"text","text":"Waiting for the scripted late answer."}],"held":{"reason":script.reason}}}),
    )
}

pub fn late(state: &State, body: &Value) -> Value {
    let since = body["request"]["arguments"]["since"]["seq"]
        .as_u64()
        .unwrap_or(0);
    let all: Vec<_> = state
        .held
        .values()
        .filter(|s| s.session.as_deref() == body["session"].as_str())
        .filter_map(|s| s.entry.clone())
        .collect();
    json!(LateResultsReply {
        entries: all.iter().skip(since as usize).cloned().collect(),
        cursor: Cursor {
            provider_incarnation: format!("held-fixture-{}", std::process::id()),
            seq: all.len() as u64
        },
        more: false
    })
}

pub fn install(shared: &Shared, arguments: &Value, reason: &str) {
    shared.0.lock().unwrap().held.insert(
        arguments.to_string(),
        HeldScript {
            reason: reason.into(),
            call: None,
            session: None,
            entry: None,
        },
    );
}

pub fn call_key(shared: &Shared, arguments: &Value) -> Option<String> {
    shared
        .0
        .lock()
        .unwrap()
        .held
        .get(&arguments.to_string())?
        .call
        .as_ref()?["call_key"]
        .as_str()
        .map(str::to_owned)
}

pub fn publish(shared: &Shared, arguments: &Value, late: ScriptedLateEntry) -> Result<(), String> {
    let mut state = shared.0.lock().unwrap();
    let script = state
        .held
        .get_mut(&arguments.to_string())
        .ok_or("held call was not installed")?;
    let call = script
        .call
        .as_ref()
        .ok_or("provider has not received the held call")?;
    let key = call["call_key"]
        .as_str()
        .ok_or("incoming call has no call_key")?;
    let mut entry = LateEntry::new(
        late.kind(),
        "reserved:conformance-owner",
        "conformance",
        1,
        "reserved:thalamus-harness",
        key,
        format!("late:{key}"),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64,
    );
    if let Some(result) = late.result_body() {
        entry.result = Some(
            result
                .get("conformance_mcp_result")
                .cloned()
                .unwrap_or_else(|| json!({"content":[{"type":"text","text":result.to_string()}]})),
        );
    }
    entry.reason = late.reason().map(str::to_owned);
    script.entry = Some(entry);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn late_entries_use_provider_observed_keys_and_stay_in_the_native_session() {
        let shared: Shared = Arc::default();
        let arguments = json!({"marker":"held"});
        install(&shared, &arguments, "consent");
        let incoming = json!({"native_call":{"arguments":arguments,"call_key":"actual-key"},"bind":{"identity":{"session":"native-session"},"consumer_capabilities":["tool-result/v1","held-reply/v1"]}});
        let first = first(&mut shared.0.lock().unwrap(), &incoming).unwrap();
        assert_eq!(first["conformance_mcp_result"]["held"]["reason"], "consent");
        assert_eq!(call_key(&shared, &arguments).as_deref(), Some("actual-key"));
        publish(
            &shared,
            &arguments,
            ScriptedLateEntry::result(json!({"answer":"late"})),
        )
        .unwrap();
        let reply = late(
            &shared.0.lock().unwrap(),
            &json!({"session":"native-session","request":{"arguments":{"since":null}}}),
        );
        assert_eq!(reply["entries"][0]["call_key"], "actual-key");
        assert!(reply["entries"][0]["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("late"));
        assert_eq!(
            late(&shared.0.lock().unwrap(), &json!({"session":"different"}))["entries"],
            json!([])
        );
    }
}
