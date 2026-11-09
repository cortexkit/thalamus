//! Provider-side held replies. Observations come from incoming tool requests;
//! publishing a late answer never writes runner state or host history.
use super::*;
use cortexkit_role_llm_runner_conformance::ScriptedLateEntry;
use cortexkit_role_tool_provider::late_results::LateEntry;

pub struct HeldScript {
    pub reason: String,
    pub call: Option<Value>,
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
    Some(
        json!({"conformance_mcp_result":{"content":[{"type":"text","text":"Waiting for the scripted late answer."}],"held":{"reason":script.reason}}}),
    )
}

pub fn install(shared: &Shared, arguments: &Value, reason: &str) {
    shared.0.lock().unwrap().held.insert(
        arguments.to_string(),
        HeldScript {
            reason: reason.into(),
            call: None,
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

/// Add the held call's late answer to the provider's one late-results feed
/// ([`super::LateFeed`]), which the runner reads through any of its routes. The call is a
/// held reply's or a call-yield fixture's ([`super::call_yield`]), by the key it reached
/// the provider under.
pub fn publish(shared: &Shared, arguments: &Value, late: ScriptedLateEntry) -> Result<(), String> {
    let mut state = shared.0.lock().unwrap();
    let key = match state.held.get(&arguments.to_string()) {
        Some(script) => script
            .call
            .as_ref()
            .ok_or("provider has not received the held call")?["call_key"]
            .as_str()
            .ok_or("incoming call has no call_key")?
            .to_owned(),
        None => state
            .call_yields
            .get(&arguments.to_string())
            .ok_or("held call was not installed")?
            .call_key
            .clone()
            .ok_or("provider has not received the held call")?,
    };
    let key = key.as_str();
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
    let entry = serde_json::to_value(&entry).map_err(|error| error.to_string())?;
    state.late.push(entry);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn late_entries_use_provider_observed_keys_and_join_the_providers_one_feed() {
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
        // The provider's custodian is the runner module, not a session, so a read through
        // any session's route finds the entry.
        let reply = shared
            .0
            .lock()
            .unwrap()
            .late
            .page(&json!({"since":null}))
            .unwrap();
        assert_eq!(reply["entries"][0]["call_key"], "actual-key");
        assert_eq!(
            reply["entries"][0]["custodian"],
            "reserved:thalamus-harness"
        );
        assert!(reply["entries"][0]["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("late"));
    }
}
