//! Dreamer check-ins, child reports and task-tool calls require the launch's
//! bearer token and the admitted parent session ID, so another session cannot
//! drive, report for or call tools on this session's dream attempts. The plugin
//! names an attempt only by entry and child ID; the MC credential stays here.
use super::*;

fn unavailable() -> Response<Full<Bytes>> {
    response(
        StatusCode::UNAUTHORIZED,
        json!({"error":"dreamer_unavailable"}),
    )
}

fn admitted(
    launch: &Mutex<LaunchState>,
    value: &Value,
    create: bool,
) -> Result<Arc<crate::mc_dreamer::Session>, Error> {
    let mut launch = launch.lock().map_err(|_| "bridge_state")?;
    if !launch.active
        || !launch.recorded
        || !launch.dreamer_host
        || launch.lane != Lane::V1
        || launch.magic_context.is_none()
        || launch.session.as_deref() != value["session_id"].as_str()
    {
        return Err("not_admitted".into());
    }
    if let Some(session) = &launch.dreamer {
        return Ok(session.clone());
    }
    if !create {
        return Err("dreamer_not_started".into());
    }
    let journal = launch.dreamer_journal.clone().ok_or("dreamer_disabled")?;
    let native = launch.session.clone().ok_or("session_missing")?;
    let (scope, root, harness) = launch.ui_binding.as_ref().ok_or("scope_missing")?;
    // Epochs change on reconnect. Child retirement belongs to the stable
    // project/session identity rather than to one transient route epoch.
    let binding = serde_json::to_string(&(&scope.owner, root, harness, &native))?;
    let route = launch.mc_relay.clone().ok_or("relay_missing")?;
    let session = crate::mc_dreamer::Session::new(binding, native, route, journal)?;
    launch.dreamer = Some(session.clone());
    Ok(session)
}

fn envelope_valid(value: &Value) -> bool {
    value["protocol_version"] == 2
        && uuid(&value["host_instance"])
        && uuid(&value["request_id"])
        && valid_id(&value["session_id"])
}

pub(super) async fn exchange(
    launch: &Mutex<LaunchState>,
    path: &str,
    value: Value,
) -> Response<Full<Bytes>> {
    if !envelope_valid(&value) {
        return response(StatusCode::BAD_REQUEST, json!({"error":"invalid_request"}));
    }
    let instance = value["host_instance"].as_str().expect("validated instance");
    let Ok(session) = admitted(launch, &value, path == "/bridge/v2/dreamer/check-in") else {
        return unavailable();
    };
    let reply = |key: &str, body: Value| {
        let mut reply = json!({"protocol_version":2,"request_id":value["request_id"]});
        reply[key] = body;
        response(StatusCode::OK, reply)
    };
    let failed = || {
        response(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error":"dreamer_unavailable"}),
        )
    };
    let invalid = || response(StatusCode::BAD_REQUEST, json!({"error":"invalid_event"}));
    if path == "/bridge/v2/dreamer/check-in" {
        let event = match value
            .get("event")
            .filter(|e| !e.is_null())
            .cloned()
            .map(serde_json::from_value)
            .transpose()
        {
            Ok(event) => event,
            Err(_) => return invalid(),
        };
        return match session.check_in_from(instance, event).await {
            Ok(command) => reply("command", command),
            Err(_) => failed(),
        };
    }
    if !valid_id(&value["entry_id"]) || !valid_id(&value["host_child_id"]) {
        return invalid();
    }
    let target = crate::mc_dreamer::Target {
        instance,
        entry_id: value["entry_id"].as_str().expect("validated entry"),
        host_child_id: value["host_child_id"].as_str().expect("validated child"),
    };
    let result = match path {
        "/bridge/v2/dreamer/event" => {
            let Ok(report) = serde_json::from_value(value["report"].clone()) else {
                return invalid();
            };
            session.report(target, report).await
        }
        "/bridge/v2/dreamer/tool" => {
            if !valid_id(&value["call_id"]) || !valid_id(&value["tool"]) {
                return invalid();
            }
            session
                .tool(
                    target,
                    value["call_id"].as_str().expect("validated call"),
                    value["tool"].as_str().expect("validated tool"),
                    &value["arguments"],
                )
                .await
        }
        _ => return response(StatusCode::NOT_FOUND, json!({"error":"not_found"})),
    };
    match result {
        Ok(result) => reply("result", result),
        Err(_) => failed(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn dreamer_requires_enabled_lane_capability_and_bound_admission() {
        let path = crate::tests::scratch::scratch("dreamer-admission").join("store.sqlite");
        let (store, _) = crate::tests::open(&path);
        let journal = crate::mc_dreamer::Journal::open(store).unwrap();
        for missing in [
            "active",
            "recorded",
            "capability",
            "lane",
            "mc",
            "setting",
            "session",
        ] {
            let mut launch = LaunchState {
                active: true,
                recorded: true,
                dreamer_host: true,
                session: Some("parent".into()),
                dreamer_journal: Some(journal.clone()),
                magic_context: Some(MagicContextLaunch {
                    host_runner: "/host-runner.mjs".into(),
                    project_root: "/project".into(),
                    storage_dir: "/store".into(),
                    config_path: "/config".into(),
                    connection_file: "/subc".into(),
                }),
                ..Default::default()
            };
            match missing {
                "active" => launch.active = false,
                "recorded" => launch.recorded = false,
                "capability" => launch.dreamer_host = false,
                "lane" => launch.lane = Lane::V2,
                "mc" => launch.magic_context = None,
                "setting" => launch.dreamer_journal = None,
                "session" => launch.session = Some("another-parent".into()),
                _ => unreachable!(),
            }
            let launch = Mutex::new(launch);
            for path in [
                "/bridge/v2/dreamer/check-in",
                "/bridge/v2/dreamer/event",
                "/bridge/v2/dreamer/tool",
            ] {
                let reply = exchange(&launch, path, json!({"protocol_version":2,"request_id":uuid::Uuid::new_v4().to_string(),"session_id":"parent","host_instance":uuid::Uuid::new_v4().to_string(),"event":null,"entry_id":"e","host_child_id":"c","call_id":"k","tool":"ctx_memory","arguments":{},"report":{"kind":"step"}})).await;
                assert_eq!(
                    reply.status(),
                    StatusCode::UNAUTHORIZED,
                    "missing {missing} allowed {path}"
                );
            }
            assert!(launch.lock().unwrap().dreamer.is_none());
        }
    }
}
