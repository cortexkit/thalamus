//! Executor check-ins require the launch's bearer token and the admitted parent
//! session ID, so another session cannot run or report this session's claims.
use super::*;

pub(super) async fn exchange(launch: &Mutex<LaunchState>, value: Value) -> Response<Full<Bytes>> {
    let unavailable = || {
        response(
            StatusCode::UNAUTHORIZED,
            json!({"error":"historian_unavailable"}),
        )
    };
    if value["protocol_version"] != 2
        || !uuid(&value["host_instance"])
        || !uuid(&value["request_id"])
        || !valid_id(&value["session_id"])
    {
        return response(StatusCode::BAD_REQUEST, json!({"error":"invalid_request"}));
    }
    let admitted = (|| -> Result<Arc<crate::mc_historian::Session>, Error> {
        let mut launch = launch.lock().map_err(|_| "bridge_state")?;
        if !launch.active
            || !launch.recorded
            || !launch.historian_host
            || launch.lane != Lane::V1
            || launch.magic_context.is_none()
            || launch.session.as_deref() != value["session_id"].as_str()
        {
            return Err("not_admitted".into());
        }
        if let Some(session) = &launch.historian {
            return Ok(session.clone());
        }
        let journal = launch
            .historian_journal
            .clone()
            .ok_or("historian_disabled")?;
        let native = launch.session.clone().ok_or("session_missing")?;
        let (scope, root, harness) = launch.ui_binding.as_ref().ok_or("scope_missing")?;
        // Epochs change on reconnect. Child retirement belongs to the stable
        // project/session identity rather than to one transient route epoch.
        let binding = serde_json::to_string(&(&scope.owner, root, harness, &native))?;
        let route = launch.mc_relay.clone().ok_or("relay_missing")?;
        let session = crate::mc_historian::Session::new(binding, native, route, journal)?;
        launch.historian = Some(session.clone());
        Ok(session)
    })();
    let Ok(session) = admitted else {
        return unavailable();
    };
    let event = match value
        .get("event")
        .filter(|e| !e.is_null())
        .cloned()
        .map(serde_json::from_value)
        .transpose()
    {
        Ok(event) => event,
        Err(_) => return response(StatusCode::BAD_REQUEST, json!({"error":"invalid_event"})),
    };
    match session
        .check_in_from(
            value["host_instance"].as_str().expect("validated instance"),
            event,
        )
        .await
    {
        Ok(command) => response(
            StatusCode::OK,
            json!({"protocol_version":2,"request_id":value["request_id"],"command":command}),
        ),
        Err(_) => response(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error":"historian_unavailable"}),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn historian_requires_enabled_lane_capability_and_bound_admission() {
        let path = crate::tests::scratch::scratch("historian-admission").join("store.sqlite");
        let (store, _) = crate::tests::open(&path);
        let journal = crate::mc_historian::Journal::open(store).unwrap();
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
                historian_host: true,
                session: Some("parent".into()),
                historian_journal: Some(journal.clone()),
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
                "capability" => launch.historian_host = false,
                "lane" => launch.lane = Lane::V2,
                "mc" => launch.magic_context = None,
                "setting" => launch.historian_journal = None,
                "session" => launch.session = Some("another-parent".into()),
                _ => unreachable!(),
            }
            let launch = Mutex::new(launch);
            let reply = exchange(&launch, json!({"protocol_version":2,"request_id":uuid::Uuid::new_v4().to_string(),"session_id":"parent","host_instance":uuid::Uuid::new_v4().to_string(),"event":null})).await;
            assert_eq!(
                reply.status(),
                StatusCode::UNAUTHORIZED,
                "missing {missing} allowed historian check-in"
            );
            assert!(launch.lock().unwrap().historian.is_none());
        }
    }
}
