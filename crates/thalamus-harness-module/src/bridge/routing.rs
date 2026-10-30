use super::*;

pub(super) async fn exchange(
    state: &State,
    launch: &Mutex<LaunchState>,
    value: Value,
) -> Response<Full<Bytes>> {
    if value["protocol_version"] != PROTOCOL_VERSION
        || !uuid(&value["request_id"])
        || !valid_id(&value["session_id"])
    {
        return response(StatusCode::BAD_REQUEST, json!({"error":"invalid_request"}));
    }
    let session = {
        let launch = launch.lock().unwrap_or_else(|p| p.into_inner());
        if !launch.active
            || !launch.recorded
            || !launch.runner_managed
            || launch.session.as_deref() != value["session_id"].as_str()
        {
            return response(StatusCode::UNAUTHORIZED, json!({"error":"not_admitted"}));
        }
        launch.runner_session_ref.clone()
    };
    let runner = state
        .runner
        .read()
        .unwrap_or_else(|p| p.into_inner())
        .upgrade();
    let choice = match (runner, session) {
        (Some(runner), Some(session)) => runner.route_account(&session, &value).await,
        _ => Value::Null,
    };
    response(
        StatusCode::OK,
        json!({"protocol_version":PROTOCOL_VERSION,"request_id":value["request_id"],"choice":choice}),
    )
}

#[cfg(test)]
mod tests {
    use super::super::tests::post;
    use super::*;

    #[tokio::test]
    async fn routing_requires_private_token_admission_and_same_runner_session() {
        let bridge = Bridge::start(Arc::new(Health::default())).unwrap();
        let launch = bridge.launch().unwrap();
        let request = json!({"protocol_version":2,"request_id":uuid::Uuid::new_v4(),"session_id":"ses_a","op":"account_for","provider":"anthropic","model":"opus"});
        for token in ["wrong-token", launch.token.as_str()] {
            assert_eq!(
                post(&bridge.url, token, "/bridge/v2/routing", request.clone())
                    .await
                    .0,
                StatusCode::UNAUTHORIZED
            );
        }
        {
            let mut state = launch.state.lock().unwrap();
            state.session = Some("ses_a".into());
            state.recorded = true;
        }
        assert_eq!(
            post(
                &bridge.url,
                &launch.token,
                "/bridge/v2/routing",
                request.clone()
            )
            .await
            .0,
            StatusCode::UNAUTHORIZED
        );
        launch.set_runner_session(Some("runner-ref"));
        assert_eq!(
            post(
                &bridge.url,
                &launch.token,
                "/bridge/v2/routing",
                request.clone()
            )
            .await
            .1["choice"],
            Value::Null
        );
        let mut other = request.clone();
        other["session_id"] = json!("ses_b");
        assert_eq!(
            post(&bridge.url, &launch.token, "/bridge/v2/routing", other)
                .await
                .0,
            StatusCode::UNAUTHORIZED
        );
        launch.revoke();
        assert_eq!(
            post(&bridge.url, &launch.token, "/bridge/v2/routing", request)
                .await
                .0,
            StatusCode::UNAUTHORIZED
        );
    }
}
