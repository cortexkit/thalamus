use super::*;

fn permission(corr: u64, call: u64, key: &str, mode: &str) -> Frame {
    let body = json!({
        "method":"elicitation/create",
        "params":{
            "mode":mode, "message":"Edit the file?",
            "requestedSchema":{"type":"object","properties":{"decision":{"type":"string","enum":["allow","deny"]}},"required":["decision"],"additionalProperties":false},
            "_meta":{"cortexkit/harness-permission":{"version":1,"in_reply_to":call,"call_key":key,"permission":"edit","patterns":["file.rs"],"always":["*"],"metadata":{},"exception":false}},
        },
    });
    wire(FrameType::Request, corr, body)
}

fn wire(ty: FrameType, corr: u64, body: Value) -> Frame {
    Frame::build(
        ty,
        Flags::new(false, Priority::Interactive, false),
        7,
        1,
        corr,
        body.to_string().into_bytes(),
    )
    .unwrap()
}

#[tokio::test]
async fn personal_tools_ask_on_the_call_route_and_never_treat_a_denial_as_accept() {
    io_watchdog(async {
        let scope = scope();
        let scope_ref = scope.scope_ref.clone();
        let (book, questions) = oneshot::channel();
        let (opened, mut peer, bind, _connection) = sdk::open_mode(true, |provider| async move {
            book.send(provider.questions.as_ref().unwrap().clone())
                .ok()
                .unwrap();
            provider
                .open_detailed(
                    "aft",
                    Some(&subc_protocol::BindIdentity::new("opencode", "app-chat")),
                    Some(&scope),
                )
                .await
                .unwrap()
        })
        .await;
        let questions = questions.await.unwrap();
        assert_eq!(bind["identity"]["harness"], "opencode");
        assert_eq!(bind["identity"]["session"], "app-chat");
        let capabilities = bind["consumer_capabilities"].as_array().unwrap();
        assert!(capabilities.contains(&json!("asks_person/v1")));
        assert!(!capabilities.contains(&json!("harness-display/v1")));
        for (index, key, outcome, action) in [
            (0, "allow", "allowed", "accept"),
            (1, "deny", "denied_by_rule", "decline"),
        ] {
            let route = opened.route.clone();
            let tool = tokio::spawn(async move {
                route
                    .request_tool(
                        json!({"name":"edit","call_key":key}),
                        Duration::from_secs(5),
                    )
                    .await
                    .unwrap()
            });
            let corr = read_frame(&mut peer).await.unwrap().unwrap().header.corr;
            let question_corr = 40 + index * 3;
            write_frame(&mut peer, &permission(question_corr, corr, key, "url"))
                .await
                .unwrap();
            let error = read_frame(&mut peer).await.unwrap().unwrap();
            assert_eq!(
                (error.header.ty, error.header.corr),
                (FrameType::Error, question_corr)
            );

            write_frame(&mut peer, &permission(question_corr + 1, corr, key, "form"))
                .await
                .unwrap();
            let question = questions.wait(&scope_ref, key).await;
            assert_eq!(question["permission"], "edit");
            write_frame(&mut peer, &permission(question_corr + 2, corr, key, "form"))
                .await
                .unwrap();
            let error = read_frame(&mut peer).await.unwrap().unwrap();
            assert_eq!(
                (error.header.ty, error.header.corr),
                (FrameType::Error, question_corr + 2)
            );

            let answer = json!({"question":question["id"],"outcome":outcome});
            questions.answer(
                &scope_ref,
                key,
                serde_json::from_value(answer.clone()).unwrap(),
            );
            questions.answer(&scope_ref, key, serde_json::from_value(answer).unwrap());
            let response = read_frame(&mut peer).await.unwrap().unwrap();
            assert_eq!(
                (response.header.ty, response.header.corr),
                (FrameType::Response, question_corr + 1)
            );
            let body: Value = serde_json::from_slice(&response.body).unwrap();
            assert_eq!(
                body["result"]["_meta"]["cortexkit/harness-permission"]["outcome"],
                outcome
            );
            assert_eq!(body["result"]["action"], action);
            if outcome == "allowed" {
                assert_eq!(body["result"]["content"], json!({"decision":"allow"}));
            } else {
                assert!(body["result"].get("content").is_none());
            }
            let result = json!({"edited":action == "accept"});
            write_frame(&mut peer, &wire(FrameType::Response, corr, result.clone()))
                .await
                .unwrap();
            assert_eq!(tool.await.unwrap(), result);
        }
    })
    .await;
}

#[tokio::test]
async fn personal_pi_alone_requests_and_collects_live_display_without_changing_model_or_record() {
    use crate::runner::post_tool::ResultKind;

    io_watchdog(async {
        for (personal, harness, allowed) in [
            (true, "pi", true),
            (true, "opencode", false),
            (true, "opencode2", false),
            (false, "pi", false),
        ] {
            let (opened, mut peer, bind, _connection) =
                sdk::open_mode(personal, |provider| async move {
                    provider
                        .open_detailed(
                            "aft",
                            Some(&subc_protocol::BindIdentity::new(harness, "app-chat")),
                            Some(&scope()),
                        )
                        .await
                        .unwrap()
                })
                .await;
            assert_eq!(
                bind["consumer_capabilities"]
                    .as_array()
                    .unwrap()
                    .contains(&json!("harness-display/v1")),
                allowed
            );
            let body = json!({"content":[{"type":"text","text":"model text"}]});
            let details = json!({"details":{"diff":"display only"}});
            let both = json!({"details":{"diff":"display only"},"structured":"one line"});
            let long = |bytes: usize| "x".repeat(bytes);
            let cases = [
                (None, None, false),
                (
                    Some(json!({"details":{"diff":"display only"},"future_ui_field":true})),
                    Some(details.clone()),
                    false,
                ),
                (Some(both.clone()), Some(both.clone()), false),
                (Some(json!({"details":"not an object"})), None, false),
                (Some(json!({"structured":null})), None, false),
                // Each member has a limit of its own, and one too long doesn't take the
                // other with it.
                (
                    Some(json!({"details":{"text":long(256 * 1024)},"structured":["row"]})),
                    Some(json!({"structured":["row"]})),
                    false,
                ),
                (
                    Some(json!({"details":{"diff":"display only"},"structured":long(1024 * 1024)})),
                    Some(details),
                    false,
                ),
                (Some(both), None, true),
            ];
            let hooks = ResultHooks::default();
            let policy = Policy::current(Format::V1);
            let standard = ProviderReply::new(body.clone())
                .read(policy.clone())
                .unwrap()
                .settle(&hooks, ResultKind::Result)
                .await;
            let expected_record = standard.recorded();
            let expected_model = standard.for_model();
            for (display, expected, withheld) in cases {
                let route = opened.route.clone();
                let tool = tokio::spawn(async move {
                    route
                        .request_model_tool(
                            json!({"name":"read","call_key":"call"}),
                            Duration::from_secs(5),
                        )
                        .await
                });
                let corr = read_frame(&mut peer).await.unwrap().unwrap().header.corr;
                let mut answer = body.clone();
                if let Some(display) = display {
                    answer["_meta"] = json!({"cortexkit/harness-display": display});
                }
                write_frame(&mut peer, &wire(FrameType::Response, corr, answer))
                    .await
                    .unwrap();
                let hooks = if withheld {
                    ResultHooks::unreadable()
                } else {
                    ResultHooks::default()
                };
                let intake = tool
                    .await
                    .unwrap()
                    .ok()
                    .unwrap()
                    .read(policy.clone())
                    .unwrap()
                    .settle(&hooks, ResultKind::Result)
                    .await;
                assert_eq!(intake.display, expected.filter(|_| allowed));
                if withheld {
                    assert_eq!(
                        intake.recorded()["result"]["errorCode"],
                        "post_tool_unavailable"
                    );
                } else {
                    assert_eq!(intake.recorded(), expected_record);
                    assert_eq!(intake.for_model(), expected_model);
                }
            }
        }
    })
    .await;
}

#[tokio::test]
async fn personal_tool_questions_end_with_the_call_or_its_route() {
    io_watchdog(async {
        let scope = scope();
        let scope_ref = scope.scope_ref.clone();
        let (book, questions) = oneshot::channel();
        let (opened, mut peer, _, _connection) = sdk::open_mode(true, |provider| async move {
            book.send(provider.questions.as_ref().unwrap().clone())
                .ok()
                .unwrap();
            provider
                .open_detailed(
                    "aft",
                    Some(&subc_protocol::BindIdentity::new("opencode", "app-chat")),
                    Some(&scope),
                )
                .await
                .unwrap()
        })
        .await;
        let questions = questions.await.unwrap();
        for key in ["finished", "disconnected"] {
            let route = opened.route.clone();
            let tool = tokio::spawn(async move {
                route
                    .request_tool(
                        json!({"name":"edit","call_key":key}),
                        Duration::from_secs(5),
                    )
                    .await
            });
            let corr = read_frame(&mut peer).await.unwrap().unwrap().header.corr;
            write_frame(&mut peer, &permission(90, corr, key, "form"))
                .await
                .unwrap();
            let question = questions.wait(&scope_ref, key).await;
            assert!(question["id"].is_string());
            if key == "finished" {
                write_frame(
                    &mut peer,
                    &wire(FrameType::Response, corr, json!({"finished":true})),
                )
                .await
                .unwrap();
                assert_eq!(tool.await.unwrap().unwrap(), json!({"finished":true}));
                let refusal = read_frame(&mut peer).await.unwrap().unwrap();
                assert_eq!(
                    (refusal.header.ty, refusal.header.corr),
                    (FrameType::Error, 90)
                );
            } else {
                drop(peer);
                assert!(tool.await.unwrap().is_err());
                assert!(questions.current(&scope_ref, key).is_none());
                return;
            }
            assert!(questions.current(&scope_ref, key).is_none());
        }
    })
    .await;
}
