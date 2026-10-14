use super::*;

const RECORDED: &str = include_str!("recorded.jsonl");

fn lines(bytes: &[u8]) -> impl Iterator<Item = &[u8]> {
    bytes
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
}

fn raw_frame(inbound: &Inbound) -> Option<&Value> {
    match inbound {
        Inbound::System(raw) | Inbound::Other(raw) => Some(raw),
        Inbound::Assistant(frame) | Inbound::User(frame) => Some(&frame.raw),
        Inbound::Result(result) => Some(&result.raw),
        Inbound::ControlRequest { request, .. } => Some(&request.raw),
        Inbound::Lifecycle { .. } | Inbound::ControlResponse { .. } => None,
    }
}

#[test]
fn golden_probe_frames_decode() {
    let frames: Vec<_> = lines(RECORDED.as_bytes()).collect();
    assert_eq!(frames.len(), 32, "every recorded shape must be checked");
    for (index, line) in frames.iter().enumerate() {
        let raw: Value = serde_json::from_slice(line).unwrap();
        let inbound = decode_line(line).unwrap_or_else(|e| panic!("golden {index}: {e}"));
        match index {
            0..=1 => assert!(matches!(&inbound, Inbound::Assistant(_))),
            2..=5 => {
                let expected = [
                    LifecycleState::Cancelled,
                    LifecycleState::Completed,
                    LifecycleState::Queued,
                    LifecycleState::Started,
                ];
                assert_eq!(
                    inbound,
                    Inbound::Lifecycle {
                        command_uuid: Uuid::parse_str(raw["command_uuid"].as_str().unwrap())
                            .unwrap(),
                        state: expected[index - 2].clone(),
                    }
                );
            }
            6 => {
                let Inbound::ControlRequest {
                    request_id,
                    request,
                } = &inbound
                else {
                    panic!("permission ask was not recognized");
                };
                assert_eq!(request.subtype, "can_use_tool");
                assert_eq!(request_id, raw["request_id"].as_str().unwrap());
                assert_eq!(request.raw["request"]["tool_name"], "Write");
            }
            7..=9 => {
                let Inbound::ControlResponse {
                    request_id,
                    response,
                } = &inbound
                else {
                    panic!("control response was not recognized");
                };
                assert_eq!(response, &raw["response"]);
                assert_eq!(request_id, response["request_id"].as_str().unwrap());
                let payload = &response["response"];
                let key = ["categories", "commands", "still_queued"][index - 7];
                assert!(payload.get(key).is_some(), "missing {key}");
            }
            10..=18 => {
                let Inbound::Result(result) = &inbound else {
                    panic!("result was not recognized");
                };
                let reasons = [
                    Some("aborted_streaming"),
                    None,
                    Some("aborted_streaming"),
                    Some("aborted_tools"),
                    None,
                    Some("api_error"),
                    Some("blocking_limit"),
                    Some("completed"),
                    Some("prompt_too_long"),
                ];
                assert_eq!(result.terminal_reason.as_deref(), reasons[index - 10]);
                assert_eq!(
                    result.subtype,
                    if index <= 11 {
                        "error_during_execution"
                    } else {
                        "success"
                    }
                );
                assert_eq!(result.is_error, matches!(index, 10 | 11 | 15 | 16 | 18));
                assert_eq!(
                    result.api_error_status,
                    matches!(index, 15 | 18).then_some(400)
                );
                assert_eq!(result.usage.as_ref(), raw.get("usage"));
            }
            19..=28 => assert!(matches!(&inbound, Inbound::System(_))),
            29..=31 => assert!(matches!(&inbound, Inbound::User(_))),
            _ => unreachable!(),
        }
        if let Some(retained) = raw_frame(&inbound) {
            assert_eq!(retained, &raw, "golden {index} lost raw fields");
        }
    }
}

#[test]
fn unknown_type_is_other_with_complete_raw() {
    let line = include_bytes!("unknown.json");
    let expected: Value = serde_json::from_slice(line).unwrap();
    assert_eq!(
        decode_line(line).unwrap(),
        Inbound::Other(expected),
        "unknown frame type must be retained"
    );
    for value in [
        json!({"type":"stream_event","event":{"type":"content_block_delta"},"future":true}),
        json!({"type":"keep_alive"}),
        json!({"type":"control_cancel_request","request_id":"same-id"}),
        json!({"type":"tool_progress","tool_use_id":"tool-id","future":true}),
    ] {
        assert_eq!(
            decode_line(&serde_json::to_vec(&value).unwrap()).unwrap(),
            Inbound::Other(value)
        );
    }
}

#[test]
fn unknown_fields_survive_in_raw_payloads() {
    for line in lines(include_bytes!("unknown-fields.jsonl")) {
        let expected: Value = serde_json::from_slice(line).unwrap();
        let inbound = decode_line(line).unwrap();
        match &inbound {
            Inbound::ControlResponse {
                request_id,
                response,
            } => {
                assert_eq!(request_id, "opaque-id");
                assert_eq!(response, &expected["response"]);
                assert_eq!(response["subtype"], "error");
                assert_eq!(response["error"], "refused");
            }
            _ => assert_eq!(raw_frame(&inbound).unwrap(), &expected),
        }
    }
}

#[test]
fn lifecycle_extra_fields_do_not_hide_uuid_or_state() {
    assert_eq!(
        decode_line(include_bytes!("lifecycle-extra.json")).unwrap(),
        Inbound::Lifecycle {
            command_uuid: Uuid::from_u128(2),
            state: LifecycleState::Started,
        }
    );
    let line = br#"{"type":"command_lifecycle","command_uuid":"00000000-0000-0000-0000-000000000002","state":"paused","future":true}"#;
    assert_eq!(
        decode_line(line).unwrap(),
        Inbound::Lifecycle {
            command_uuid: Uuid::from_u128(2),
            state: LifecycleState::Other("paused".into()),
        }
    );
}

#[test]
fn unicode_line_separator_is_string_content() {
    let line = include_bytes!("unicode.json");
    assert!(
        line.windows(3).any(|bytes| bytes == b"\xe2\x80\xa8"),
        "golden must contain literal U+2028 bytes"
    );
    let Inbound::User(frame) = decode_line(line).unwrap() else {
        panic!("expected user");
    };
    assert_eq!(
        frame.message["content"], "before\u{2028}after\u{2029}end",
        "Unicode separators are not frame boundaries"
    );
}

#[test]
fn framing_accepts_only_one_lf_delimited_object() {
    let object = br#"{"type":"system","subtype":"notice"}"#;
    let expected = decode_line(object).unwrap();
    assert_eq!(
        decode_line(&[object.as_slice(), b"\n"].concat()).unwrap(),
        expected
    );
    assert_eq!(
        decode_line(&[object.as_slice(), b"\r\n"].concat()).unwrap(),
        expected
    );
    for separator in [b"\n".as_slice(), b"\r", b"\xe2\x80\xa8", b"\xe2\x80\xa9"] {
        assert!(decode_line(&[object.as_slice(), separator, object.as_slice()].concat()).is_err());
    }
    assert!(decode_line(b"\n").is_err());
    assert!(decode_line(b"{\n\"type\":\"system\"}").is_err());
    assert!(decode_line(b"{\"type\":\"user\",\"message\":\"partial").is_err());
    assert!(decode_line(b"{\"type\":\"user\",\"message\":\"raw\nnewline\"}").is_err());
}

#[test]
fn malformed_known_frames_are_errors_not_silent_defaults() {
    for value in [
        json!(null),
        json!([]),
        json!({"type":7}),
        json!({"type":"user"}),
        json!({"type":"assistant","message":{},"uuid":"bad"}),
        json!({"type":"result","subtype":"success"}),
        json!({"type":"result","subtype":"success","is_error":"false"}),
        json!({"type":"result","subtype":"success","is_error":false,"api_error_status":65536}),
        json!({"type":"result","subtype":"success","is_error":false,"user_message_uuids":["bad"]}),
        json!({"type":"command_lifecycle","state":"started","command_uuid":"bad"}),
        json!({"type":"control_request","request_id":1,"request":{"subtype":"interrupt"}}),
        json!({"type":"control_request","request_id":"id","request":{}}),
        json!({"type":"control_response","request_id":"wrong-level","response":{}}),
    ] {
        assert!(
            decode_line(&serde_json::to_vec(&value).unwrap()).is_err(),
            "accepted {value}"
        );
    }
}

#[test]
fn result_echoes_all_uuids_and_falls_back_to_singular() {
    let first = Uuid::from_u128(1);
    let second = Uuid::from_u128(2);
    for (extra, expected) in [
        (json!({}), vec![]),
        (json!({"user_message_uuid":first}), vec![first]),
        (
            json!({"user_message_uuid":second,"user_message_uuids":[first,second]}),
            vec![first, second],
        ),
        (
            json!({"user_message_uuid":first,"user_message_uuids":[]}),
            vec![],
        ),
    ] {
        let mut raw =
            json!({"type":"result","subtype":"success","is_error":true,"api_error_status":null});
        raw.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let Inbound::Result(result) = decode_line(&serde_json::to_vec(&raw).unwrap()).unwrap()
        else {
            panic!("expected result");
        };
        assert_eq!(result.user_message_uuids, expected);
        assert!(
            result.is_error,
            "success subtype cannot erase provider errors"
        );
        assert_eq!(result.api_error_status, None);
        assert_eq!(result.terminal_reason, None);
        assert_eq!(result.usage, None);
    }
}

#[test]
fn user_round_trips_and_optional_fields_match_sdk() {
    for (priority, wire) in [
        (None, None),
        (Some(Priority::Now), Some("now")),
        (Some(Priority::Next), Some("next")),
        (Some(Priority::Later), Some("later")),
    ] {
        for client_composed in [false, true] {
            let msg = Outbound::User {
                uuid: Uuid::from_u128(1),
                text: "quote\" slash\\ newline\n".into(),
                priority,
                client_composed,
            };
            let bytes = encode(&msg);
            assert_eq!(bytes.last(), Some(&b'\n'));
            assert_eq!(bytes.iter().filter(|byte| **byte == b'\n').count(), 1);
            let raw: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(raw.get("priority").and_then(Value::as_str), wire);
            assert_eq!(
                raw.get("client_composed"),
                client_composed.then_some(&Value::Bool(true))
            );
            assert_eq!(raw["parent_tool_use_id"], Value::Null);
            assert_eq!(raw["message"]["role"], "user");
            let Inbound::User(frame) = decode_line(&bytes).unwrap() else {
                panic!("expected user");
            };
            assert_eq!(frame.uuid, Some(Uuid::from_u128(1)));
            assert_eq!(frame.message["content"], "quote\" slash\\ newline\n");
            assert_eq!(frame.raw, raw);
        }
    }
}

#[test]
fn control_request_ids_round_trip_without_normalization() {
    for request_id in ["", "opaque/not-a-uuid", "quote\"\\\n-id"] {
        for (msg, subtype) in [
            (
                Outbound::Interrupt {
                    request_id: request_id.into(),
                },
                "interrupt",
            ),
            (
                Outbound::ContextUsage {
                    request_id: request_id.into(),
                },
                "get_context_usage",
            ),
        ] {
            let bytes = encode(&msg);
            assert_eq!(bytes.last(), Some(&b'\n'));
            let expected = json!({"type":"control_request","request_id":request_id,"request":{"subtype":subtype}});
            assert_eq!(serde_json::from_slice::<Value>(&bytes).unwrap(), expected);
            assert_eq!(
                decode_line(&bytes).unwrap(),
                Inbound::ControlRequest {
                    request_id: request_id.into(),
                    request: ControlAsk {
                        subtype: subtype.into(),
                        raw: expected
                    }
                }
            );
        }
    }
}

#[test]
fn permission_answers_round_trip_in_inner_success_envelope() {
    let request_id = "permission\"/\\\n-id";
    for (decision, payload) in [
        (
            PermissionDecision::Allow {
                updated_input: json!({"answers":{"Question":"Choice"}}),
            },
            json!({"behavior":"allow","updatedInput":{"answers":{"Question":"Choice"}}}),
        ),
        (
            PermissionDecision::Deny {
                message: "denied\nby policy".into(),
            },
            json!({"behavior":"deny","message":"denied\nby policy"}),
        ),
    ] {
        let bytes = encode(&Outbound::PermissionAnswer {
            request_id: request_id.into(),
            decision,
        });
        assert_eq!(bytes.last(), Some(&b'\n'));
        assert_eq!(bytes.iter().filter(|byte| **byte == b'\n').count(), 1);
        let expected = json!({"subtype":"success","request_id":request_id,"response":payload});
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap(),
            json!({"type":"control_response","response":expected})
        );
        assert_eq!(
            decode_line(&bytes).unwrap(),
            Inbound::ControlResponse {
                request_id: request_id.into(),
                response: expected
            }
        );
    }
}
