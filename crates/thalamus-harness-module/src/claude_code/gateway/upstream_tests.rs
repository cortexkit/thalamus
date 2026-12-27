use super::*;

// Frozen from the subscription path before adding company gateways. The expected
// model body is literal, not produced by the same renderer the assertions exercise.
const CLI_BODY: &str = r#"{ "model":"claude-haiku-5-5", "stream":true, "max_tokens":1024, "messages":[{"role":"user","content":"hello"}], "tools":[{"name":"mcp__thalamus__echo","description":"Echo","input_schema":{"type":"object","properties":{}}}] }"#;
const MODEL_BODY: &str = r#"{ "model":"claude-haiku-5-5", "stream":true, "max_tokens":1024, "messages":[{"role":"user","content":"hello"}], "tools":[{"name":"echo","description":"Echo","input_schema":{"type":"object","properties":{}}}] }"#;

fn wire_request() -> Captured {
    Captured {
        kind: "main".into(),
        path: "/v1/messages?beta=true&trace=one%2Ftwo".into(),
        headers: vec![
            (SESSION_HEADER.into(), SESSION.into()),
            ("x-api-key".into(), "replaced-by-launch-key".into()),
            ("authorization".into(), "Bearer company-added-token".into()),
            (
                "anthropic-beta".into(),
                "claude-code-20250219,custom-beta".into(),
            ),
            ("anthropic-version".into(), "2023-06-01".into()),
            ("x-app".into(), "incoming-app".into()),
            ("content-type".into(), "application/json".into()),
            ("accept-encoding".into(), "gzip".into()),
        ],
        body: CLI_BODY.into(),
    }
}

#[tokio::test]
async fn subscription_upstream_wire_bytes_are_pinned_before_gateway_support() {
    let rig = rig().await;
    let answer = rig.send_captured(&wire_request(), |_| {}).await;
    assert_eq!(answer.status, StatusCode::OK);
    let received = rig.provider.received.lock().unwrap();
    let got = &received[0];
    assert_eq!(got.path, "/v1/messages?beta=true&trace=one%2Ftwo");
    assert_eq!(got.body, MODEL_BODY.as_bytes());
    let mut actual: Vec<_> = got
        .headers
        .iter()
        .map(|(n, v)| (n.as_str(), v.to_str().unwrap().to_owned()))
        .collect();
    actual.sort();
    let mut expected = vec![
        ("accept-encoding", "identity".to_owned()),
        (
            "anthropic-beta",
            "claude-code-20250219,custom-beta,oauth-2025-04-20".to_owned(),
        ),
        ("anthropic-version", "2023-06-01".to_owned()),
        ("authorization", "Bearer token-one".to_owned()),
        ("content-length", MODEL_BODY.len().to_string()),
        ("content-type", "application/json".to_owned()),
        ("host", rig.provider.authority.clone()),
        ("x-app", "cli".to_owned()),
        (SESSION_HEADER, SESSION.to_owned()),
    ];
    expected.sort();
    assert_eq!(actual, expected);
}

#[cfg(feature = "test-support")]
mod gateways {
    use super::*;
    use crate::routing::GatewayAuthRefusal;
    use std::collections::BTreeMap;

    fn metadata(base_url: String, header: &str, scheme: AuthScheme) -> GatewayUpstream {
        GatewayUpstream {
            base_url,
            auth: GatewayAuth {
                header: header.into(),
                scheme,
            },
            headers: BTreeMap::new(),
            hosts: vec!["127.0.0.1".into()],
        }
    }

    async fn gateway_rig(
        prefix: &str,
        header: &str,
        scheme: AuthScheme,
        fixed: BTreeMap<String, String>,
    ) -> Rig {
        rig_with_source(FakeVault::new(), |vault, provider| {
            let mut gateway = metadata(
                format!("http://{}{prefix}", provider.authority),
                header,
                scheme,
            );
            gateway.headers = fixed;
            vault.with_test_upstreams(TestUpstreams(HashMap::from([(
                ONE.into(),
                Upstream::Gateway(gateway),
            )])))
        })
        .await
    }

    #[tokio::test]
    async fn company_gateways_receive_exact_paths_headers_and_rendered_body() {
        for (prefix, header, scheme, fixed, credential) in [
            (
                "",
                "authorization",
                AuthScheme::Bearer,
                BTreeMap::new(),
                "Bearer token-one",
            ),
            (
                "",
                "x-portkey-api-key",
                AuthScheme::Raw,
                BTreeMap::from([("x-portkey-provider".into(), "@anthropic-prod".into())]),
                "token-one",
            ),
            (
                "/v1/account/gateway/anthropic",
                "cf-aig-authorization",
                AuthScheme::Bearer,
                BTreeMap::new(),
                "Bearer token-one",
            ),
        ] {
            let rig = gateway_rig(prefix, header, scheme, fixed.clone()).await;
            let answer = rig
                .send_captured(&wire_request(), |headers| {
                    headers.push((header.into(), "untrusted-client-credential".into()));
                    headers.push(("anthropic-beta".into(), " second-beta ,third-beta ".into()));
                })
                .await;
            assert_eq!(answer.status, StatusCode::OK);
            {
                let received = rig.provider.received.lock().unwrap();
                assert_eq!(received.len(), 1);
                let got = &received[0];
                assert_eq!(
                    got.path,
                    format!("{prefix}/v1/messages?beta=true&trace=one%2Ftwo")
                );
                assert_eq!(got.body, MODEL_BODY.as_bytes());
                let mut actual: Vec<_> = got
                    .headers
                    .iter()
                    .map(|(n, v)| (n.as_str().to_owned(), v.to_str().unwrap().to_owned()))
                    .collect();
                actual.sort();
                let mut expected = BTreeMap::from([
                    ("accept-encoding".into(), "identity".into()),
                    ("anthropic-version".into(), "2023-06-01".into()),
                    ("content-length".into(), MODEL_BODY.len().to_string()),
                    ("content-type".into(), "application/json".into()),
                    ("host".into(), rig.provider.authority.clone()),
                    (SESSION_HEADER.into(), SESSION.into()),
                    (header.into(), credential.into()),
                ]);
                expected.extend(fixed);
                let mut expected: Vec<_> = expected.into_iter().collect();
                expected.extend([
                    (
                        "anthropic-beta".into(),
                        "claude-code-20250219,custom-beta".into(),
                    ),
                    ("anthropic-beta".into(), "second-beta ,third-beta".into()),
                ]);
                expected.sort();
                assert_eq!(actual, expected);
                assert!(!got.headers.contains_key("x-api-key"));
                assert!(!got.headers.contains_key("x-app"));
                assert!(got
                    .headers
                    .values()
                    .all(|v| !contains(v.as_bytes(), rig.secret.expose().as_bytes())));
            }
            let report = eventually(|| rig.sessions.billing_reports().pop()).await;
            let crate::payer::report::Read::Billing(report) =
                crate::payer::report::Report::read(&report)
            else {
                panic!("invalid billing report");
            };
            let row = crate::payer::report::Row::main(
                &report,
                "claude-code",
                SESSION,
                Some("req_standin_1".into()),
            );
            assert_eq!(row.provider, "anthropic");
            assert_eq!(row.model, "claude-haiku-5-5");
            assert_eq!(row.charge_basis, None, "Thalamus states no charge basis");
            assert_eq!(row.auth_selection, ONE);
        }
    }

    #[tokio::test]
    async fn gateway_auth_errors_are_local_other_error_bodies_pass_through() {
        for status in [401, 403, 429, 500] {
            let rig = gateway_rig(
                "/company",
                "authorization",
                AuthScheme::Bearer,
                BTreeMap::new(),
            )
            .await;
            let body = format!("company error {status}").into_bytes();
            rig.provider.replies.lock().unwrap().push_back(Reply {
                status,
                headers: vec![
                    ("content-type", "text/plain".into()),
                    ("retry-after-ms", "1234".into()),
                    ("x-company-error", "untouched".into()),
                ],
                body: body.clone(),
            });
            let before = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64;
            let answer = rig.send_captured(&wire_request(), |_| {}).await;
            let after = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64;
            assert_eq!(answer.status.as_u16(), status);
            if matches!(status, 401 | 403) {
                assert_eq!(answer.headers["content-type"], "application/json");
                assert_ne!(answer.body, body);
            } else {
                assert_eq!(answer.body, body);
                assert_eq!(answer.headers["content-type"], "text/plain");
            }
            assert_eq!(answer.headers["retry-after-ms"], "1234");
            assert!(!answer.headers.contains_key("x-company-error"));
            assert_eq!(
                rig.received(),
                1,
                "gateway errors are not OAuth refresh attempts"
            );
            assert!(rig.vault.failures.lock().unwrap().is_empty());
            assert_eq!(rig.vault.reads.lock().unwrap().len(), 1);
            if matches!(status, 401 | 403) {
                let refused = eventually(|| {
                    rig.sessions
                        .credential_refusals
                        .lock()
                        .unwrap()
                        .first()
                        .cloned()
                })
                .await;
                assert_eq!(refused.0, SESSION_REF);
                assert_eq!(
                    refused.2.account,
                    crate::routing::Choice {
                        account_id: "acct-1".into(),
                        credential_id: ONE.into(),
                        paid_credits: false,
                        method: None,
                        provider: None,
                    }
                );
                assert_eq!(
                    refused.2.status,
                    if status == 401 {
                        GatewayAuthRefusal::Unauthorized
                    } else {
                        GatewayAuthRefusal::Forbidden
                    }
                );
            } else if status == 429 {
                let reports = rig.sessions.routing_reports();
                assert!(reports.is_empty(), "{reports:?}");
                assert!(rig.sessions.limits.lock().unwrap().is_empty());
                let retry_times = rig.sessions.retry_at_ms.lock().unwrap();
                assert_eq!(retry_times.len(), 1);
                let at = retry_times[0];
                assert!(
                    (before + 1234..=after + 1234).contains(&at),
                    "{at}: {before}..{after}"
                );
            } else {
                assert!(rig.sessions.credential_refusals.lock().unwrap().is_empty());
                assert!(rig.sessions.limits.lock().unwrap().is_empty());
            }
        }
    }

    #[tokio::test]
    async fn subscription_auth_refusal_still_goes_only_to_the_vault() {
        let rig = rig().await;
        rig.provider.replies.lock().unwrap().push_back(Reply {
            status: 401,
            headers: vec![("content-type", "text/plain".into())],
            body: b"subscription refused".to_vec(),
        });
        let answer = rig.send_captured(&wire_request(), |_| {}).await;
        assert_eq!(answer.status, StatusCode::UNAUTHORIZED);
        assert_eq!(*rig.vault.failures.lock().unwrap(), [(ONE.into(), 1, 401)]);
        assert!(rig.sessions.credential_refusals.lock().unwrap().is_empty());
        assert!(rig.sessions.routing_reports().is_empty());
    }

    #[test]
    fn gateway_http_date_retry_after_keeps_the_given_backoff_time() {
        let account = credential::Account {
            credential_id: ONE.into(),
            account_id: "acct-1".into(),
            plan_tier: None,
            routing: None,
        };
        let headers = HeaderMap::from_iter([(
            "retry-after".parse().unwrap(),
            HeaderValue::from_static("Wed, 21 Oct 2015 07:28:00 GMT"),
        )]);
        let now = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_445_412_400);
        assert!(credential::rate_limited(&account, &headers, now).is_none());
        let wait = credential::gateway_retry_wait_secs(429, &headers, now);
        assert_eq!(wait, Some(80.0));
        assert_eq!(credential::backoff_at_ms(now, wait), 1_445_412_480_000);
    }

    #[tokio::test]
    async fn gateway_authentication_is_sensitive_and_uses_only_its_chosen_secret() {
        let vault = Vault::new(Arc::new(FakeVault::new()));
        let account = credential::Account {
            credential_id: ONE.into(),
            account_id: "acct-1".into(),
            plan_tier: None,
            routing: None,
        };
        let lease = vault.lease(&account, false).await.unwrap();
        let gateway = Upstream::Gateway(metadata(
            "http://127.0.0.1:4000".into(),
            "cf-aig-authorization",
            AuthScheme::Bearer,
        ));
        let incoming = HeaderMap::from_iter([
            (
                "authorization".parse().unwrap(),
                HeaderValue::from_static("Bearer company-token"),
            ),
            (
                "x-api-key".parse().unwrap(),
                HeaderValue::from_static("launch-secret"),
            ),
            (
                "cf-aig-authorization".parse().unwrap(),
                HeaderValue::from_static("untrusted-client-secret"),
            ),
        ]);
        let headers = forward::upstream_headers(&incoming, &lease.token, &gateway).unwrap();
        assert_eq!(headers["cf-aig-authorization"], "Bearer token-one");
        assert!(headers["cf-aig-authorization"].is_sensitive());
        assert!(!headers.contains_key("authorization"));
        assert!(!headers.contains_key("x-api-key"));
    }

    #[tokio::test]
    async fn every_request_uses_the_upstream_of_the_account_routing_chose() {
        let second = provider().await;
        let rig = rig_with_source(FakeVault::new(), |vault, first| {
            vault.with_test_upstreams(TestUpstreams(HashMap::from([
                (
                    ONE.into(),
                    Upstream::Gateway(metadata(
                        format!("http://{}/first", first.authority),
                        "authorization",
                        AuthScheme::Bearer,
                    )),
                ),
                (
                    TWO.into(),
                    Upstream::Gateway(metadata(
                        format!("http://{}/second", second.authority),
                        "x-portkey-api-key",
                        AuthScheme::Raw,
                    )),
                ),
            ])))
        })
        .await;
        rig.sessions
            .answer([chosen("acct-2", TWO), chosen("acct-1", ONE)]);
        for _ in 0..2 {
            assert_eq!(
                rig.send_captured(&wire_request(), |_| {}).await.status,
                StatusCode::OK
            );
        }
        let first = rig.provider.received.lock().unwrap();
        let second = second.received.lock().unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(second.len(), 1);
        assert_eq!(
            first[0].path,
            "/first/v1/messages?beta=true&trace=one%2Ftwo"
        );
        assert_eq!(first[0].headers["authorization"], "Bearer token-one");
        assert_eq!(
            second[0].path,
            "/second/v1/messages?beta=true&trace=one%2Ftwo"
        );
        assert_eq!(second[0].headers["x-portkey-api-key"], "token-two");
    }

    #[tokio::test]
    async fn gateway_credential_with_a_plan_sends_no_charge_basis() {
        let mut fake = FakeVault::new();
        fake.rows
            .get_mut()
            .unwrap()
            .iter_mut()
            .find(|row| row.id == ONE)
            .unwrap()
            .plan_tier = Some("enterprise".into());
        let rig = rig_with_source(fake, |vault, provider| {
            vault.with_test_upstreams(TestUpstreams(HashMap::from([(
                ONE.into(),
                Upstream::Gateway(metadata(
                    format!("http://{}", provider.authority),
                    "authorization",
                    AuthScheme::Bearer,
                )),
            )])))
        })
        .await;
        assert_eq!(
            rig.send_captured(&wire_request(), |_| {}).await.status,
            StatusCode::OK
        );
        let report = eventually(|| rig.sessions.billing_reports().pop()).await;
        assert!(report.get("charge_basis").is_none(), "{report}");
        assert_eq!(report["provider"], "anthropic");
        assert_eq!(report["credential_id"], ONE);
    }

    #[tokio::test]
    async fn invalid_gateway_metadata_is_refused_by_name_before_any_upstream_request() {
        let rig = rig_with_source(FakeVault::new(), |vault, provider| {
            let mut gateway = metadata(
                format!("http://{}", provider.authority),
                "authorization",
                AuthScheme::Bearer,
            );
            gateway.hosts = vec!["different.example".into()];
            vault.with_test_upstreams(TestUpstreams(HashMap::from([(
                ONE.into(),
                Upstream::Gateway(gateway),
            )])))
        })
        .await;
        let answer = rig.send_captured(&wire_request(), |_| {}).await;
        assert!(!answer.status.is_success());
        assert!(String::from_utf8(answer.body)
            .unwrap()
            .contains("gateway_hosts_mismatch"));
        assert_eq!(rig.received(), 0);
        assert!(rig.sessions.billing_reports().is_empty());
    }

    #[test]
    fn gateway_metadata_refuses_invalid_transport_host_and_header_shapes_by_name() {
        let good = metadata(
            "https://company.example/prefix".into(),
            "authorization",
            AuthScheme::Bearer,
        );
        let mut good = GatewayUpstream {
            hosts: vec!["company.example".into()],
            ..good
        };
        assert!(good.validate().is_ok());
        for url in [
            "http://company.example",
            "ftp://company.example",
            "https://user@company.example",
            "https://company.example:bad",
            "https://company.example:65536",
            "https://company.example:0",
            "https://company.example?key=x",
            "https://company.example#x",
            "https://company.example/",
            "/relative",
            "https://",
        ] {
            good.base_url = url.into();
            assert!(
                good.validate().unwrap_err().starts_with("gateway_"),
                "{url}"
            );
        }
        good.base_url = "https://company.example".into();
        good.hosts = vec!["other.example".into()];
        assert!(good
            .validate()
            .unwrap_err()
            .contains("gateway_hosts_mismatch"));
        good.hosts = vec!["company.example".into(), "other.example".into()];
        assert!(
            good.validate().is_ok(),
            "the endpoint host is in the credential's allowlist"
        );
        good.hosts.clear();
        assert!(good
            .validate()
            .unwrap_err()
            .contains("gateway_hosts_mismatch"));
        good.hosts = vec!["company.example".into()];
        for name in [
            "Host",
            "Authorization",
            "x-api-key",
            "Content-Length",
            "Connection",
            "proxy-authorization",
            "anthropic-beta",
            "x-app",
        ] {
            good.headers = BTreeMap::from([(name.into(), "placeholder".into())]);
            assert!(
                good.validate()
                    .unwrap_err()
                    .contains("gateway_fixed_header_refused"),
                "{name}"
            );
        }
        for value in ["{\"config\":true}", " [1]", "line\r\nbreak"] {
            good.headers = BTreeMap::from([("x-portkey-config".into(), value.into())]);
            assert!(good
                .validate()
                .unwrap_err()
                .contains("gateway_fixed_header_invalid"));
        }
        good.headers = BTreeMap::from([
            ("X-Provider".into(), "a".into()),
            ("x-provider".into(), "b".into()),
        ]);
        assert!(good.validate().unwrap_err().contains("duplicate"));
        good.headers.clear();
        good.auth.header = "bad header".into();
        assert!(good
            .validate()
            .unwrap_err()
            .contains("gateway_auth_header_invalid"));
        good.auth.header = "host".into();
        assert!(good
            .validate()
            .unwrap_err()
            .contains("gateway_auth_header_invalid"));
        for (url, host) in [
            ("http://localhost:4000", "localhost"),
            ("http://127.1.2.3:4000", "127.1.2.3"),
            ("http://[::1]:4000/prefix", "::1"),
        ] {
            let mut local = metadata(url.into(), "authorization", AuthScheme::Bearer);
            local.hosts = vec![host.into()];
            assert!(local.validate().is_ok(), "{url}");
        }
    }
}
