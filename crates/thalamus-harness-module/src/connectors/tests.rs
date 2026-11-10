use super::*;
use subc_protocol::peer::OperatorApp;

const REQUEST: &[u8] = br#"{"method":"connectors.runner_sign_in"}"#;

struct Fixture {
    hosts: crate::opencode2::Hosts,
    outcomes: Vec<LoginOutcome>,
    listing: Value,
}

impl Fixture {
    fn new() -> Self {
        let ids = ["anthropic-auth", "openai-auth", "antigravity-auth"];
        Self {
            hosts: crate::opencode2::Hosts {
                logins: ids
                    .iter()
                    .map(|id| Login {
                        provider: (*id).into(),
                        method: "vault".into(),
                        plugin: Some((*id).into()),
                    })
                    .collect(),
                ..Default::default()
            },
            outcomes: ids
                .iter()
                .enumerate()
                .map(|(index, id)| LoginOutcome {
                    provider: (*id).into(),
                    method: "vault".into(),
                    signed_in: index != 2,
                    reason: (index == 2).then_some("login_exited"),
                    checked_at: 1_760_000_000_000 + index as u64,
                    exit_status: (index == 2).then_some(7),
                })
                .collect(),
            listing: json!({"result":{"credentials":[
                {"id":"oauth:anthropic:alice","type":"oauth","categories":["llm-provider"],"refresh_adapter":"anthropic","auth_method":"oauth","provider_ids":["anthropic"],"incarnation":"login-a"},
                {"id":"chatgpt:openai:alice","type":"oauth","categories":["llm-provider"],"refresh_adapter":"openai","auth_method":"chatgpt","provider_ids":["openai"]},
                {"id":"oauth:antigravity:alice","type":"oauth","categories":["llm-provider"],"refresh_adapter":"antigravity","auth_method":"antigravity","provider_ids":["google"]},
                {"id":"apikey:anthropic","type":"api_key","categories":["llm-provider"],"provider_ids":["anthropic-platform"]},
                {"id":"oauth:not-shared","type":"oauth","categories":[],"refresh_adapter":"anthropic"}
            ]}}),
        }
    }
    async fn reply(&self) -> Value {
        answer(Some(self), direct(), REQUEST).await.unwrap()
    }
}

#[async_trait::async_trait]
impl Source for Fixture {
    async fn sign_ins(&self) -> Vec<SignIn> {
        sign_ins(&self.hosts, &self.outcomes)
    }
    async fn credentials(&self) -> Result<Value, &'static str> {
        Ok(self.listing.clone())
    }
}

fn direct() -> Caller<'static> {
    static PEER: std::sync::LazyLock<RouteBindPeer> =
        std::sync::LazyLock::new(RouteBindPeer::default);
    Caller {
        principal: Some(&Principal::Direct),
        scoped: false,
        identity: None,
        peer: &PEER,
    }
}

#[tokio::test]
async fn runner_sign_in_joins_real_shares_and_copies_incarnation() {
    let fixture = Fixture::new();
    let reply = fixture.reply().await;
    assert_eq!(
        reply,
        json!([
            {"account":"oauth:anthropic:alice","plugin":"anthropic-auth","signedIn":true,"checkedAt":1_760_000_000_000_u64,"incarnation":"login-a"},
            {"account":"chatgpt:openai:alice","plugin":"openai-auth","signedIn":true,"checkedAt":1_760_000_000_001_u64},
            {"account":"oauth:antigravity:alice","plugin":"antigravity-auth","signedIn":false,"checkedAt":1_760_000_000_002_u64,"reason":"login_exited","exitStatus":7}
        ])
    );
    if let Some(path) = std::env::var_os("CONNECTORS_SAMPLES") {
        let path = std::path::PathBuf::from(path);
        std::fs::create_dir_all(&path).unwrap();
        let package = crate::tests::scratch::scratch("connector-sample-package");
        std::fs::write(
            package.join("package.json"),
            br#"{"name":"@cortexkit/opencode-anthropic-auth","version":"2.9.0"}"#,
        )
        .unwrap();
        let mut fixture = fixture;
        fixture.hosts.plugins.push(package);
        let failed_reply = fixture.reply().await;
        assert_eq!(failed_reply[0]["version"], "2.9.0");
        let mut working = Fixture::new();
        working.hosts.plugins = fixture.hosts.plugins.clone();
        working.outcomes[2].signed_in = true;
        working.outcomes[2].reason = None;
        let samples = [
            ("success", json!({"result":working.reply().await})),
            ("failed-sign-in", json!({"result":failed_reply})),
            (
                "empty",
                json!({"result":answer(None, direct(), REQUEST).await.unwrap()}),
            ),
            (
                "refusal",
                json!({"code":answer(None, Caller { principal: Some(&Principal::Unverified), ..direct() }, REQUEST).await.unwrap_err(), "message":"caller_forbidden"}),
            ),
        ];
        for (tag, reply) in samples {
            let sample = json!({"tag":tag,"operation":OPERATION,"reply":reply});
            std::fs::write(
                path.join(format!("{tag}.json")),
                format!("{}\n", serde_json::to_string_pretty(&sample).unwrap()),
            )
            .unwrap();
        }
    }
}

#[tokio::test]
async fn runner_sign_in_requires_every_tagged_login_and_uses_latest_time() {
    let mut fixture = Fixture::new();
    fixture.hosts.logins.push(Login {
        provider: "second".into(),
        method: "vault".into(),
        plugin: Some("anthropic-auth".into()),
    });
    assert_eq!(fixture.reply().await.as_array().unwrap().len(), 2);
    fixture.outcomes.push(LoginOutcome {
        provider: "second".into(),
        method: "vault".into(),
        signed_in: false,
        reason: Some("login_timed_out"),
        checked_at: 1_760_000_000_100,
        exit_status: None,
    });
    let reply = fixture.reply().await;
    assert_eq!(reply[0]["signedIn"], false);
    assert_eq!(reply[0]["reason"], "login_timed_out");
    assert_eq!(reply[0]["checkedAt"], 1_760_000_000_100_u64);
    fixture.hosts.logins[0].plugin = None;
    fixture.hosts.logins[3].plugin = None;
    assert_eq!(fixture.reply().await.as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn runner_sign_in_empty_before_start_and_without_outcomes() {
    assert_eq!(answer(None, direct(), REQUEST).await.unwrap(), json!([]));
    let root = crate::tests::scratch::scratch("connector-unstarted");
    let (_, ledger) = crate::tests::open(&root.join("store.db"));
    let host = crate::opencode2::Opencode2Host::new(
        ledger,
        crate::opencode2::Config {
            executable: root.join("must-not-run"),
            plugin: root.join("missing"),
            providers: json!({}),
            hosts: Fixture::new().hosts,
        },
        &root,
    );
    assert!(host.runner_sign_ins().await.is_empty());
    let mut fixture = Fixture::new();
    fixture.outcomes.clear();
    assert_eq!(fixture.reply().await, json!([]));
    assert!(!root.join("opencode2-server").exists());
}

#[tokio::test]
async fn runner_sign_in_reads_sealed_package_version_and_validates_login_ids() {
    let root = crate::tests::scratch::scratch("connector-package");
    std::fs::write(
        root.join("package.json"),
        br#"{"name":"@cortexkit/opencode-anthropic-auth","version":"9.8.7"}"#,
    )
    .unwrap();
    let mut fixture = Fixture::new();
    fixture.hosts.plugins.push(root.clone());
    assert_eq!(fixture.reply().await[0]["version"], "9.8.7");
    std::fs::write(
        root.join("package.json"),
        br#"{"name":"unrelated","version":"9.8.7"}"#,
    )
    .unwrap();
    assert!(fixture.reply().await[0].get("version").is_none());
    assert!(serde_json::from_value::<crate::opencode2::Hosts>(
        json!({"logins":[{"provider":"a","method":"vault","plugin":"unknown"}]})
    )
    .is_err());
    assert!(serde_json::from_value::<crate::opencode2::Hosts>(
        json!({"logins":[{"provider":"a","method":"vault"}]})
    )
    .is_ok());
}

#[tokio::test]
async fn runner_sign_in_admits_desktop_stamp_and_named_direct_only_for_this_op() {
    let fixture = Fixture::new();
    let peer =
        RouteBindPeer::new().with_operator_app(Some(OperatorApp::new("alfonso-desktop", 42)));
    let caller = Caller {
        principal: Some(&Principal::Unverified),
        peer: &peer,
        ..direct()
    };
    assert_eq!(
        answer(Some(&fixture), caller, REQUEST)
            .await
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        3
    );
    assert_eq!(fixture.reply().await.as_array().unwrap().len(), 3);
    assert_eq!(
        answer(None, direct(), br#"{"method":"connectors.other"}"#)
            .await
            .unwrap_err(),
        "unknown_method"
    );
    let wrong = RouteBindPeer::new().with_operator_app(Some(OperatorApp::new("other", 42)));
    assert_eq!(
        answer(
            None,
            Caller {
                peer: &wrong,
                ..direct()
            },
            REQUEST
        )
        .await
        .unwrap_err(),
        "caller_forbidden"
    );
}

#[tokio::test]
async fn runner_sign_in_admits_phone_and_cingulate_refuses_other_and_fed_sim() {
    let fixture = Fixture::new();
    let callosum = Principal::Reserved {
        module_id: "callosum".into(),
    };
    let phone = BindIdentity::new("fed-phone:123", "");
    let caller = || Caller {
        principal: Some(&callosum),
        identity: Some(&phone),
        ..direct()
    };
    assert_eq!(
        answer(Some(&fixture), caller(), REQUEST)
            .await
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        answer(
            None,
            Caller {
                scoped: true,
                ..caller()
            },
            REQUEST
        )
        .await
        .unwrap_err(),
        "caller_forbidden"
    );
    let sim = BindIdentity::new("fed-sim:123", "");
    assert_eq!(
        answer(
            None,
            Caller {
                identity: Some(&sim),
                ..caller()
            },
            REQUEST
        )
        .await
        .unwrap_err(),
        "caller_forbidden"
    );
    let cingulate = Principal::Reserved {
        module_id: "cingulate".into(),
    };
    assert_eq!(
        answer(
            Some(&fixture),
            Caller {
                principal: Some(&cingulate),
                ..direct()
            },
            REQUEST
        )
        .await
        .unwrap()
        .as_array()
        .unwrap()
        .len(),
        3
    );
    let other = Principal::Reserved {
        module_id: "other".into(),
    };
    assert_eq!(
        answer(
            None,
            Caller {
                principal: Some(&other),
                ..direct()
            },
            REQUEST
        )
        .await
        .unwrap_err(),
        "caller_forbidden"
    );
}
