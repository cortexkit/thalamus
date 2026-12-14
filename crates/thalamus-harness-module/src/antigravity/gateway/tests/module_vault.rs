use cortexkit_claustrum_client::{
    CredentialResolver, CredentialResolverError, CredentialResolverFuture, ResolvedCredential,
};
use hyper::header::AUTHORIZATION;

use super::*;
use crate::antigravity::{gateway::native_forward::NativeForward, ports::vault::ModuleVault};

#[derive(Default)]
struct FakeResolver {
    results: Mutex<VecDeque<ResolvedCredential>>,
    reads: Mutex<Vec<(String, u64)>>,
    reports: Mutex<Vec<(String, u64, u16)>>,
}

impl FakeResolver {
    fn new(results: impl IntoIterator<Item = ResolvedCredential>) -> Arc<Self> {
        Arc::new(Self {
            results: Mutex::new(results.into_iter().collect()),
            ..Self::default()
        })
    }

    fn assert_reads(&self, count: usize) {
        assert_eq!(
            *self.reads.lock().unwrap(),
            vec![("credential-1".into(), 600_000); count]
        );
        assert!(self.results.lock().unwrap().is_empty());
    }
}

impl CredentialResolver for FakeResolver {
    fn resolve<'a>(
        &'a self,
        _: &'a str,
        _: Option<u64>,
        _: bool,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        panic!("expected a scoped read")
    }

    fn get_scoped<'a>(
        &'a self,
        _: &'a str,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        panic!("expected a scoped read with a minimum TTL")
    }

    fn get_scoped_with_min_ttl<'a>(
        &'a self,
        id: &'a str,
        min_ttl_ms: u64,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        Box::pin(async move {
            self.reads.lock().unwrap().push((id.into(), min_ttl_ms));
            Ok(self
                .results
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected scoped read"))
        })
    }

    fn report_auth_failure<'a>(
        &'a self,
        id: &'a str,
        version: u64,
        status: u16,
    ) -> CredentialResolverFuture<'a, Result<bool, CredentialResolverError>> {
        Box::pin(async move {
            self.reports
                .lock()
                .unwrap()
                .push((id.into(), version, status));
            Ok(true)
        })
    }
}

fn credential(version: u64, project: Option<&str>, token: &str) -> ResolvedCredential {
    let mut credential = ResolvedCredential::new(
        token.as_bytes().to_vec(),
        version.to_string(),
        Some(i64::MAX),
    );
    credential.project_id = project.map(str::to_owned);
    credential
}

async fn fixture(resolver: Arc<FakeResolver>, replies: Vec<Reply>) -> Fixture {
    Fixture::with_deps(replies, |address, services| {
        let vault = Arc::new(ModuleVault::new(resolver));
        GatewayDeps {
            forward: Arc::new(NativeForward::loopback(vault.clone(), address).unwrap()),
            vault,
            render: Arc::new(IdentityRender),
            routing: services.clone(),
            spend: services.clone(),
            payer: services,
        }
    })
    .await
}

#[tokio::test]
async fn vault_reads_scoped_token_and_project_again_after_401() {
    let resolver = FakeResolver::new([
        credential(11, Some("original-project"), "first-fixture-token"),
        credential(11, Some("original-project"), "first-fixture-token"),
        credential(19, Some("new-project"), "second-fixture-token"),
        credential(19, Some("new-project"), "second-fixture-token"),
    ]);
    let denied = || error(StatusCode::UNAUTHORIZED, "INVALID_TOKEN");
    let fixture = fixture(resolver.clone(), vec![denied(), denied()]).await;
    assert_eq!(
        fixture.generate(planner()).await.0,
        StatusCode::UNAUTHORIZED
    );
    resolver.assert_reads(4);
    let seen = fixture.upstream.seen.lock().unwrap();
    assert_eq!(seen.len(), 3); // the model lookup and two generations
    assert_eq!(seen[0].0[AUTHORIZATION], "Bearer first-fixture-token");
    assert_eq!(seen[1].0[AUTHORIZATION], "Bearer first-fixture-token");
    assert_eq!(seen[1].1["project"], "original-project");
    assert_eq!(seen[2].0[AUTHORIZATION], "Bearer second-fixture-token");
    assert_eq!(seen[2].1["project"], "new-project");
    assert_eq!(
        *resolver.reports.lock().unwrap(),
        [("credential-1".into(), 19, 401)]
    );
}

#[tokio::test]
async fn vault_refuses_a_login_without_a_project_before_forwarding() {
    let resolver = FakeResolver::new([credential(11, None, "fixture-token")]);
    let fixture = fixture(resolver.clone(), vec![]).await;
    let (status, body) = fixture.generate(planner()).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["error"]["status"],
        "project_unknown"
    );
    resolver.assert_reads(1);
    assert!(fixture.upstream.seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn vault_aligns_the_receipt_once_if_the_token_rotates_before_send() {
    for keeps_rotating in [false, true] {
        let resolver = FakeResolver::new([
            credential(11, Some("old-project"), "old-token"),
            credential(12, Some("new-project"), "new-token"),
            credential(12, Some("new-project"), "new-token"),
            credential(
                if keeps_rotating { 13 } else { 12 },
                Some("new-project"),
                "new-token",
            ),
        ]);
        let fixture = fixture(resolver.clone(), vec![success()]).await;
        let (status, body) = fixture.generate(planner()).await;
        let seen = fixture.upstream.seen.lock().unwrap();
        if keeps_rotating {
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap()["error"]["status"],
                "credential_rotated"
            );
            assert!(seen.is_empty());
        } else {
            assert_eq!(status, StatusCode::OK);
            assert_eq!(seen.len(), 2);
            for (headers, body) in seen.iter() {
                assert_eq!(headers[AUTHORIZATION], "Bearer new-token");
                assert_eq!(body["project"], "new-project");
            }
        }
        resolver.assert_reads(4);
        assert!(resolver.reports.lock().unwrap().is_empty());
        assert_eq!(
            fixture.services.rows.lock().unwrap().len(),
            usize::from(!keeps_rotating)
        );
    }
}

#[tokio::test]
async fn vault_reports_only_401_auth_failures() {
    let resolver = FakeResolver::new([]);
    let vault = ModuleVault::new(resolver.clone());
    let receipt = Receipt {
        account: Account {
            account_id: "selected-account".into(),
            credential_id: "antigravity:google:fixture".into(),
        },
        project: "fixture-project".into(),
        record_version: 37,
    };
    for status in [403, 429, 500, 503] {
        vault
            .report(&receipt, VaultReport::AuthFailure { status })
            .await;
    }
    vault
        .report(
            &receipt,
            VaultReport::Condition {
                reason: "provider_suspended",
                status: 403,
            },
        )
        .await;
    assert!(resolver.reports.lock().unwrap().is_empty());
    vault
        .report(&receipt, VaultReport::AuthFailure { status: 401 })
        .await;
    assert_eq!(
        *resolver.reports.lock().unwrap(),
        [("antigravity:google:fixture".into(), 37, 401)]
    );
}
