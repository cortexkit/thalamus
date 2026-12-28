use cortexkit_claustrum_client::{
    CredentialErrorClass, CredentialResolver, CredentialResolverError, CredentialResolverFuture,
    ResolvedCredential,
};
use hyper::header::AUTHORIZATION;

use super::*;
use crate::antigravity::{gateway::native_forward::NativeForward, ports::vault::ModuleVault};

#[derive(Default)]
pub(in crate::antigravity) struct FakeResolver {
    results: Mutex<VecDeque<ResolvedCredential>>,
    /// What every read after the last result ends with.
    pub(in crate::antigravity) refuses: Option<CredentialErrorClass>,
    pub(in crate::antigravity) reads: Mutex<Vec<(String, u64)>>,
    reports: Mutex<Vec<(String, u64, u16)>>,
    pub(in crate::antigravity) conditions: Mutex<Vec<(String, u64, String, u16)>>,
}

impl FakeResolver {
    pub(in crate::antigravity) fn new(
        results: impl IntoIterator<Item = ResolvedCredential>,
    ) -> Arc<Self> {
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
            let result = self.results.lock().unwrap().pop_front();
            result.ok_or_else(|| {
                let class = self.refuses.expect("unexpected scoped read");
                CredentialResolverError::new(class, "refused")
            })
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

    fn report_condition<'a>(
        &'a self,
        id: &'a str,
        version: u64,
        reason: &'a str,
        status: u16,
        action_url: Option<&'a str>,
        enrollment_token: Option<&'a str>,
    ) -> CredentialResolverFuture<'a, Result<bool, CredentialResolverError>> {
        Box::pin(async move {
            assert_eq!(action_url, None);
            assert_eq!(enrollment_token, None);
            self.conditions
                .lock()
                .unwrap()
                .push((id.into(), version, reason.into(), status));
            Ok(true)
        })
    }
}

pub(in crate::antigravity) fn credential(
    version: u64,
    project: Option<&str>,
    token: &str,
) -> ResolvedCredential {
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
            models: services.clone(),
            payer: services.clone(),
            catalog: services,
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

/// The agent asks again after a refusal and would never end its turn.
#[tokio::test]
async fn a_run_whose_login_is_gone_ends_at_once() {
    use CredentialErrorClass::{AuthRequired, CredentialAbsent, Transport};
    // Before the first read of the request, or between that and the read for sending.
    for read in [0, 1] {
        for (class, ends) in [
            (CredentialAbsent, Some("account_selection_refused")),
            (AuthRequired, Some("auth_required")),
            (Transport, None),
        ] {
            let results = (0..read).map(|_| credential(11, Some("project"), "fixture-token"));
            let resolver = Arc::new(FakeResolver {
                results: Mutex::new(results.collect()),
                refuses: Some(class),
                ..FakeResolver::default()
            });
            let fixture = fixture(resolver.clone(), vec![]).await;
            let (status, _) = fixture.generate(planner()).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            let ended = fixture.terminal.borrow().clone();
            let code = ended.as_ref().map(|error| error.provider_code.as_str());
            assert_eq!(code, ends, "{class:?} after {read}");
            assert!(fixture.upstream.seen.lock().unwrap().is_empty());
            // What the agent sends next gets the same answer without another look.
            let reads = resolver.reads.lock().unwrap().len();
            fixture.generate(planner()).await;
            let asked_again = resolver.reads.lock().unwrap().len() > reads;
            assert_eq!(asked_again, ends.is_none(), "{class:?} after {read}");
        }
    }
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

fn report_receipt() -> Receipt {
    Receipt {
        account: Account {
            account_id: "selected-account".into(),
            credential_id: "antigravity:google:fixture".into(),
            paid_credits: false,
        },
        project: "fixture-project".into(),
        record_version: 37,
    }
}

#[tokio::test]
async fn vault_reports_401_and_ignores_other_auth_failures() {
    let resolver = FakeResolver::new([]);
    let vault = ModuleVault::new(resolver.clone());
    let receipt = report_receipt();
    for status in [403, 429, 500, 503] {
        vault
            .report(&receipt, VaultReport::AuthFailure { status })
            .await;
    }
    assert!(resolver.reports.lock().unwrap().is_empty());
    vault
        .report(&receipt, VaultReport::AuthFailure { status: 401 })
        .await;
    assert_eq!(
        *resolver.reports.lock().unwrap(),
        [("antigravity:google:fixture".into(), 37, 401)]
    );
    assert!(resolver.conditions.lock().unwrap().is_empty());
}

#[tokio::test]
async fn vault_reports_all_provider_conditions_for_the_receipt() {
    let resolver = FakeResolver::new([]);
    let vault = ModuleVault::new(resolver.clone());
    let receipt = report_receipt();
    let reasons = [
        "provider_suspended",
        "provider_verification_required",
        "provider_ineligible",
    ];
    for reason in reasons {
        vault
            .report(
                &receipt,
                VaultReport::Condition {
                    reason,
                    status: 403,
                },
            )
            .await;
    }
    assert_eq!(
        *resolver.conditions.lock().unwrap(),
        reasons.map(|reason| ("antigravity:google:fixture".into(), 37, reason.into(), 403))
    );
    assert!(resolver.reports.lock().unwrap().is_empty());
}
