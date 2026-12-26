use super::*;
use cortexkit_claustrum_client::{
    CredentialResolverError, CredentialResolverFuture, ResolvedCredential,
};
use std::sync::atomic::{AtomicUsize, Ordering};

/// A vault that lists what a test puts there. It answers after `answers_in`, and not with a
/// listing while `refuses` is set.
#[derive(Default)]
pub(crate) struct StandIn {
    pub(crate) listing: Mutex<ScopedCredentialListing>,
    pub(crate) refuses: Mutex<bool>,
    answers_in: Mutex<Duration>,
    asked: AtomicUsize,
}

impl StandIn {
    pub(crate) fn list(&self, rows: &[&ListedCredential]) {
        self.listing.lock().unwrap().credentials = rows.iter().map(|row| (*row).clone()).collect();
    }
}

impl CredentialResolver for StandIn {
    fn resolve<'a>(
        &'a self,
        _handle: &'a str,
        _min_ttl_ms: Option<u64>,
        _force_refresh: bool,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        panic!("only the listing is read")
    }

    fn get_scoped<'a>(
        &'a self,
        _id: &'a str,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        panic!("only the listing is read")
    }

    fn list_scoped(
        &self,
    ) -> CredentialResolverFuture<'_, Result<ScopedCredentialListing, CredentialResolverError>>
    {
        Box::pin(async {
            self.asked.fetch_add(1, Ordering::SeqCst);
            let listing = self.listing.lock().unwrap().clone();
            let answers_in = *self.answers_in.lock().unwrap();
            tokio::time::sleep(answers_in).await;
            if *self.refuses.lock().unwrap() {
                return Err(CredentialResolverError::transport("no vault"));
            }
            Ok(listing)
        })
    }

    fn report_auth_failure<'a>(
        &'a self,
        _id: &'a str,
        _record_version: u64,
        _status: u16,
    ) -> CredentialResolverFuture<'a, Result<bool, CredentialResolverError>> {
        panic!("only the listing is read")
    }
}

/// An active Claude subscription.
pub(crate) fn subscription() -> ListedCredential {
    ListedCredential {
        id: "oauth:anthropic".into(),
        account_id: Some("example-account".into()),
        categories: vec!["anthropic-native".into()],
        credential_type: "oauth".into(),
        auth_method: Some("oauth".into()),
        refresh_adapter: Some("anthropic".into()),
        state: "active".into(),
        operations: vec!["read".into()],
        ..ListedCredential::default()
    }
}

fn rig() -> (Arc<StandIn>, ListedLogins) {
    let vault = Arc::new(StandIn::default());
    let logins = ListedLogins::new(vault.clone());
    (vault, logins)
}

impl ListedLogins {
    async fn lack(&self) -> bool {
        self.check(|_| true).await.problem().is_some()
    }
}

#[test]
fn only_a_single_ended_sign_in_with_a_short_email_gets_a_label() {
    let email = "account@example.invalid";
    let subscription = (Some("oauth"), Some(email));
    let key = (Some("apikey"), Some("key@example.invalid"));
    let long = "é".repeat(121);
    for (rows, label) in [
        (vec![subscription, key], Some(email)),
        (vec![subscription, (Some("chatgpt"), None)], None),
        (vec![(Some("antigravity"), Some(long.as_str()))], None),
        (vec![(Some("oauth"), Some(""))], None),
    ] {
        assert_eq!(
            ended_sign_in(rows.into_iter()),
            ModelUnavailable::SignInEnded {
                on: label.map(str::to_owned)
            }
        );
    }
    assert_eq!(
        ended_sign_in([key].into_iter()),
        ModelUnavailable::NotSignedIn
    );
}

/// The clock of these tests stands still, and an answer counts for every question that was asked
/// up to its own instant.
async fn a_moment() {
    tokio::time::advance(Duration::from_millis(1)).await;
}

async fn a_minute() {
    tokio::time::advance(Duration::from_secs(61)).await;
}

#[tokio::test(start_paused = true)]
async fn a_login_is_missing_only_when_the_vault_just_said_so() {
    let (vault, logins) = rig();
    let login = subscription();
    vault.list(&[&login]);
    assert!(!logins.lack().await);
    vault.list(&[]);
    a_minute().await;
    assert!(logins.lack().await);
    // One that was added a second ago counts at once.
    vault.list(&[&login]);
    a_moment().await;
    assert!(!logins.lack().await);

    vault.list(&[]);
    a_minute().await;
    *vault.refuses.lock().unwrap() = true;
    assert!(!logins.lack().await, "the vault is away");
    *vault.refuses.lock().unwrap() = false;
    let unread = vec!["a login of another form".to_owned()];
    vault.listing.lock().unwrap().undecodable_credentials = unread;
    a_moment().await;
    assert!(!logins.lack().await, "it may be the one");
    *vault.listing.lock().unwrap() = Default::default();
    *vault.answers_in.lock().unwrap() = Duration::from_secs(60);
    a_moment().await;
    let asked = Instant::now();
    assert!(!logins.lack().await, "the vault hangs");
    let waited = asked.elapsed();
    assert!(waited < Duration::from_millis(2_010), "{waited:?}");
}

#[tokio::test(start_paused = true)]
async fn a_busy_chat_asks_the_vault_once_a_minute_and_messages_at_once_share_the_answer() {
    let (vault, logins) = rig();
    vault.list(&[&subscription()]);
    for _ in 0..60 {
        assert!(!logins.lack().await);
        tokio::time::advance(Duration::from_secs(5)).await;
    }
    let asked = || vault.asked.load(Ordering::SeqCst);
    assert_eq!(asked(), 5, "in five minutes");

    vault.list(&[]);
    *vault.answers_in.lock().unwrap() = Duration::from_millis(10);
    a_minute().await;
    let answers = tokio::join!(logins.lack(), logins.lack());
    assert_eq!(answers, (true, true));
    assert_eq!(asked(), 6);
}
