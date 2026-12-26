use super::super::{
    server::Shared,
    stand_in::{StandIn, NOTICES},
    vault::{Failure, Service, Stream, Vault},
};
use super::*;
use std::sync::Arc;

const CLAUDE: &[Plugin] = &[Plugin::Anthropic];

/// A vault that takes `0` to answer.
struct Slow(Duration, Arc<StandIn>);

#[async_trait::async_trait]
impl Vault for Slow {
    async fn call(&self, service: Service, body: Vec<u8>) -> Result<Vec<u8>, Failure> {
        let answer = self.1.call(service, body).await;
        tokio::time::sleep(self.0).await;
        answer
    }
    async fn subscribe(&self, service: Service, body: Vec<u8>) -> Result<Box<dyn Stream>, Failure> {
        self.1.subscribe(service, body).await
    }
}

fn relay(answers_in: Duration) -> (Arc<StandIn>, Arc<Shared>, HostedRelay) {
    let vault = StandIn::new();
    let shared = Shared::new(Arc::new(Slow(answers_in, vault.clone())));
    let relay = HostedRelay::over(&shared);
    (vault, shared, relay)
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
    let (vault, _shared, relay) = relay(Duration::from_millis(10));
    let no_claude = || relay.lacks_login(CLAUDE, "anthropic");
    assert!(!no_claude().await);
    vault.list_only(&["chatgpt:openai"]);
    a_minute().await;
    assert!(no_claude().await);
    assert!(!relay.lacks_login(&[Plugin::OpenAi], "openai").await);

    // One that was added a second ago counts at once.
    vault.list_only(&["oauth:anthropic"]);
    a_moment().await;
    assert!(!no_claude().await);

    // Each key signs in to its own providers, and only an active login signs in at all.
    let keys = &[Plugin::Claustrum];
    vault.list_only(&["apikey:deepseek", "apikey:google"]);
    a_moment().await;
    assert!(!relay.lacks_login(keys, "deepseek").await);
    assert!(!relay.lacks_login(keys, "google-platform").await);
    assert!(relay.lacks_login(keys, "openrouter").await);
    let listed = vault.listing.lock().unwrap().clone();
    for (state, lacks) in [
        (r#""state":"retired""#, true),
        (r#""state":"locked""#, true),
        (r#""later":true"#, false),
    ] {
        *vault.listing.lock().unwrap() = listed.replace(r#""state":"active""#, state);
        a_minute().await;
        assert_eq!(relay.lacks_login(keys, "deepseek").await, lacks, "{state}");
    }
    assert!(!relay.lacks_login(&[], "deepseek").await);
}

#[tokio::test(start_paused = true)]
async fn a_vault_that_does_not_answer_misses_no_login() {
    let (vault, shared, relay) = relay(Duration::from_millis(10));
    let no_claude =
        |relay: HostedRelay| async move { relay.lacks_login(CLAUDE, "anthropic").await };
    for refusal in [
        r#"{"result":{"error":{"class":"transient","code":"locked"}}}"#,
        "not a listing",
    ] {
        *vault.listing.lock().unwrap() = refusal.into();
        a_moment().await;
        assert!(!no_claude(relay.clone()).await, "{refusal}");
    }
    vault.list_only(&[]);
    a_moment().await;
    assert!(no_claude(relay.clone()).await);
    #[cfg(unix)]
    {
        vault.set_unreachable(true);
        a_moment().await;
        assert!(!no_claude(relay.clone()).await);
    }
    drop(shared);
    assert!(!no_claude(relay).await, "the relay closed");

    let slow = Shared::new(Arc::new(Slow(LOOK_TIME * 2, vault)));
    let asked = tokio::time::Instant::now();
    assert!(!no_claude(HostedRelay::over(&slow)).await);
    let waited = asked.elapsed();
    assert!(waited < LOOK_TIME + Duration::from_millis(10), "{waited:?}");
}

/// A notice of the vault that its logins changed overtakes the kept listing.
#[tokio::test(start_paused = true)]
async fn a_login_that_the_vault_just_took_away_is_missing_before_the_minute_is_over() {
    let (vault, shared, relay) = relay(Duration::from_millis(10));
    let mut watch = shared.watch_logins();
    assert!(!relay.lacks_login(CLAUDE, "anthropic").await);
    while vault.opened.lock().unwrap().is_empty() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    vault.list_only(&[]);
    assert!(!relay.lacks_login(CLAUDE, "anthropic").await);
    vault.notify(Service::Claustrum, NOTICES[0]);
    assert!(matches!(watch.events.recv().await, Some(Event::Notice(_))));
    a_moment().await;
    assert!(relay.lacks_login(CLAUDE, "anthropic").await);
}

#[tokio::test(start_paused = true)]
async fn a_busy_chat_asks_the_vault_once_a_minute_and_messages_at_once_share_the_answer() {
    let (vault, _shared, relay) = relay(Duration::from_millis(10));
    for _ in 0..60 {
        assert!(!relay.lacks_login(CLAUDE, "anthropic").await);
        tokio::time::advance(Duration::from_secs(5)).await;
    }
    assert_eq!(vault.listings(), 5, "in five minutes");

    vault.list_only(&[]);
    a_minute().await;
    let ask = || relay.lacks_login(CLAUDE, "anthropic");
    assert_eq!(tokio::join!(ask(), ask()), (true, true));
    assert_eq!(vault.listings(), 6);
}
