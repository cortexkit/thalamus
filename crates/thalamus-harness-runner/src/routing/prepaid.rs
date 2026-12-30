//! Evidence that one refused main request was neither served nor charged.

use super::{admissions, continuation::ExhaustedAccount, request_reports, Admitted, Relay};
use cortexkit_role_routing::account_continue::BILLING_EXHAUSTED;
use cortexkit_role_routing::capabilities::{
    ACCOUNT_CONTINUE, ACCOUNT_CONTINUE_BILLING, OBSERVE_CREDENTIAL_REFUSED,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub(super) fn supported(names: &std::collections::BTreeSet<String>) -> bool {
    [
        ACCOUNT_CONTINUE,
        ACCOUNT_CONTINUE_BILLING,
        OBSERVE_CREDENTIAL_REFUSED,
    ]
    .iter()
    .all(|name| names.contains(*name))
}

pub(super) fn ended() -> super::Selection {
    super::Selection::of(super::Admission::Unavailable(BILLING_EXHAUSTED))
}

pub(crate) fn empty_balance() -> cortexkit_role_llm_runner::run::RunError {
    cortexkit_role_llm_runner::run::RunError::new(
        "permanent",
        "This API key cannot pay for this request.",
        BILLING_EXHAUSTED,
    )
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub(super) struct Stop {
    pub exhausted: ExhaustedAccount,
    pub after: String,
    pub attempt_id: String,
    pub selection_id: String,
    pub started_at_ms: u64,
}

impl Stop {
    fn from_proof(
        previous: &Admitted,
        after: &str,
        next: &str,
        proof: &Value,
        now: u64,
    ) -> Option<Self> {
        let started_at_ms = request_reports::report_time(&proof["started_at_ms"], now)?;
        let observed = request_reports::report_time(&proof["observed_at_ms"], now)?;
        // The sign-in plugin checked the provider's response. A generic payment error,
        // an exhausted subscription or a request too expensive for the balance is not proof.
        if previous.side
            || previous.account.method.as_deref() != Some("apikey")
            || previous.decision_id.as_deref().is_none_or(str::is_empty)
            || previous.provider != "deepseek"
            || proof["status"] != 402
            || proof["provider_code"] != BILLING_EXHAUSTED
            || proof["before_output"] != true
            || proof["uncharged"] != true
            || proof["limit_window"] != BILLING_EXHAUSTED
            || proof["account"] != previous.account.account_id
            || proof["credential_id"] != previous.account.credential_id
            || proof["admission_id"] != previous.id
            || observed < started_at_ms
            || after == next
            || after.is_empty()
            || next.is_empty()
        {
            return None;
        }
        Some(Self {
            exhausted: ExhaustedAccount::new(
                &previous.account.credential_id,
                &previous.account.account_id,
                BILLING_EXHAUSTED,
                observed,
            ),
            after: after.into(),
            attempt_id: request_reports::request_id(&proof["attempt_id"])?.into(),
            selection_id: selection_id(&previous.id, after, next),
            started_at_ms,
        })
    }
}

// Repeating a lost question must not reserve another key. Only an explicit recheck
// after a timed hold, or a new refused attempt, has a different request pair.
fn selection_id(admission: &str, after: &str, next: &str) -> String {
    let bytes = json!([admission, after, next]).to_string();
    let digest = cortexkit_role_llm_runner::content_digest::sha256_hex(bytes.as_bytes());
    format!("empty-{}", &digest[..32])
}

impl Relay {
    pub(super) fn resume_empty_key(
        &self,
        session: &str,
        run: &str,
        generation: &str,
    ) -> Option<Stop> {
        let admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
        let record = admissions.get(&(session.into(), run.into()))?;
        let mut stop = record.prepaid.clone()?;
        if !generation.is_empty() {
            stop.selection_id = selection_id(&stop.selection_id, "hold", generation);
        }
        Some(stop)
    }

    pub(crate) fn offers_billing(&self, session: &str, id: &str, ask: &str) -> bool {
        let reports = self
            .request_reports
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let Some(q) = reports.question(session, id) else {
            return false;
        };
        let a = &q.admission;
        if a.side
            || a.provider != "deepseek"
            || a.id != ask
            || a.account.method.as_deref() != Some("apikey")
            || a.decision_id.as_deref().is_none_or(str::is_empty)
        {
            return false;
        }
        let module = a.module.clone();
        drop(reports);
        self.provider
            .capabilities(&module)
            .is_some_and(|names| supported(&names))
    }

    pub(crate) fn stopped_on_empty_key(&self, session: &str, run: &str) -> bool {
        self.admissions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&(session.into(), run.into()))
            .is_some_and(|r| r.prepaid.is_some())
    }

    pub(super) fn record_empty_key(
        &self,
        session: &str,
        run: &str,
        after: &str,
        next: &str,
        proof: &Value,
        now: u64,
    ) -> Option<Stop> {
        let _order = self.order();
        let previous = {
            let reports = self
                .request_reports
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            reports.question(session, after)?.admission.clone()
        };
        let stop = Stop::from_proof(&previous, after, next, proof, now)?;
        let key = (session.to_owned(), run.to_owned());
        if previous.run != run
            || previous.model != proof["model"]
            || previous.provider != proof["provider"]
            || !self
                .latest
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .get(session)
                .is_some_and(|latest| {
                    latest.run == run
                        && latest.id == previous.id
                        && latest.decision_id == previous.decision_id
                        && latest.account == previous.account
                })
        {
            return None;
        }
        {
            let admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
            let record = admissions.get(&key)?;
            if let Some(old) = &record.prepaid {
                return (old == &stop).then_some(stop);
            }
            if !record.held.iter().any(|a| {
                a.id == previous.id
                    && a.decision_id == previous.decision_id
                    && a.account == previous.account
            }) {
                return None;
            }
        }
        self.store_starts();
        let fields = json!({"provider_code":proof["provider_code"],"credential_id":previous.account.credential_id});
        if !self.persist_observation(
            &previous,
            &stop.selection_id,
            "credential_refused",
            fields,
            false,
            admissions::Change::Empty(&previous, &stop),
        ) {
            return None;
        }
        let mut admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
        let record = admissions.get_mut(&key)?;
        record.forget_credential(&previous.account.credential_id);
        record.prepaid = Some(stop.clone());
        record.exhausted = Some((previous.id.clone(), stop.exhausted.clone()));
        self.request_reports
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .note_evidence(session, after, stop.exhausted.clone());
        self.limited
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(previous.id);
        Some(stop)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routing::{
        tests::{scratch_store, Fake},
        Admission, Continuation, TIMEOUT,
    };

    fn router() -> std::sync::Arc<Fake> {
        let fake = Fake::new();
        *fake.capabilities.lock().unwrap() = Some(
            [
                ACCOUNT_CONTINUE.into(),
                ACCOUNT_CONTINUE_BILLING.into(),
                OBSERVE_CREDENTIAL_REFUSED.into(),
            ]
            .into(),
        );
        *fake.answer.lock().unwrap() = Ok(
            json!({"account":{"account_id":"a","credential_id":"a-key","method":"apikey"}, "reason":{"decision_id":"decision-a"}}),
        );
        fake
    }

    async fn attempt(relay: &std::sync::Arc<Relay>) -> Value {
        let first = relay
            .select("chat", "run", "deepseek", "m", None, None, None, || 100)
            .await;
        assert!(matches!(first.admission, Admission::Chosen(_)));
        relay.record_question("chat", "run", Some("first"), &first);
        relay.remember_selection("chat", "run", "deepseek", "m", &first);
        let ask = first.admission_id.unwrap();
        assert!(relay.offers_billing("chat", "first", &ask));
        json!({"limit_window":"billing_exhausted","status":402,"account":"a","credential_id":"a-key","admission_id":ask,"attempt_id":"attempt-a","provider_code":"billing_exhausted","uncharged":true,"before_output":true,"started_at_ms":110,"observed_at_ms":115})
    }

    #[tokio::test]
    async fn prepaid_credit_errors_that_can_mean_one_request_is_too_expensive_are_not_proof() {
        let fake = router();
        let relay = Relay::open(fake.clone(), scratch_store("ambiguous-credits"), None).unwrap();
        let first = relay
            .select("chat", "run", "openrouter", "m", None, None, None, || 100)
            .await;
        relay.record_question("chat", "run", Some("first"), &first);
        relay.remember_selection("chat", "run", "openrouter", "m", &first);
        let ask = first.admission_id.unwrap();
        assert!(!relay.offers_billing("chat", "first", &ask));
        for code in ["openrouter_credits", "http_402", BILLING_EXHAUSTED] {
            let proof = json!({"provider":"openrouter", "model":"m", "limit_window":"billing_exhausted",
                "status":402, "account":"a", "credential_id":"a-key", "admission_id":ask,
                "attempt_id":"attempt-a", "provider_code":code, "uncharged":true,
                "before_output":true, "started_at_ms":110, "observed_at_ms":115});
            assert!(relay
                .record_empty_key("chat", "run", "first", "second", &proof, 120)
                .is_none());
        }
        assert!(!relay.stopped_on_empty_key("chat", "run"));
        assert_eq!(fake.account_requests().len(), 1);
    }

    #[tokio::test]
    async fn prepaid_stop_survives_reopen_and_never_uses_an_ambiguous_refusal() {
        let store = scratch_store("prepaid-stop");
        let fake = router();
        let relay = Relay::open(fake.clone(), store.clone(), None).unwrap();
        let mut proof = attempt(&relay).await;
        proof["model"] = json!("m");
        proof["provider"] = json!("deepseek");
        for code in ["openrouter_credits", "http_402", "invalid_request_error"] {
            let mut bad = proof.clone();
            bad["provider_code"] = json!(code);
            assert!(relay
                .record_empty_key("chat", "run", "first", "second", &bad, 120)
                .is_none());
        }
        for field in [
            "provider",
            "model",
            "uncharged",
            "before_output",
            "admission_id",
            "attempt_id",
            "status",
            "provider_code",
            "credential_id",
            "account",
            "started_at_ms",
            "observed_at_ms",
        ] {
            let mut bad = proof.clone();
            bad.as_object_mut().unwrap().remove(field);
            assert!(
                relay
                    .record_empty_key("chat", "run", "first", "second", &bad, 120)
                    .is_none(),
                "{field}"
            );
        }
        assert!(!relay.stopped_on_empty_key("chat", "run"));
        let stop = relay
            .record_empty_key("chat", "run", "first", "second", &proof, 120)
            .unwrap();
        assert_eq!(
            relay.record_empty_key("chat", "run", "first", "second", &proof, 130),
            Some(stop)
        );
        assert!(relay
            .reuse_choice("chat", "run", "deepseek", "m", None)
            .is_none());
        let records = fake.observations(2).await;
        assert_eq!(records[1]["kind"], "credential_refused");
        assert_eq!(records[1]["provider_code"], BILLING_EXHAUSTED);
        assert_eq!(records[1]["credential_id"], "a-key");
        drop(relay);
        let reopened = Relay::open(router(), store, None).unwrap();
        assert!(reopened.stopped_on_empty_key("chat", "run"));
    }

    #[tokio::test]
    async fn prepaid_timed_hold_rechecks_under_its_original_admission_after_restart() {
        let fake = router();
        let store = scratch_store("prepaid-wait");
        let relay = Relay::open(fake.clone(), store.clone(), None).unwrap();
        let proof = attempt(&relay).await;
        let candidates = json!({"accounts":[{"account_id":"b","credential_id":"b-key"}]});
        *fake.answer.lock().unwrap() =
            Ok(json!({"kind":"hold","routing_code":"account_hold","detail":{},"until_ms":9000}));
        let held = relay
            .continue_account(
                "chat",
                "run",
                "deepseek",
                "m",
                Some(&candidates),
                false,
                None,
                None,
                Continuation {
                    after: Some("first"),
                    exhausted: Some(&proof),
                    billing_request: Some("second"),
                },
                false,
                tokio::time::Instant::now() + TIMEOUT,
                || 120,
            )
            .await
            .unwrap();
        assert_eq!(held.billing_hold_until, Some(9000));
        assert_eq!(
            held.refusal(true).unwrap()["code"],
            "account_limit_exhausted"
        );
        let original = fake.account_requests().last().unwrap().clone();
        drop(relay);
        let next = router();
        let reopened = Relay::open(next.clone(), store, None).unwrap();
        *next.answer.lock().unwrap() = Ok(
            json!({"kind":"offer","account":"b","credential_id":"b-key","decision_id":"decision-b","valid_until_ms":90000}),
        );
        let result = reopened
            .continue_account(
                "chat",
                "run",
                "deepseek",
                "m",
                Some(&candidates),
                false,
                None,
                None,
                Continuation {
                    billing_request: Some("1"),
                    ..Default::default()
                },
                false,
                tokio::time::Instant::now() + TIMEOUT,
                || 9001,
            )
            .await
            .unwrap();
        assert_eq!(
            result.admission.plugin_choice(false)["credential_id"],
            "b-key"
        );
        let calls = next.account_requests();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["admission_id"], original["admission_id"]);
        assert_ne!(calls[0]["selection_id"], original["selection_id"]);
        assert_eq!(calls[0]["exhausted"], original["exhausted"]);
    }

    /// Routing refuses to go on for other names than those of the admission. The run ends with
    /// the reason it had, also after Routing had offered another key.
    #[tokio::test]
    async fn prepaid_refusal_for_another_payer_ends_with_the_billing_reason() {
        let fake = router();
        let relay = Relay::open(fake.clone(), scratch_store("prepaid-payer"), None).unwrap();
        let proof = attempt(&relay).await;
        let candidates = json!({"accounts":[{"account_id":"b","credential_id":"b-key"}]});
        *fake.answer.lock().unwrap() =
            Ok(json!({"kind":"refuse","routing_code":"unknown_decision",
            "detail":"the refused credential is not a known pay-per-use key"}));
        let ended = relay
            .continue_account(
                "chat",
                "run",
                "deepseek",
                "m",
                Some(&candidates),
                false,
                None,
                None,
                Continuation {
                    after: Some("first"),
                    exhausted: Some(&proof),
                    billing_request: Some("second"),
                },
                false,
                tokio::time::Instant::now() + TIMEOUT,
                || 120,
            )
            .await
            .unwrap();
        assert_eq!(ended.admission, Admission::Unavailable(BILLING_EXHAUSTED));
        assert_eq!(ended.billing_hold_until, None);
        assert_eq!(fake.account_requests().len(), 2);
    }

    #[tokio::test]
    async fn prepaid_offer_uses_the_same_admission_and_a_distinct_key() {
        let fake = router();
        let relay = Relay::open(fake.clone(), scratch_store("prepaid-offer"), None).unwrap();
        let proof = attempt(&relay).await;
        *fake.answer.lock().unwrap() = Ok(
            json!({"kind":"offer","account":"b","credential_id":"b-key","decision_id":"decision-b","valid_until_ms":90000}),
        );
        let candidates = json!({"accounts":[{"account_id":"b","credential_id":"b-key"}]});
        let offered = relay
            .continue_account(
                "chat",
                "run",
                "deepseek",
                "m",
                Some(&candidates),
                false,
                None,
                None,
                Continuation {
                    after: Some("first"),
                    exhausted: Some(&proof),
                    billing_request: Some("second"),
                },
                false,
                tokio::time::Instant::now() + TIMEOUT,
                || 120,
            )
            .await
            .unwrap();
        let questions = fake.account_requests();
        assert_eq!(questions.len(), 2);
        assert_eq!(questions[1]["mode"], "continue");
        assert_eq!(questions[1]["previous_decision_id"], "decision-a");
        assert_eq!(questions[1]["admission_id"], proof["admission_id"]);
        assert_eq!(
            questions[1]["exhausted"],
            json!({"limit_window":"billing_exhausted","account":"a","credential_id":"a-key","observed_at_ms":115})
        );
        assert_eq!(
            offered.admission_id.as_deref(),
            proof["admission_id"].as_str()
        );
        assert_eq!(
            offered.admission.plugin_choice(false)["credential_id"],
            "b-key"
        );
        assert!(!relay.stopped_on_empty_key("chat", "run"));
    }
}
