//! Durable bus wakes for provider feeds. Result bodies still come from the feed and
//! enter the same ledger transaction as a backstop read, never from the event body.
use super::{late_bus_status, read_late_event, SharedLedger};
use async_trait::async_trait;
use std::{sync::Arc, time::Duration};

pub(crate) const DURABLE: &str = "m_thalamus-harness_late_results";
const RETRY: Duration = Duration::from_secs(5);
const RETRY_MAX: Duration = Duration::from_secs(60);
pub(crate) mod sdk;

pub(crate) struct Delivery {
    pub subject: String,
    pub body: Vec<u8>,
    pub receipt: Box<dyn Receipt>,
}

#[async_trait]
pub(crate) trait Receipt: Send + Sync {
    async fn ack(&self) -> Result<(), &'static str>;
    async fn retry(&self) -> Result<(), &'static str>;
    async fn term(&self) -> Result<(), &'static str>;
}

#[async_trait]
pub(crate) trait Bus: Send + Sync {
    async fn next_late_result(&self) -> Result<Option<Delivery>, &'static str>;
}

#[derive(Debug, PartialEq)]
struct Ready {
    provider: String,
}

/// Keep account admission at the transport boundary; the event contract names subjects
/// relative to the account, and a foreign account must never select a provider here.
pub(crate) fn relative_subject<'a>(
    account: &str,
    subject: &'a str,
) -> Result<&'a str, &'static str> {
    let prefix = format!("ck.{account}.");
    subject.strip_prefix(&prefix).ok_or("late_result_account")
}

fn decode(subject: &str, body: &[u8]) -> Result<Ready, &'static str> {
    let parts: Vec<_> = subject.split('.').collect();
    let ["event", provider, "late_result_ready", "v1", "thalamus-harness"] = parts.as_slice()
    else {
        return Err("late_result_subject");
    };
    if provider.is_empty()
        || !provider
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
    {
        return Err("late_result_provider");
    }
    // Neither field is a result, and outcomes are an open vocabulary. Validate the
    // hint's shape without letting it settle a call or replace the feed's cursor.
    let hint: cortexkit_role_tool_provider::late_result_ready::LateResultReady =
        serde_json::from_slice(body).map_err(|_| "late_result_payload")?;
    hint.validate().map_err(|_| "late_result_payload")?;
    Ok(Ready {
        provider: (*provider).to_owned(),
    })
}

pub(super) async fn receive(ledger: &SharedLedger, delivery: Delivery) -> Result<(), &'static str> {
    let ready = match decode(&delivery.subject, &delivery.body) {
        Ok(ready) => ready,
        Err(reason) => {
            // Retrying an invalid late-results record can block every later
            // delivery on the module's late-results durable indefinitely.
            tracing::warn!(target: "native_tools", reason, subject = %delivery.subject,
                body_len = delivery.body.len(), "undecodable late-results bus record terminated");
            return delivery.receipt.term().await;
        }
    };
    apply(ledger, &ready, delivery.receipt.as_ref()).await
}

async fn apply(
    ledger: &SharedLedger,
    ready: &Ready,
    receipt: &dyn Receipt,
) -> Result<(), &'static str> {
    if read_late_event(ledger, &ready.provider).await {
        // The feed entries and cursor are committed together before this ack. If the
        // process dies here, replay reads the same cursor; call-keyed notice delivery
        // and the ledger's entry dedupe still admit each result only once.
        receipt.ack().await
    } else {
        receipt.retry().await
    }
}

pub(crate) fn start(ledger: SharedLedger, bus: Arc<dyn Bus>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut failed = false;
        let mut retry = RETRY;
        loop {
            let result = match bus.next_late_result().await {
                Ok(Some(delivery)) => receive(&ledger, delivery).await,
                Ok(None) => Ok(()),
                Err(reason) => Err(reason),
            };
            match result {
                Ok(()) => {
                    late_bus_status(&ledger, None);
                    retry = RETRY;
                    if failed {
                        tracing::info!(target: "native_tools", "late-results bus reader recovered");
                        failed = false;
                    }
                }
                Err(reason) => {
                    late_bus_status(&ledger, Some(reason));
                    if !failed {
                        tracing::warn!(target: "native_tools", reason, "late-results bus reader unavailable");
                        failed = true;
                    }
                    tokio::time::sleep(retry).await;
                    retry = (retry * 2).min(RETRY_MAX);
                }
            }
        }
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    const SUBJECT: &str = "event.aft.late_result_ready.v1.thalamus-harness";

    pub(crate) const AFT_BODY: &[u8] = br#"{"call_key":"msg_1eb08a65f001XpUjFVsPmFimXQ/toolu_01DWpfJh551v257o9U6Pg1Dt","outcome":"ok"}"#;

    pub(crate) fn assert_aft_hint(subject: &str, body: &[u8]) {
        assert_eq!(
            decode(subject, body),
            Ok(Ready {
                provider: "aft".into()
            })
        );
    }

    #[test]
    fn late_bus_decode_accepts_the_live_aft_inline_body() {
        assert_aft_hint(SUBJECT, AFT_BODY);
    }

    #[test]
    fn late_bus_decode_validates_the_hint_shape() {
        assert_eq!(
            decode(SUBJECT, br#"{"call_key":"call-1","outcome":"ok"}"#),
            Ok(Ready {
                provider: "aft".into()
            })
        );
        for body in [
            br#"{"outcome":"ok"}"#.as_slice(),
            br#"{"call_key":"c"}"#,
            br#"{"call_key":42,"outcome":"ok"}"#,
            br#"{"call_key":"c","outcome":null}"#,
        ] {
            assert_eq!(decode(SUBJECT, body), Err("late_result_payload"));
        }
        assert_eq!(
            decode("event.aft.late_result_ready.v1.some-other-reader", b"{}"),
            Err("late_result_subject")
        );
    }

    #[test]
    fn late_bus_decode_ignores_unknown_members_and_accepts_unknown_outcomes() {
        for body in [
            br#"{"call_key":"c","outcome":"ok","future":{"value":1}}"#.as_slice(),
            br#"{"call_key":"c","outcome":"future_error_code"}"#,
        ] {
            assert_eq!(
                decode(SUBJECT, body),
                Ok(Ready {
                    provider: "aft".into()
                })
            );
        }
    }

    #[test]
    fn late_bus_transport_normalizes_only_its_own_account() {
        let full = format!("ck.our_account.{SUBJECT}");
        let subject = relative_subject("our_account", &full).unwrap();
        assert!(decode(subject, br#"{"call_key":"c","outcome":"unknown"}"#).is_ok());
        assert_eq!(
            relative_subject("our_account", &format!("ck.foreign.{SUBJECT}")),
            Err("late_result_account")
        );
        assert_eq!(
            relative_subject("our_account", SUBJECT),
            Err("late_result_account")
        );
    }
}
