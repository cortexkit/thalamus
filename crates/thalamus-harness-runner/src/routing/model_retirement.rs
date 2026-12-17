use super::{admissions, Admitted, Choice, Relay};
use cortexkit_role_routing::capabilities::{OBSERVE_BACKOFF, OBSERVE_MODEL_RETIRED};
use serde_json::{json, Value};

pub(crate) const OPENCODE_GO: &str = "opencode-go";
const STATUS: u64 = 410;
const PROVIDER_CODE: &str = "ModelDeprecated";

/// A report is bound only once an account was offered to the auth plugin. The offer
/// isn't stored: a restored admission has to be handed to the plugin again.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum Offer {
    #[default]
    None,
    Offered,
    Reported,
}

fn usable_id(id: &str) -> bool {
    !id.is_empty() && id.chars().take(129).count() <= 128
}

fn held<'a>(
    admissions: &'a mut admissions::ByRun,
    session: &str,
    id: &str,
) -> Option<&'a mut Admitted> {
    admissions.iter_mut().find_map(|((owner, _), record)| {
        if owner != session {
            return None;
        }
        record
            .held
            .iter_mut()
            .find(|a| a.id == id && a.session.as_deref() == Some(session))
    })
}

impl Relay {
    fn supports_model_retirement(&self, module: &str) -> bool {
        self.provider
            .cached_capabilities(module)
            .is_some_and(|caps| {
                caps.contains(OBSERVE_MODEL_RETIRED) && caps.contains(OBSERVE_BACKOFF)
            })
    }

    pub(crate) fn offer_model_retirement(
        &self,
        session: &str,
        id: &str,
        model: &str,
        account: &Choice,
    ) -> bool {
        if !usable_id(id) || account.account_id.is_empty() || account.credential_id.is_empty() {
            return false;
        }
        let mut admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
        let Some(admission) = held(&mut admissions, session, id) else {
            return false;
        };
        if admission.provider != OPENCODE_GO
            || admission.model != model
            || admission.account != *account
            || !self.supports_model_retirement(&admission.module)
        {
            return false;
        }
        if admission.model_retirement == Offer::None {
            admission.model_retirement = Offer::Offered;
        }
        true
    }

    pub(super) fn report_model_retirement(&self, session: &str, report: &Value) {
        if report["provider"] != OPENCODE_GO
            || report["status"].as_u64() != Some(STATUS)
            || report["provider_code"] != PROVIDER_CODE
        {
            return;
        }
        let (Some(id), Some(model), Some(account), Some(credential)) = (
            report["admission_id"].as_str().filter(|id| usable_id(id)),
            report["model"].as_str(),
            report["account_id"].as_str(),
            report["credential_id"].as_str(),
        ) else {
            return;
        };

        let _order = self.order();
        let admission = {
            let mut admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
            held(&mut admissions, session, id)
                .filter(|a| {
                    a.model_retirement == Offer::Offered
                        && a.provider == OPENCODE_GO
                        && a.model == model
                        && a.account.account_id == account
                        && a.account.credential_id == credential
                })
                .map(|a| a.clone())
        };
        let Some(admission) = admission.filter(|a| self.supports_model_retirement(&a.module))
        else {
            return;
        };

        self.store_starts();
        if self.persist_observation(
            &admission,
            "plugin",
            "model_retired",
            json!({"provider": admission.provider, "model": admission.model,
                "status": STATUS, "provider_code": PROVIDER_CODE}),
            false,
            admissions::Change::None,
        ) {
            // Once stored, duplicate callbacks need not enqueue it again even if
            // the outbox already delivered it. Retries use the same event ID.
            let mut admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(admission) = held(&mut admissions, session, id) {
                admission.model_retirement = Offer::Reported;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routing::{tests::Fake, Admission};

    #[tokio::test]
    async fn model_retirement_relay_offers_only_nonempty_ids_up_to_128_characters() {
        let fake = Fake::new();
        *fake.capabilities.lock().unwrap() =
            Some([OBSERVE_BACKOFF.into(), OBSERVE_MODEL_RETIRED.into()].into());
        let relay = Relay::new(fake);
        for (index, (id, offered)) in [
            (String::new(), false),
            ("é".repeat(128), true),
            ("x".repeat(129), false),
        ]
        .into_iter()
        .enumerate()
        {
            let run = format!("run-{index}");
            let selected = relay
                .select(
                    "session",
                    &run,
                    OPENCODE_GO,
                    "model",
                    None,
                    None,
                    Some(id.clone()),
                    || 1,
                )
                .await;
            let Admission::Chosen(choice) = selected.admission else {
                panic!("expected a chosen account, got {:?}", selected.admission);
            };
            assert_eq!(selected.admission_id.as_deref(), Some(id.as_str()));
            assert_eq!(
                relay.offer_model_retirement("session", &id, "model", &choice),
                offered
            );
        }
    }
}
