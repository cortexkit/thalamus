//! The error of a run whose sign-in or key the vault gives out no more: the person removed it
//! while the run went on, or it has to be signed in to again.

use cortexkit_claustrum_client::CredentialErrorClass;
use cortexkit_role_llm_runner::errors::provider_codes;
use cortexkit_role_llm_runner::run::RunError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LostLogin {
    /// It isn't in the vault any more. Another account may serve the next turn.
    Removed,
    /// It has to be signed in to again.
    Ended,
}

impl LostLogin {
    /// A vanished credential can stop the first request before it reaches its provider.
    /// A normal run still uses `run_error`; a model trial can restore the earlier selection.
    pub async fn reject_model_request(
        self,
        runner: &super::Runner,
        session: &str,
        run: &str,
        step: &str,
    ) -> Result<Option<cortexkit_role_llm_runner::head_selection::PlanModel>, super::Refusal> {
        runner
            .reject_run_model_error(session, run, step, &self.run_error())
            .await
    }

    /// What the vault's refusal of a read says about the login, or `None` when it says nothing
    /// about it.
    pub fn told_by(class: CredentialErrorClass) -> Option<Self> {
        match class {
            CredentialErrorClass::CredentialAbsent => Some(Self::Removed),
            CredentialErrorClass::AuthRequired => Some(Self::Ended),
            _ => None,
        }
    }

    pub fn run_error(self) -> RunError {
        match self {
            // As when routing finds no account: the next turn is given one anew.
            Self::Removed => RunError::new(
                "transient",
                "the account that this run uses isn't available on this computer any more; continue the work with another one",
                provider_codes::ACCOUNT_SELECTION_REFUSED,
            ),
            Self::Ended => RunError::new(
                crate::routing::AUTH_REQUIRED,
                "the account for the run's model request needs a new sign-in; continue the work once the person has signed in",
                crate::routing::AUTH_REQUIRED,
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lost_login_says_what_the_person_can_do() {
        let cause = |class| {
            let error = serde_json::to_value(LostLogin::told_by(class)?.run_error()).unwrap();
            super::super::causes::run_cause(&error, None, None).map(|cause| cause.cause().code)
        };
        assert_eq!(
            cause(CredentialErrorClass::CredentialAbsent).as_deref(),
            Some("no_account_yet")
        );
        assert_eq!(
            cause(CredentialErrorClass::AuthRequired).as_deref(),
            Some("sign_in_ended")
        );
        // A vault that can't be reached says nothing about the login.
        assert_eq!(LostLogin::told_by(CredentialErrorClass::Transport), None);
    }
}
