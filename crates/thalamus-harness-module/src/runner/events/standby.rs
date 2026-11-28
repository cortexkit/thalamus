//! Keep recovery and observation from waking a server that has no new work.
use crate::runner::{
    host::{StandbyBind, StandbyCheck},
    Runner, SessionRecord,
};

impl Runner {
    pub(super) fn bind_standby_for_recovery(
        &self,
        reference: &str,
        session: &SessionRecord,
    ) -> Result<bool, crate::Error> {
        Ok(matches!(
            self.host_for(session)?.bind_standby(
                self,
                reference,
                session.into(),
                StandbyCheck::Recovery
            )?,
            StandbyBind::Bound
        ))
    }

    pub(super) fn observation_waits_for_standby(
        &self,
        reference: &str,
        session: &SessionRecord,
    ) -> Result<bool, crate::Error> {
        let status = self.host_for(session)?.bind_standby(
            self,
            reference,
            session.into(),
            StandbyCheck::Observation,
        )?;
        if matches!(status, StandbyBind::Unreachable) {
            self.host_waiting(reference, Some("host_unreachable"))?;
        }
        Ok(!matches!(status, StandbyBind::NotHeld))
    }
}
