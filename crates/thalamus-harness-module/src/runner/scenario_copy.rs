use super::{store::harness_content::ContentLocator, store::scenario_copies::Copy, Runner};
use serde_json::{json, Value};

fn copy_reference(native: &str) -> String {
    cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
        runner: crate::runner_module(crate::opencode2::HARNESS),
        harness: crate::opencode2::HARNESS,
        session: native,
    })
}

impl Runner {
    pub(crate) async fn copy_scenario(
        &self,
        native: &str,
    ) -> Result<Value, (&'static str, String)> {
        let unavailable = |error: String| ("unavailable", error);
        if self
            .billing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .is_none()
        {
            return Err(unavailable(
                "scenario copying needs billing publication".into(),
            ));
        }
        let host = self
            .host_for_harness(crate::opencode2::HARNESS)
            .map_err(|error| unavailable(error.message))?
            .opencode2()
            .ok_or_else(|| unavailable("OpenCode 2 is unavailable".into()))?;
        let source = self
            .scenario_copy_source(native)
            .map_err(|error| unavailable(error.to_string()))?;
        let server = host
            .server_for_content(source.as_ref())
            .map_err(|error| unavailable(error.to_string()))?;
        let (id, messages, through) = server.copy_scenario(native).await?;
        let reference = copy_reference(&id);
        let copy = Copy {
            native: id.clone(),
            session_ref: reference.clone(),
            imported_through_seq: through,
            copied_at_ms: self.now(),
            caller_principal: subc_protocol::Principal::Direct,
            content: server.scenario_copy_locator(&id),
        };
        self.store
            .write(&reference, |tx| tx.put_scenario_copy(&copy))
            .map_err(|error| unavailable(error.to_string()))?;
        self.publish_billing(None)
            .map_err(|error| unavailable(error.to_string()))?;
        Ok(json!({"session_id": id, "messages": messages}))
    }

    fn scenario_copy_source(&self, native: &str) -> Result<Option<ContentLocator>, crate::Error> {
        if let Some(reference) = self
            .store
            .live_native_session(crate::opencode2::HARNESS, native)
        {
            return Ok(self
                .session(&reference)
                .map_err(|refusal| refusal.message)?
                .and_then(|session| session.content));
        }
        // A copy can itself be copied before it has a runner session record.
        if let Some(content) = self
            .store
            .snapshot(&copy_reference(native), |tx| tx.scenario_copy_content())?
        {
            return Ok(Some(content));
        }
        // Retired sessions are no longer indexed by native id, but their rows may
        // still be present. With no recorded locator, keep the native heads lookup.
        for reference in self.store.session_refs()? {
            let content = self
                .session(&reference)
                .ok()
                .flatten()
                .and_then(|s| s.content);
            if matches!(&content, Some(ContentLocator::Opencode2 { session, .. }) if session == native)
            {
                return Ok(content);
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::{
        stand_in::{fixture, owner},
        tests::send,
    };

    #[tokio::test]
    async fn scenario_copy_billing_boundary_survives_publication_adoption_and_retirement() {
        let f = fixture();
        let root = f._dir.path();
        std::fs::create_dir_all(root.join("opencode2-server/data/opencode")).unwrap();
        f.runner.enable_billing(root, None).unwrap();
        let binding = owner();
        f.call(&binding, "session.send", send("template", "template-1"))
            .await
            .unwrap();
        let template = f
            .runner
            .session(&binding.session_ref().unwrap())
            .unwrap()
            .unwrap();
        let reference =
            cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
                runner: crate::MODULE_ID,
                harness: crate::opencode2::HARNESS,
                session: "ses_scenario_copy",
            });
        let copy = Copy {
            native: "ses_scenario_copy".into(),
            session_ref: reference.clone(),
            imported_through_seq: 47,
            copied_at_ms: 123,
            caller_principal: subc_protocol::Principal::Direct,
            content: None,
        };
        f.runner
            .store
            .write(&reference, |tx| tx.put_scenario_copy(&copy))
            .unwrap();
        let roots = || -> Value {
            serde_json::from_slice(
                &std::fs::read(root.join("opencode-sessions/roots.json")).unwrap(),
            )
            .unwrap()
        };
        let item = || -> Value {
            roots()["roots"]
                .as_array()
                .unwrap()
                .iter()
                .flat_map(|root| root["sessions"].as_array().into_iter().flatten())
                .find(|item| item["session"] == "ses_scenario_copy")
                .unwrap()
                .clone()
        };
        f.runner.publish_billing(None).unwrap();
        assert_eq!(item()["imported_through_seq"], 47);
        assert_eq!(item()["session_ref"], reference);
        assert_eq!(item()["owner_principal"], crate::MODULE_ID);
        // An unrelated publication rebuilds membership from durable records, not the old file.
        f.runner
            .publish_billing(Some(&binding.session_ref().unwrap()))
            .unwrap();
        assert_eq!(item()["imported_through_seq"], 47);
        assert_eq!(item()["owner_principal"], crate::MODULE_ID);
        let mut adopted = template;
        adopted.host.as_mut().unwrap().native_id.0 = "ses_scenario_copy".into();
        f.runner
            .store
            .write(&reference, |tx| tx.put_session(&adopted, f.runner.now()))
            .unwrap();
        f.runner.publish_billing(None).unwrap();
        assert_eq!(item()["owner_principal"], "prefrontal-core");
        assert_eq!(
            item()["imported_through_seq"],
            47,
            "adoption must not expose frozen usage"
        );
        f.runner
            .retire(&reference, &mut adopted, f.runner.now())
            .unwrap();
        f.runner.publish_billing(Some(&reference)).unwrap();
        assert_eq!(
            item()["imported_through_seq"],
            47,
            "retirement precedes host deletion"
        );
        assert_eq!(item()["state"], "done");
        let held = f
            .store
            .with_read(super::super::store::scenario_copies::all)
            .unwrap();
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].copied_at_ms, 123);
        f.runner
            .store
            .write(&reference, |tx| tx.tombstone_deleted(&adopted.lineage))
            .unwrap();
        assert!(f
            .store
            .with_read(super::super::store::scenario_copies::all)
            .unwrap()
            .is_empty());
        f.runner.publish_billing(None).unwrap();
        assert!(!roots().to_string().contains("ses_scenario_copy"));
    }
}
