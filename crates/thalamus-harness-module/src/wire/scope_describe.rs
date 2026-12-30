//! Asking the daemon about a scope (`scope.describe`) on this module's control connection.
//! This module speaks the control protocol itself, so it can't use the client library's
//! `ModuleHandle::scope_describe`.
use super::{registration::Claims, *};
use crate::scope_epochs::{Describe, Described, NoAnswer};
use std::sync::atomic::{AtomicBool, Ordering};
use subc_protocol::{
    scope::ScopeStatus,
    session::{ModuleControlRequestFromModule, ModuleControlResponseToModule},
    ModuleHelloAckBody, Principal,
};

const OPERATION: &str = "scope.describe";

/// Outlives an announced replacement of the daemon, as the claims' connection does.
pub(super) struct Asker {
    control: Arc<Claims>,
    served: AtomicBool,
}

impl Asker {
    pub(super) fn new(control: Arc<Claims>, ack: &ModuleHelloAckBody) -> Self {
        let asker = Self {
            control,
            served: AtomicBool::new(false),
        };
        asker.connected(ack);
        asker
    }

    /// The daemon that answered `ack` is the one asked from now on.
    pub(super) fn connected(&self, ack: &ModuleHelloAckBody) {
        let served = ack.subc_ops.iter().any(|op| op == OPERATION);
        self.served.store(served, Ordering::Release);
    }
}

#[async_trait::async_trait]
impl Describe for Asker {
    async fn describe(&self, owner: &Principal, scope_ref: &str) -> Result<Described, NoAnswer> {
        if !self.served.load(Ordering::Acquire) {
            return Err(NoAnswer::NotServed);
        }
        let request = ModuleControlRequestFromModule::ScopeDescribe {
            owner: owner.clone(),
            scope_ref: scope_ref.to_owned(),
        };
        let reply = self
            .control
            .call(&request)
            .await
            .map_err(|_| NoAnswer::Failed)?;
        if reply.header.ty != FrameType::Response || reply.header.epoch != 0 {
            return Err(NoAnswer::Failed);
        }
        let response = serde_json::from_slice(&reply.body).or_else(|_| {
            let mut raw: serde_json::Value = serde_json::from_slice(&reply.body)?;
            if let Some(stamp) = raw.get_mut("scope") {
                let (personal, parsed) = super::reader::scope(stamp.clone());
                if personal {
                    *stamp = serde_json::to_value(
                        parsed.map_err(<serde_json::Error as serde::de::Error>::custom)?,
                    )?;
                }
            }
            serde_json::from_value(raw)
        });
        match response {
            Ok(ModuleControlResponseToModule::ScopeDescribe {
                status,
                scope,
                owner_synced,
                owner_configured,
                ..
            }) => Ok(Described {
                // The daemon sends the stamp only of a live scope.
                live: scope.filter(|_| status == ScopeStatus::Live),
                owner_synced: owner_synced || !owner_configured,
                owner_configured,
                gone: status == ScopeStatus::NotLive && (owner_synced || !owner_configured),
            }),
            _ => Err(NoAnswer::Failed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn ack(ops: &[&str]) -> ModuleHelloAckBody {
        serde_json::from_value(json!({
            "negotiated_ver": subc_protocol::PROTOCOL_VERSION, "subc_ops": ops,
            "subc_capabilities": [],
        }))
        .unwrap()
    }

    fn owner() -> Principal {
        Principal::Reserved {
            module_id: "prefrontal-core".into(),
        }
    }

    /// The daemon's side of one question: answer it with a frame of kind `ty`.
    async fn answered(ty: FrameType, body: Value) -> (Value, Result<Described, NoAnswer>) {
        let (tx, mut rx) = mpsc::channel(4);
        let claims = Arc::new(Claims::new(tx));
        let asker = Asker::new(claims.clone(), &ack(&[OPERATION]));
        let principal = owner();
        let daemon = async {
            let request = rx.recv().await.unwrap();
            let corr = request.header.corr;
            let reply = Frame::build(ty, flags(), 0, 0, corr, body.to_string().into_bytes());
            assert!(claims.receive(&reply.unwrap()));
            serde_json::from_slice(&request.body).unwrap()
        };
        let (answer, request) = tokio::join!(asker.describe(&principal, "agent-scope"), daemon);
        (request, answer)
    }

    #[tokio::test]
    async fn the_daemons_answers_about_a_scope_are_read() {
        let stamp = json!({"owner": owner(), "ref": "agent-scope", "scope_epoch": 7,
            "kind": "head", "project_id": "p", "owner_authorized": true});
        let reply = |status: &str, scope: Value, synced: bool, configured: bool| {
            json!({"op": "scope.describe", "status": status, "scope_epoch": 7,
                "daemon_incarnation": "d", "owner_synced": synced,
                "owner_configured": configured, "scope": scope})
        };
        let live = reply("live", stamp, true, true);
        let (request, live) = answered(FrameType::Response, live).await;
        assert_eq!(
            request,
            json!({"op": "scope.describe", "owner": owner(), "ref": "agent-scope"})
        );
        let live = live.unwrap();
        assert_eq!(
            (live.live.unwrap().scope_epoch, live.owner_synced),
            (7, true)
        );

        // An owner that the daemon's settings don't name never registers its scopes, so nobody
        // waits for it.
        for (status, synced, configured, over, gone) in [
            ("ended", true, true, true, false),
            ("ended", false, false, true, false),
            ("not_live", false, true, false, false),
            ("not_live", true, true, true, true),
            ("not_live", false, false, true, true),
        ] {
            let reply = reply(status, Value::Null, synced, configured);
            let (_, answer) = answered(FrameType::Response, reply).await;
            let expected = Described {
                live: None,
                owner_synced: over,
                owner_configured: configured,
                gone,
            };
            assert_eq!(answer, Ok(expected), "{status}, configured: {configured}");
        }
        let (_, unknown) = answered(
            FrameType::Response,
            reply("unknown", Value::Null, true, true),
        )
        .await;
        assert_eq!(unknown, Err(NoAnswer::Failed));
        let refusal = json!({"code": "backend_error", "message": "no"});
        let (_, answer) = answered(FrameType::Error, refusal).await;
        assert_eq!(answer, Err(NoAnswer::Failed));
    }

    #[tokio::test]
    async fn a_daemon_that_doesnt_list_the_operation_is_never_asked() {
        let (tx, mut rx) = mpsc::channel(4);
        let claims = Arc::new(Claims::new(tx));
        let asker = Asker::new(claims.clone(), &ack(&["route.open"]));
        assert_eq!(
            asker.describe(&owner(), "agent-scope").await,
            Err(NoAnswer::NotServed)
        );
        assert!(rx.try_recv().is_err(), "the daemon was asked");

        // The daemon that replaces it can serve the question, and a closed connection can't.
        asker.connected(&ack(&[OPERATION]));
        claims.close();
        assert_eq!(
            asker.describe(&owner(), "agent-scope").await,
            Err(NoAnswer::Failed)
        );
    }
}
