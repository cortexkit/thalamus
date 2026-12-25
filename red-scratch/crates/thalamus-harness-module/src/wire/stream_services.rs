use super::Serving;
use crate::agent_streams::journal::ChatFolders;
use crate::agent_streams::ContainerNaming;
use crate::agent_streams::{door::Transport, producer, Producer, Restorer};
use crate::{opencode2::Opencode2Host, runner::Runner, session_events::Publisher, Error};
use cortexkit_store::SqliteStore;
use std::sync::Arc;

/// Assemble the services once the store, runner and hosts are ready. Constructing the
/// door and starting the producer do not wait for Engram to answer.
#[allow(clippy::too_many_arguments)]
pub(super) fn ready(
    runner: &Arc<Runner>,
    events: Option<Arc<Publisher>>,
    store: Arc<SqliteStore>,
    door: Arc<dyn Transport>,
    opencode2: Option<Arc<Opencode2Host>>,
    claude_code_version: Option<String>,
    journals: Option<Arc<dyn ChatFolders>>,
    restored: bool,
    naming: ContainerNaming,
) -> Result<(Serving, Producer), Error> {
    let restorer = Restorer::new(
        store.clone(),
        door.clone(),
        runner,
        opencode2
            .clone()
            .map(|host| host as Arc<dyn crate::agent_streams::restore::ImportHost>),
    )?
    .with_journals(journals.clone());
    let restorer = if naming == ContainerNaming::SessionRef {
        restorer.with_move_cursors(store.clone())?
    } else {
        restorer
    };
    let producer = producer::start_with_naming(
        store,
        door,
        runner,
        Arc::new(crate::opencode2::runner_hosts::LiveHosts {
            opencode2: opencode2.clone(),
            claude_code_version,
            journals,
        }),
        restored,
        naming,
    )?;
    runner.set_move_cover(producer.cover.clone());
    Ok((
        Serving::Ready {
            runner: runner.clone(),
            events,
            restorer: Some(Arc::new(restorer)),
            #[cfg(feature = "test-support")]
            opencode2,
        },
        producer,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_streams::{container_ref, stand_in::StandInDoor, RESTORE_OPERATION};
    use crate::runner::{stand_in, store::harness_content::ContentLocator, store::Store};
    use crate::wire::{flags, serve_from, Health};
    use crate::StoreAssembly;
    use serde_json::json;
    use std::time::Duration;
    use subc_protocol::session::{OperatorConfirmReply, OperatorConfirmRequest};
    use subc_protocol::{Frame, FrameType};
    use subc_transport::write_frame;

    async fn approve_restore(
        client: &mut tokio::io::DuplexStream,
        rx: &mut tokio::sync::mpsc::Receiver<Frame>,
        channel: u16,
    ) {
        let ask = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!((ask.header.ty, ask.header.channel), (FrameType::Request, 0));
        let question: OperatorConfirmRequest = serde_json::from_slice(&ask.body).unwrap();
        assert_eq!(question.operation.as_deref(), Some(RESTORE_OPERATION));
        assert_eq!((question.route_channel, question.route_epoch), (channel, 1));
        let answer = Frame::build(
            FrameType::Response,
            flags(),
            0,
            0,
            ask.header.corr,
            serde_json::to_vec(&OperatorConfirmReply::confirmed()).unwrap(),
        )
        .unwrap();
        write_frame(client, &answer).await.unwrap();
    }

    async fn restore_while_starting(principal: serde_json::Value, count: usize) -> Frame {
        let direct = principal["kind"] == "direct";
        let (_startup, watched) = tokio::sync::watch::channel(Serving::Starting);
        let (mut client, mut server) = tokio::io::duplex(32 * 1024);
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        let task = tokio::spawn(async move {
            serve_from(
                &mut server,
                &tx,
                Arc::new(Health::default()),
                watched,
                &crate::drain::Drain::default(),
                None,
                None,
            )
            .await
        });
        let bind = json!({"op":"route.bind","route_channel":7,"epoch":1,
            "principal":principal,"identity":{"harness":"ck","session":""},
            "target":{"kind":"management_surface","module_id":crate::MODULE_ID}});
        let frame = Frame::build(
            FrameType::Request,
            flags(),
            0,
            0,
            1,
            bind.to_string().into_bytes(),
        )
        .unwrap();
        write_frame(&mut client, &frame).await.unwrap();
        assert_eq!(rx.recv().await.unwrap().header.ty, FrameType::Response);

        let body = json!({"method":RESTORE_OPERATION}).to_string().into_bytes();
        for index in 0..count {
            let frame = Frame::build(
                FrameType::Request,
                flags(),
                7,
                1,
                index as u64 + 2,
                body.clone(),
            )
            .unwrap();
            write_frame(&mut client, &frame).await.unwrap();
            if direct && index < crate::wire::QUEUE_CAPACITY {
                approve_restore(&mut client, &mut rx, 7).await;
            }
        }
        // A pong proves the reader got past the restores; a queued job cannot answer
        // while startup is held, but an admission refusal must precede the pong.
        let ping = Frame::build(FrameType::Ping, flags(), 0, 0, 0, Vec::new()).unwrap();
        write_frame(&mut client, &ping).await.unwrap();
        let first = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        drop(client);
        task.await.unwrap().unwrap();
        first
    }

    #[tokio::test]
    async fn restore_refuses_non_operators_before_waiting_for_startup() {
        let reply =
            restore_while_starting(json!({"kind":"reserved","module_id":"prefrontal-core"}), 1)
                .await;
        assert_eq!(reply.header.ty, FrameType::Error);
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(body["code"], "caller_forbidden");
    }

    #[tokio::test]
    async fn restore_cannot_exceed_the_management_queue_during_startup() {
        let reply =
            restore_while_starting(json!({"kind":"direct"}), crate::wire::QUEUE_CAPACITY + 1).await;
        assert_eq!(reply.header.ty, FrameType::Error);
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(body["code"], "busy");
    }

    #[tokio::test]
    async fn starting_stream_services_backs_up_an_agent_and_serves_restore() {
        let harness = crate::pi_head::HARNESS;
        let fixture = stand_in::fixture_for(harness);
        let mut owner = stand_in::owner();
        owner.identity = subc_protocol::BindIdentity::new(harness, "s1");
        let plan: serde_json::Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/fetch-plan-v1/broca-worker.json"
        ))
        .unwrap();
        fixture
            .call(
                &owner,
                "session.send",
                json!({"prompt":"hello","send_id":"first","plan":plan}),
            )
            .await
            .unwrap();
        let reference = owner.session_ref().unwrap();
        fixture.handover_finished(&reference).await;
        let native = "native-s1";
        let file = fixture._dir.path().join("session.jsonl");
        let bytes = b"{\"message\":\"hello\"}\n";
        std::fs::write(&file, bytes).unwrap();
        let mut record = fixture.runner.session(&reference).unwrap().unwrap();
        record.launch.agent = Some("agent-s1".into());
        record.content = Some(ContentLocator::Pi {
            file: file.clone(),
            session: native.into(),
        });
        Store::open(fixture.store.clone())
            .unwrap()
            .write(&reference, |tx| {
                tx.put_session(&record, record.last_activity)
            })
            .unwrap();

        let door = Arc::new(StandInDoor::uploading());
        let (ready, producer) = ready(
            &fixture.runner,
            None,
            fixture.store.clone(),
            door.clone(),
            None,
            None,
            None,
            false,
            ContainerNaming::Legacy,
        )
        .unwrap();
        let health = Arc::new(Health::default());
        health.storage(None);
        health.connected(true);
        health.agent_streams(&producer);
        assert_eq!(
            health.report().2["components"]["agent_streams"]["ready"],
            true
        );
        let container = container_ref(&reference);
        tokio::time::timeout(Duration::from_secs(5), async {
            while !door.stream(&container).1.ends_with(bytes) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the startup producer didn't stream the agent head");
        std::fs::remove_file(&file).unwrap();

        let (serving, watched) = tokio::sync::watch::channel(ready);
        let (mut client, mut server) = tokio::io::duplex(8192);
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        let task = tokio::spawn({
            let health = health.clone();
            async move {
                serve_from(
                    &mut server,
                    &tx,
                    health,
                    watched,
                    &crate::drain::Drain::default(),
                    None,
                    None,
                )
                .await
            }
        });
        for (channel, principal) in [
            (7, json!({"kind":"reserved","module_id":"prefrontal-core"})),
            (8, json!({"kind":"direct"})),
        ] {
            let bind = json!({"op":"route.bind","route_channel":channel,"epoch":1,
                "principal":principal,"identity":{"harness":"ck","session":""},
                "target":{"kind":"management_surface","module_id":crate::MODULE_ID}});
            let frame = Frame::build(
                FrameType::Request,
                flags(),
                0,
                0,
                1,
                serde_json::to_vec(&bind).unwrap(),
            )
            .unwrap();
            write_frame(&mut client, &frame).await.unwrap();
            assert_eq!(rx.recv().await.unwrap().header.ty, FrameType::Response);
            let body = json!({"method":RESTORE_OPERATION,"params":{"sessions":[reference]}});
            let frame = Frame::build(
                FrameType::Request,
                flags(),
                channel,
                1,
                2,
                serde_json::to_vec(&body).unwrap(),
            )
            .unwrap();
            write_frame(&mut client, &frame).await.unwrap();
            if channel == 8 {
                assert!(!file.exists());
                approve_restore(&mut client, &mut rx, channel).await;
            }
            let reply = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .unwrap()
                .unwrap();
            let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
            if channel == 7 {
                assert_eq!(body["code"], "caller_forbidden", "{body}");
                assert!(!file.exists());
            } else {
                assert_eq!(body["result"]["sessions"][0]["action"], "rebuilt", "{body}");
                assert_eq!(std::fs::read(&file).unwrap(), bytes);
            }
        }
        drop(client);
        task.await.unwrap().unwrap();
        serving.send_replace(Serving::Unavailable);
        drop(producer);
        assert!(health.report().2["components"]
            .get("agent_streams")
            .is_none());
    }
}
