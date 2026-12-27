use super::{samples::Capture, *};
use crate::runner::{stand_in, store::Store};
use crate::runner_assembly::StoreAssembly;
use sha2::{Digest, Sha256};
use std::{fs, path::Path};
use thalamus_harness_runner::{
    agent_data::receive::{test_root, Receiver, TestInventory},
    agent_streams::stand_in::StandInDoor,
};

const OP: &str = "agent_streams.choose_folder";
const OLD: &str = "/old/work";
const VECTORS: &str = "test-vectors/thalamus-choose-folder-v1";
const OUTPUT: &str = "THALAMUS_CHOOSE_FOLDER_VECTOR_OUTPUT";

#[tokio::test]
async fn choose_folder_wire_bodies_are_pinned() {
    let fixture = stand_in::fixture();
    let owner = stand_in::owner();
    let reference = owner.session_ref().unwrap();
    fixture
        .call(
            &owner,
            "session.send",
            json!({"prompt":"hello", "send_id":"first"}),
        )
        .await
        .unwrap();
    fixture.handover_finished(&reference).await;
    let root = fixture._dir.path().canonicalize().unwrap();
    let folder = root.join("chosen");
    let other = root.join("another-project");
    fs::create_dir(&folder).unwrap();
    fs::create_dir(&other).unwrap();
    fixture.runner.set_move_receiver(Receiver::new(
        &root,
        Arc::new(StandInDoor::default()),
        Arc::new(TestInventory {
            roots: vec![test_root(&folder, "bound")],
            resolves: "the-project",
        }),
        None,
    ));

    let daemon = Daemon::new();
    let management = Rig::for_wire(None);
    let (serving, _) = watch::channel(Serving::Ready {
        runner: fixture.runner.clone(),
        events: None,
        restorer: None,
        #[cfg(feature = "test-support")]
        opencode2: None,
    });
    let (_control, mut wire) =
        daemon.running_with_management(Default::default(), serving, management.reader.clone());
    let app = json!({
        "op":"route.bind", "route_channel":CHANNEL, "epoch":EPOCH, "principal":Principal::Direct,
        "identity":{"harness":"alfonso-desktop","session":"alfonso-desktop-4711"},
        "target":{"kind":"management_surface","module_id":MODULE_ID},
    });
    bind_as(&mut wire, app.clone()).await;
    let mut capture = Capture::default();
    call(
        &mut wire,
        CALL,
        OP,
        json!({"session_ref": reference, "folder": folder}),
    )
    .await;
    capture.body(
        "not-waiting",
        "reply",
        &answer(&mut wire, CALL, FrameType::Error).await,
    );

    let store = Store::open(fixture.store.clone()).unwrap();
    store
        .write(&reference, |tx| {
            let mut record = tx.session::<crate::runner::SessionRecord>()?.unwrap();
            record.launch.scope.as_mut().unwrap().project_id = Some("the-project".into());
            record.project_root = OLD.into();
            tx.put_session(&record, 1)
        })
        .unwrap();
    fixture
        .store
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO harness_runner_bring_back(session_ref,state,used_at_ms,code,reason)
         VALUES (?1,'waiting',1,'needs_folder',?2)",
                [&reference, OLD],
            )
        })
        .unwrap();
    fixture.runner.close_returning_for_test();
    let send = || {
        fixture.call(
            &owner,
            "session.send",
            json!({"prompt":"again", "send_id":"next"}),
        )
    };
    let waiting = json!(send().await.unwrap_err());
    assert_eq!(
        waiting,
        json!({"code":"session_restoring",
        "message":"Choose a folder for this chat on this computer to bring it back. Its previous folder was /old/work.",
        "detail":{"folder":OLD,"reason":"needs_folder","retry_after_ms":5000,"causes":[{
            "code":"folder_missing","group":"not_found","module":"llm-runner","started":"no",
            "values":{"folder":OLD}
        }]}})
    );
    let legacy =
        crate::runner::causes::without_causes_for_test(async { json!(send().await.unwrap_err()) })
            .await;
    capture.body("before", "reply", &legacy);

    let mut scoped = app.clone();
    scoped["scope"] = json!(subc_protocol::scope::ScopeStamp::new(
        Principal::Direct,
        "a-chat",
        1,
        subc_protocol::scope::ScopeKind::Head,
    ));
    bind_as(&mut wire, scoped).await;
    call(
        &mut wire,
        CALL,
        OP,
        json!({"session_ref": reference, "folder": folder}),
    )
    .await;
    capture.body(
        "caller-forbidden",
        "reply",
        &answer(&mut wire, CALL, FrameType::Error).await,
    );
    bind_as(&mut wire, app).await;

    for (name, refused) in [
        ("folder-missing", root.join("missing")),
        ("different-project", other),
    ] {
        call(
            &mut wire,
            CALL,
            OP,
            json!({"session_ref": reference, "folder": refused}),
        )
        .await;
        capture.body(
            name,
            "reply",
            &answer(&mut wire, CALL, FrameType::Error).await,
        );
    }
    let query = json!({"method":OP, "params":{"session_ref":reference,"folder":folder}});
    call_raw(&mut wire, CALL, serde_json::to_vec(&query).unwrap()).await;
    let mut sample = query;
    sample["params"]["folder"] = json!("/fixture/chosen");
    sample["params"]["session_ref"] = json!("00000000000000000000000000000001");
    capture.body("choose", "request", &sample);
    capture.body(
        "choose",
        "reply",
        &answer(&mut wire, CALL, FrameType::Response).await,
    );
    bind_as(&mut wire, super::phones::phone()).await;
    call(
        &mut wire,
        CALL,
        OP,
        json!({"session_ref": reference, "folder": folder}),
    )
    .await;
    refusal(&mut wire, CALL, "not_waiting").await;

    capture.finish(VECTORS, OUTPUT);
    let output = std::env::var_os(OUTPUT);
    let dir = output.as_ref().map_or_else(
        || Path::new(env!("CARGO_MANIFEST_DIR")).join(VECTORS),
        |path| Path::new(path).to_owned(),
    );
    let mut files: Vec<_> = fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|file| file.extension().is_some_and(|ext| ext == "json"))
        .collect();
    files.sort_unstable();
    let mut sums = String::new();
    for file in files {
        use std::fmt::Write;
        writeln!(
            sums,
            "{:x}  {}",
            Sha256::digest(fs::read(&file).unwrap()),
            file.file_name().unwrap().to_str().unwrap()
        )
        .unwrap();
    }
    if output.is_some() {
        fs::write(dir.join("SHA256SUMS"), sums).unwrap();
    } else {
        assert_eq!(fs::read_to_string(dir.join("SHA256SUMS")).unwrap(), sums);
    }
}
