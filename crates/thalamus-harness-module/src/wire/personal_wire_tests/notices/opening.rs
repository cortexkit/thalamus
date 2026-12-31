use super::*;
use std::sync::{mpsc, Mutex};
use tokio::sync::oneshot;

type Gate = (oneshot::Sender<()>, mpsc::Receiver<()>);

#[derive(Default)]
struct Catalog(Mutex<Option<Gate>>);

impl Catalog {
    fn service(self: &Arc<Self>) -> crate::module_secrets::test_daemon::Extension {
        let catalog = self.clone();
        Arc::new(move |_, body| {
            Some(match body["op"].as_str() {
                Some("server.describe") => json!({
                    "op":"server.describe","protocol_ver":2,"subc_ops":["route.open","catalog.list","catalog.watch"],
                    "capabilities":[crate::personal::SCOPE_CAPABILITY, subc_protocol::scope::FLOW_SCOPES_CAPABILITY],"connected_clients":1,
                }),
                Some("catalog.list") => {
                    json!({"op":"catalog.list","generation":1,"subc_ops":[],"catalog_complete":true,
                "modules":[{"module_id":"aft","state":"running","roles":[],"control_ops":[],
                    "capabilities":{"provides":["tool-provider/v1",crate::personal::SCOPE_CAPABILITY],"requires":[],"must_never_reach":[]}}]})
                }
                Some("route.open") if body["target"]["module_id"] == "aft" => {
                    json!({"op":"route.open","route_channel":7,"route_epoch":1})
                }
                _ if body["name"] == "tool.catalog" => {
                    let gate = catalog.0.lock().unwrap().take();
                    if let Some((entered, release)) = gate {
                        let _ = entered.send(());
                        // Whatever else this thread had to do goes on meanwhile on another.
                        tokio::task::block_in_place(|| {
                            let _ = release.recv_timeout(Duration::from_secs(120));
                        });
                        return Some(json!({}));
                    }
                    json!({"generation":"fixture","catalog_digest":"fixture","tools":[{
                    "name":"read","description":"Read a note","semantics":1,"schema_digest":"a".repeat(64),
                    "capabilities":["code.read/v1"],"input_schema":{"type":"object"}}]})
                }
                _ if body["name"] == "read" => json!({"content":[{"type":"text","text":"done"}]}),
                _ if body["name"].is_string() => json!({}),
                _ => return None,
            })
        })
    }

    fn stall(&self) -> (oneshot::Receiver<()>, mpsc::Sender<()>) {
        let (entered, waiting) = oneshot::channel();
        let (release, stalled) = mpsc::channel();
        *self.0.lock().unwrap() = Some((entered, stalled));
        (waiting, release)
    }
}

async fn begin(daemon: &mut Daemon, window: u16, body: Value) -> u64 {
    daemon.corr += 1;
    let frame = Frame::build(
        FrameType::Request,
        flags(),
        window,
        1,
        daemon.corr,
        body.to_string().into_bytes(),
    )
    .unwrap();
    write_frame(&mut daemon.control, &frame).await.unwrap();
    daemon.corr
}

async fn while_opening(daemon: &mut Daemon, mut entered: oneshot::Receiver<()>) {
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            tokio::select! {
                reached = &mut entered => { reached.unwrap(); break; }
                frame = read_frame(&mut daemon.control) => {
                    let frame = frame.unwrap().unwrap();
                    assert_eq!((frame.header.ty, frame.header.channel), (FrameType::Request, 0));
                    daemon.scope_request(frame).await;
                }
            }
        }
    })
    .await
    .expect("the opening never reached its stalled provider");
}

async fn answer(daemon: &mut Daemon, corr: u64) -> (FrameType, Value) {
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let frame = read_frame(&mut daemon.control).await.unwrap().unwrap();
            if frame.header.ty == FrameType::Request && frame.header.channel == 0 {
                daemon.scope_request(frame).await;
            } else if frame.header.corr == corr {
                return (
                    frame.header.ty,
                    serde_json::from_slice(&frame.body).unwrap(),
                );
            }
        }
    })
    .await
    .expect("the opening did not finish")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn personal_slow_catalog_does_not_block_another_chat() {
    let catalog = Arc::new(Catalog::default());
    let mut rig = Rig::new_with_sdk("opencode2", None, Some(catalog.service())).await;
    rusqlite::Connection::open(rig.app.path().join("opencode.db"))
        .unwrap()
        .execute("INSERT INTO session_v2(id) VALUES('slow')", [])
        .unwrap();
    let tool = |path| {
        request(
            "personal.exchange",
            json!({"path":path,"body":{
        "session_id":"chat","call_id":"read","call_key":"read","tool":"read","args":{}}}),
        )
    };
    let (ty, started) = rig.daemon.ask(WINDOW, tool("/own/tools/execute")).await;
    assert_eq!(ty, FrameType::Response, "{started}");
    assert_ne!(started["result"]["result"]["code"], "tool_not_selected");

    let (entered, release) = catalog.stall();
    let blocked = begin(
        &mut rig.daemon,
        WINDOW,
        request("personal.open", json!({"session_id":"slow"})),
    )
    .await;
    while_opening(&mut rig.daemon, entered).await;
    oc_entry(
        &rig,
        "user",
        "user",
        json!({"text":"Continue","time":{"created":1}}),
    );
    tokio::time::timeout(Duration::from_secs(60), async {
        let step = request(
            "personal.exchange",
            json!({"path":"/own/step","body":{
            "session_id":"chat","request":"user","newest":"user","wait_ms":2000,
            "provider":"fixture","model":"small","context":8000,"output":1000}}),
        );
        rig.pending("while-opening", json!(["idle_start", "steer"]))
            .await;
        let (frame, _) = rig.next_notice().await;
        rig.reply(&frame, json!({"state":"in"})).await;
        let [(step_ty, step), (wait_ty, wait)] = rig
            .daemon
            .ask_together([(WINDOW, step), (WINDOW, tool("/own/tools/wait"))])
            .await;
        assert_eq!(step_ty, FrameType::Response, "{step}");
        assert_eq!(wait_ty, FrameType::Response, "{wait}");
        assert_eq!(wait["result"]["result"]["outcome"], "completed", "{wait}");
        rig.expect("while-opening", "delivered").await;
    })
    .await
    .expect("another chat waited for the stalled catalog");
    release.send(()).unwrap();
    let (ty, opened) = answer(&mut rig.daemon, blocked).await;
    assert_eq!(ty, FrameType::Response, "{opened}");
    rig.daemon.end().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn personal_failed_open_ends_its_tentative_scopes_before_the_next_fork() {
    let catalog = Arc::new(Catalog::default());
    let mut rig = Rig::new_with_sdk("opencode2", None, Some(catalog.service())).await;
    let database = rig.app.path().join("opencode.db");
    rusqlite::Connection::open(&database).unwrap().execute_batch(
        "INSERT INTO session_v2(id,parent_id) VALUES('parent',NULL),('doomed','parent'),('sibling','parent');",
    ).unwrap();
    const DOOMED: u16 = 8;
    bind_app(&mut rig.daemon, DOOMED, Some("no")).await;
    let (ty, attached) = rig
        .daemon
        .ask(DOOMED, app_attach(rig.app.path(), &database))
        .await;
    assert_eq!(ty, FrameType::Response, "{attached}");

    let open = |native| {
        request(
            "personal.open",
            json!({"session_id":native,"parent":"parent"}),
        )
    };
    let (entered, release) = catalog.stall();
    begin(&mut rig.daemon, DOOMED, open("doomed")).await;
    while_opening(&mut rig.daemon, entered).await;
    let sibling = begin(&mut rig.daemon, WINDOW, open("sibling")).await;
    let close = Frame::build(
        FrameType::Push,
        flags(),
        0,
        0,
        0,
        json!({"op":"route.closed","channels":[DOOMED]})
            .to_string()
            .into_bytes(),
    )
    .unwrap();
    write_frame(&mut rig.daemon.control, &close).await.unwrap();
    // The service has told the module the caller is gone before the catalog fails.
    assert_eq!(
        rig.daemon.ask(0, json!({"op":"health.check"})).await.0,
        FrameType::Response
    );
    release.send(()).unwrap();
    let (ty, opened) = answer(&mut rig.daemon, sibling).await;
    assert_eq!(ty, FrameType::Response, "{opened}");

    assert!(!rig.daemon.scopes.keys().any(|id| id.ends_with("-doomed")));
    let (parent, _) = rig
        .daemon
        .scopes
        .iter()
        .find(|(id, _)| id.ends_with("-parent"))
        .unwrap();
    let (_, worker) = rig
        .daemon
        .scopes
        .iter()
        .find(|(id, _)| id.ends_with("-sibling"))
        .unwrap();
    assert_eq!(&worker["parent"]["ref"], parent.as_str());
    assert_eq!(
        worker["parent"]["scope_epoch"],
        rig.daemon.scopes[parent]["scope_epoch"]
    );
    let db = rig.store();
    for sql in [
        "SELECT count(*) FROM personal_app_chat WHERE session LIKE '%-doomed'",
        "SELECT count(*) FROM harness_runner_session WHERE session_ref LIKE '%-doomed'",
    ] {
        assert_eq!(
            db.query_row(sql, [], |row| row.get::<_, i64>(0)).unwrap(),
            0
        );
    }
    rig.daemon.end().await;
}
