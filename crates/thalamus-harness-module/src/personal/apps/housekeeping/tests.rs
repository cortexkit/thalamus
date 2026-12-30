use super::*;

struct Fixture {
    _root: tempfile::TempDir,
    _outside: tempfile::TempDir,
    opened: crate::personal::Opened,
    profile: Profile,
    project: std::path::PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = crate::tests::module_data_dir();
        let outside = tempfile::tempdir().unwrap();
        let store = outside.path().join("sessions");
        let project = store.join("--project--");
        std::fs::create_dir_all(&project).unwrap();
        let opened = crate::personal::Opened::open(
            root.path(),
            root.path().join("connection.json"),
            Default::default(),
            Default::default(),
        )
        .unwrap();
        let profile = Profile::ensure(
            &opened.apps.db,
            root.path(),
            App::Pi,
            outside.path(),
            &store,
            false,
        )
        .unwrap();
        Self {
            _root: root,
            _outside: outside,
            opened,
            profile,
            project,
        }
    }

    fn chat(&self, native: &str) -> String {
        let session = super::super::session(&self.profile, native);
        self.opened.apps.db.with_conn_fenced(|conn| conn.execute(
            "INSERT INTO personal_app_chat(session,harness,last_used_ms,temporary) VALUES(?1,'pi',0,0)", [&session],
        )).unwrap();
        session
    }

    fn put(&self, native: &str, version: u64) {
        let header = json!({"type":"session","version":version,"id":native});
        // The scan needs only the header, even if an entry after it is unreadable.
        std::fs::write(
            self.project.join(format!("{native}.jsonl")),
            format!("{header}\nnot an entry\n"),
        )
        .unwrap();
    }

    async fn sweep(&self, when: u64) -> usize {
        self.opened
            .apps
            .reconcile_app(App::Pi, None, false, false, when)
            .await
            .unwrap()
    }

    async fn report(&self, native: &str) {
        use super::super::{Attached, RouteState};
        let mut state = RouteState {
            attached: Some(Attached {
                folder: self.project.clone(),
                profile: self.profile.clone(),
                answer: json!({}),
                check: None,
            }),
            ..Default::default()
        };
        self.opened
            .apps
            .change(&mut state, native, &json!({"deleted":true}))
            .await
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(1),
            self.opened.apps.housekeeping_wake(App::Pi).notified(),
        )
        .await
        .unwrap();
    }

    fn marks(&self) -> Vec<i64> {
        self.opened
            .apps
            .db
            .with_read(|conn| {
                let mut query = conn
                    .prepare("SELECT first_missing_ms FROM personal_app_absent ORDER BY session")?;
                let rows = query.query_map([], |row| row.get(0))?;
                rows.collect::<rusqlite::Result<_>>()
            })
            .unwrap()
    }
}

#[derive(Default)]
struct StandIn {
    known: BTreeSet<String>,
    erased: std::sync::Mutex<Vec<String>>,
    listings: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl ChatProvider for StandIn {
    async fn known(&self) -> Option<BTreeSet<String>> {
        self.listings
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Some(self.known.clone())
    }

    async fn erase(&self, session: &str) -> bool {
        self.erased.lock().unwrap().push(session.into());
        true
    }
}

#[tokio::test]
async fn personal_listed_chat_does_not_enter_the_grace_period_and_refuses_after_a_deletion_report()
{
    let f = Fixture::new();
    let id = "00000000-0000-4000-8000-000000000009";
    let path = f.project.join(format!("2025-01-01T00-00-00_{id}.jsonl"));
    let header = json!({"type":"session","version":3,"id":id,"cwd":"/home/example/project","timestamp":"2025-01-01T00:00:00Z"});
    let message = json!({"type":"message","id":"00000001","parentId":null,"timestamp":"2025-01-01T00:00:00Z",
        "message":{"role":"user","content":[{"type":"text","text":"An example."}]}});
    std::fs::write(&path, format!("{header}\n{message}\n")).unwrap();
    let apps = &f.opened.apps;
    let request = json!({"source":{"harness":"pi","location":f.profile.store_path,"session":id},"tag_floor":17});
    let list = apps.chat_list(request.clone()).await.unwrap();
    let session = list["session"].as_str().unwrap();
    let provider = StandIn {
        known: [session.to_owned()].into(),
        ..Default::default()
    };

    // Magic Context knows the migration, even though no app has opened this chat.
    let restored = path.with_extension("saved");
    std::fs::rename(&path, &restored).unwrap();
    assert_eq!(
        apps.chat_list(request.clone()).await.unwrap_err().code,
        "not_in_app"
    );
    for now in [1, KEEP_MS as u64 + 2] {
        apps.reconcile_app(App::Pi, Some(&provider), false, false, now)
            .await
            .unwrap();
    }
    assert!(f.marks().is_empty());
    assert!(provider.erased.lock().unwrap().is_empty());
    std::fs::rename(&restored, &path).unwrap();

    f.report(id).await;
    assert_eq!(
        apps.chat_list(request).await.unwrap_err().code,
        "not_in_app"
    );
    let page = json!({"list_id":list["list"]["id"],"offset":0,"limit":100});
    assert_eq!(
        apps.chat_list_page(page).await.unwrap_err().code,
        "harness_move_list_gone"
    );
}

#[tokio::test]
async fn personal_reported_deletion_erases_magic_context_without_waiting_for_the_daily_scan() {
    let f = Fixture::new();
    let id = super::super::session(&f.profile, "deleted");
    f.chat("unreported");
    f.report("deleted").await;
    let mc = StandIn::default();
    f.opened
        .apps
        .reconcile_app(App::Pi, Some(&mc), false, true, 1)
        .await
        .unwrap();
    assert_eq!(*mc.erased.lock().unwrap(), [id]);
    assert_eq!(mc.listings.load(std::sync::atomic::Ordering::Relaxed), 0);
    assert!(
        f.marks().is_empty(),
        "the reported-only pass never marks an unreported chat"
    );
}

#[tokio::test]
async fn personal_reported_deletion_stays_due_when_magic_context_is_unavailable() {
    let f = Fixture::new();
    let id = f.chat("deleted");
    f.report("deleted").await;
    f.opened
        .apps
        .reconcile_app(App::Pi, None, false, true, 1)
        .await
        .unwrap();
    assert_eq!(
        reports(&f.opened.apps.db, &f.profile).unwrap(),
        [id.clone()].into()
    );
    let mc = StandIn {
        known: [id.clone()].into(),
        ..Default::default()
    };
    f.opened
        .apps
        .reconcile_app(App::Pi, Some(&mc), false, false, 2)
        .await
        .unwrap();
    assert_eq!(*mc.erased.lock().unwrap(), [id]);
    assert!(f.marks().is_empty());

    f.chat("no-provider");
    f.report("no-provider").await;
    f.opened
        .apps
        .reconcile_app(App::Pi, None, true, true, 3)
        .await
        .unwrap();
    assert!(
        f.marks().is_empty(),
        "an uninstalled provider has nothing to retry"
    );
}

#[tokio::test]
async fn personal_reported_deletion_does_not_erase_a_chat_still_in_the_app_store() {
    let f = Fixture::new();
    let id = f.chat("present");
    f.put("present", 3);
    f.report("present").await;
    let mc = StandIn {
        known: [id].into(),
        ..Default::default()
    };
    f.opened
        .apps
        .reconcile_app(App::Pi, Some(&mc), false, true, 1)
        .await
        .unwrap();
    assert!(mc.erased.lock().unwrap().is_empty());
    assert!(f.marks().is_empty());
}

#[tokio::test]
async fn personal_reported_deletion_is_not_counted_as_a_suspected_store_replacement() {
    let f = Fixture::new();
    let id = f.chat("reported");
    f.report("reported").await;
    for i in 0..19 {
        f.chat(&format!("missing{i}"));
    }
    let mc = StandIn {
        known: [id.clone()].into(),
        ..Default::default()
    };
    assert_eq!(
        f.opened
            .apps
            .reconcile_app(App::Pi, Some(&mc), false, false, 1)
            .await
            .unwrap(),
        0
    );
    assert_eq!(*mc.erased.lock().unwrap(), [id]);
    assert_eq!(f.marks(), vec![1; 19]);
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.opened.high_water.close().unwrap();
    }
}

#[tokio::test]
async fn personal_deletion_marks_are_cleared_on_return_and_start_over_on_the_next_absence() {
    let f = Fixture::new();
    let id = f.chat("chat");
    assert_eq!(f.sweep(1).await, 0);
    assert_eq!(f.marks(), [1]);
    f.put("chat", 3);
    f.sweep(2).await;
    assert!(f.marks().is_empty());
    std::fs::remove_file(f.project.join("chat.jsonl")).unwrap();
    f.sweep(3).await;
    f.sweep(KEEP_MS as u64 + 2).await;
    assert_eq!(f.marks(), [3]);
    assert!(local(&f.opened.apps.db, &f.profile).unwrap().contains(&id));
    f.sweep(KEEP_MS as u64 + 3).await;
    let chat_exists = f
        .opened
        .apps
        .db
        .with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM personal_app_chat WHERE session=?1)",
                [&id],
                |row| row.get::<_, bool>(0),
            )
        })
        .unwrap();
    assert!(
        !chat_exists,
        "the chat must be erased only after 30 days of the new absence"
    );
}

#[tokio::test]
async fn personal_deletion_skips_a_replaced_unreadable_or_unknown_store() {
    let f = Fixture::new();
    for i in 0..39 {
        f.chat(&format!("chat{i}"));
        if i >= 20 {
            f.put(&format!("chat{i}"), 3);
        }
    }
    assert_eq!(
        f.sweep(1).await,
        1,
        "20 of 39 absences indicate a replacement"
    );
    assert!(f.marks().is_empty());
    f.put("chat0", 3);
    f.put("unknown", 4);
    assert_eq!(f.sweep(2).await, 0);
    assert!(
        f.marks().is_empty(),
        "an unknown journal makes absence inconclusive"
    );
    std::fs::remove_file(f.project.join("unknown.jsonl")).unwrap();
    let replaced = f.profile.store_path.with_extension("moved");
    std::fs::rename(&f.profile.store_path, &replaced).unwrap();
    std::fs::write(
        &f.profile.store_path,
        b"this cannot be read as a Pi session directory",
    )
    .unwrap();
    assert_eq!(f.sweep(3).await, 0);
    assert!(
        f.marks().is_empty(),
        "an unavailable store is not an empty store"
    );
}

#[test]
fn personal_deletion_provider_wire_records() {
    let recorded: Value = serde_json::from_str(include_str!("housekeeping-wire.json")).unwrap();
    assert_eq!(json!(bind("opencode2")), recorded["bind"]);
    assert_eq!(known_request("opencode2", None), recorded["known"][0]);
    assert_eq!(
        known_request("opencode2", Some("own-abc-ses_2")),
        recorded["known"][1]
    );
    assert_eq!(
        erase_request("opencode2", "own-abc-ses_1"),
        recorded["erase"]
    );
    let mut ids = BTreeSet::new();
    let first = json!({"result":{"schema":1,"sessions":["own-abc-ses_1","own-abc-ses_2"],"next":"own-abc-ses_2"}});
    let last = json!({"result":{"schema":1,"sessions":["own-abc-ses_3"],"next":null}});
    let after = known_page(&first, None, &mut ids).unwrap().unwrap();
    assert!(
        known_page(&first, Some(&after), &mut ids).is_none(),
        "never loop on a stale page"
    );
    assert_eq!(known_page(&last, Some(&after), &mut ids), Some(None));
    assert_eq!(ids.len(), 3);
    assert_eq!(native("a1f0:ses_0002", "abc"), None);
    assert_eq!(native("own-other-ses_0002", "abc"), None);
}

#[test]
fn personal_deletion_distinguishes_stopped_and_uninstalled_providers() {
    let mut mc = CatalogEntry::new(crate::personal::plan::MAGIC_CONTEXT, vec![], vec![]);
    mc.state = Some(subc_client_rs::CatalogState::Stopped);
    assert!(provider_status(&[mc], true) == ProviderStatus::Unavailable);
    assert!(provider_status(&[], false) == ProviderStatus::Unavailable);
    assert!(provider_status(&[], true) == ProviderStatus::Absent);
}
