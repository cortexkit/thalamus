//! The journal source against a made-up agent: its steps are texts, `~` in front of one that
//! is still being written and `-` in place of one whose content was taken away.
use super::*;
use crate::agent_data::receive::spool::{self, Records};
use crate::agent_streams::cursor::{Cursor, Cursors};
use crate::agent_streams::door::{Door, Transport};
use crate::agent_streams::frame::{Decoder, Frame};
use crate::agent_streams::producer::{Driver, Head, Heads, Hosts, Parts};
use crate::agent_streams::restore::{RestoreHeads, RestoreRequest, Restorer};
use crate::agent_streams::sources::{Program, Source};
use crate::agent_streams::stand_in::StandInDoor;
use crate::agent_streams::{ContainerNaming, Pacing};
use std::sync::Mutex;
use std::time::Duration;

const SCHEMA: &str = "
    CREATE TABLE steps(idx INTEGER PRIMARY KEY, status INTEGER, payload BLOB, note TEXT);
    CREATE INDEX steps_status ON steps(status);
    CREATE TABLE meta(id TEXT PRIMARY KEY, data BLOB);
    CREATE TABLE sizes(idx INTEGER PRIMARY KEY, share REAL, count NUMERIC DEFAULT 7);
    PRAGMA user_version=3;";

const NATIVE: &str = "11111111-2222-4333-8444-555555555555";

type Look = Box<dyn FnMut(i64) + Send>;

/// The agent's host: where its chats are, and what was saved of their steps.
struct Agent {
    root: PathBuf,
    saved: Mutex<BTreeMap<i64, Vec<u8>>>,
    start: Mutex<Option<String>>,
    layouts: Vec<String>,
    runs: Mutex<bool>,
    /// Send every row whole, as builds before [`JournalRules::shorten`] did.
    whole: Mutex<bool>,
    /// Called with each step a pass looks at.
    looked: Mutex<Option<Look>>,
    taken: Mutex<Vec<Map<String, Json>>>,
    /// The name of the chat's folder, where it isn't `chat`.
    home: Option<String>,
}

impl Agent {
    fn new(root: &Path) -> Arc<Self> {
        Arc::new(Self {
            root: root.canonicalize().unwrap().join("chats"),
            saved: Mutex::default(),
            start: Mutex::new(Some("start text".into())),
            layouts: vec!["layout".into()],
            runs: Mutex::default(),
            whole: Mutex::default(),
            looked: Mutex::default(),
            taken: Mutex::default(),
            home: None,
        })
    }

    fn place(&self) -> PathBuf {
        self.root.join(self.home.as_deref().unwrap_or("chat"))
    }

    fn db(&self) -> PathBuf {
        self.place().join("journal.db")
    }

    fn source(&self) -> Source {
        Source::Journal {
            file: self.db(),
            native: NATIVE.into(),
            program: Program {
                executable: PathBuf::new(),
                version: "1".into(),
                sha256: "a".into(),
            },
        }
    }

    /// A chat with steps `0..steps`, open as the agent has it.
    fn chat(&self, steps: i64) -> Connection {
        std::fs::create_dir_all(self.place()).unwrap();
        let db = Connection::open(self.db()).unwrap();
        db.execute_batch("PRAGMA journal_mode=WAL;").unwrap();
        db.execute_batch(SCHEMA).unwrap();
        for idx in 0..steps {
            put(&db, idx, &format!("step {idx}"));
        }
        db.execute("INSERT INTO meta VALUES ('main', x'00ff')", [])
            .unwrap();
        db.execute(
            "INSERT INTO sizes VALUES (4, 1.0, NULL), (5, 0.1, 9007199254740993)",
            [],
        )
        .unwrap();
        db
    }
}

fn put(db: &Connection, idx: i64, text: &str) {
    db.execute(
        "INSERT OR REPLACE INTO steps VALUES (?1, 3, ?2, 'ünï \"q\"')",
        (idx, text.as_bytes()),
    )
    .unwrap();
}

struct Rules(Arc<Agent>);

impl JournalRules for Rules {
    fn steps(&self) -> &str {
        "steps"
    }

    fn facts(&self) -> Result<Map<String, Json>, NoFacts> {
        let start = self
            .0
            .start
            .lock()
            .unwrap()
            .clone()
            .ok_or(NoFacts::Missing {
                code: "test_start_text_missing",
                message: "gone".into(),
            })?;
        Ok([
            (CONVERSATION.to_owned(), json!(NATIVE)),
            ("start".into(), json!(start)),
            ("layouts".into(), json!(self.0.layouts)),
        ]
        .into_iter()
        .collect())
    }

    fn stand(&self, row: &mut Row) -> std::io::Result<Stand> {
        let Key::Number(idx) = row.key else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "not a number",
            ));
        };
        if let Some(looked) = self.0.looked.lock().unwrap().as_mut() {
            looked(idx);
        }
        let Some(Column::Blob(payload)) = row.get("payload") else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "no payload",
            ));
        };
        match payload.first() {
            Some(b'!') => Err(std::io::Error::other("the saved steps are busy")),
            Some(b'~') => Ok(Stand::Open),
            Some(b'-') => match self.0.saved.lock().unwrap().get(&idx) {
                Some(saved) => {
                    row.set("payload", Column::Blob(saved.clone()));
                    row.set("status", Column::Integer(3));
                    Ok(Stand::Finished)
                }
                None => Ok(Stand::Emptied),
            },
            _ => Ok(Stand::Finished),
        }
    }

    fn shorten(&self, table: &str, row: &Row) -> Option<Row> {
        let whole = *self.0.whole.lock().unwrap();
        if table != "requests" || whole || row.get("messages") == Some(&Column::Null) {
            return None;
        }
        let mut row = row.clone();
        row.set("messages", Column::Null);
        Some(row)
    }

    fn files(&self, row: &Row) -> std::io::Result<Vec<StepFile>> {
        let path = self.0.place().join(format!("files/{}", row.key));
        Ok(path
            .exists()
            .then(|| StepFile {
                name: format!("files/{}", row.key),
                path,
                mime: "image/png".into(),
            })
            .into_iter()
            .collect())
    }
}

#[tokio::test]
async fn journal_backup_retries_when_saved_steps_are_busy() {
    let rig = rig();
    let db = rig.agent.chat(1);
    put(&db, 0, "! temporarily unreadable");
    let mut driver = rig.driver();
    driver.settle().await;
    assert_eq!(driver.stopped(REF), None);
    assert!(rig.door.stream(REF).1.is_empty());
    put(&db, 0, "finished step");
    driver.settle().await;
    assert!(rig.streamed(0).is_some());
}

#[async_trait::async_trait]
impl ChatFolders for Agent {
    fn root(&self) -> &Path {
        &self.root
    }
    fn folder(&self, file: &Path) -> Option<PathBuf> {
        file.parent().map(Path::to_owned)
    }
    fn journal(&self, folder: &Path, _native: &str) -> Result<PathBuf, String> {
        Ok(folder.join("journal.db"))
    }
    fn file(&self, folder: &Path, _native: &str, name: &str) -> Option<PathBuf> {
        Some(folder.join(name))
    }
    fn steps(&self) -> &'static str {
        "steps"
    }
    fn step(&self, _native: &str, mid: &str) -> Option<Key> {
        mid.parse().ok().map(Key::Number)
    }
    fn idle(&self, _folder: &Path) -> Result<(), String> {
        match *self.runs.lock().unwrap() {
            true => Err("the agent runs".into()),
            false => Ok(()),
        }
    }
    fn source(
        &self,
        folder: &Path,
        native: &str,
        _facts: &Map<String, Json>,
    ) -> Result<Source, String> {
        let Source::Journal { program, .. } = self.source() else {
            unreachable!()
        };
        Ok(Source::Journal {
            file: folder.join("journal.db"),
            native: native.into(),
            program,
        })
    }
    fn take_facts(
        &self,
        folder: &Path,
        _place: &Path,
        _native: &str,
        facts: &Map<String, Json>,
    ) -> Result<(), String> {
        std::fs::write(folder.join("start"), facts["start"].as_str().unwrap()).unwrap();
        self.taken.lock().unwrap().push(facts.clone());
        Ok(())
    }
    fn rules(&self, _source: &Source) -> Result<Arc<dyn JournalRules>, String> {
        Err("the test gives the rules itself".into())
    }
    async fn version(&self) -> Result<Option<String>, String> {
        Ok(Some("1.6.1".into()))
    }
}

/// [`Agent`] as the module gives it out, with the rules that need a handle to it.
struct Shared(Arc<Agent>);

#[async_trait::async_trait]
impl ChatFolders for Shared {
    fn root(&self) -> &Path {
        self.0.root()
    }
    fn folder(&self, file: &Path) -> Option<PathBuf> {
        self.0.folder(file)
    }
    fn journal(&self, folder: &Path, native: &str) -> Result<PathBuf, String> {
        self.0.journal(folder, native)
    }
    fn file(&self, folder: &Path, native: &str, name: &str) -> Option<PathBuf> {
        ChatFolders::file(self.0.as_ref(), folder, native, name)
    }
    fn steps(&self) -> &'static str {
        "steps"
    }
    fn step(&self, native: &str, mid: &str) -> Option<Key> {
        self.0.step(native, mid)
    }
    fn idle(&self, folder: &Path) -> Result<(), String> {
        self.0.idle(folder)
    }
    fn source(
        &self,
        folder: &Path,
        native: &str,
        facts: &Map<String, Json>,
    ) -> Result<Source, String> {
        ChatFolders::source(self.0.as_ref(), folder, native, facts)
    }
    fn take_facts(
        &self,
        folder: &Path,
        place: &Path,
        native: &str,
        facts: &Map<String, Json>,
    ) -> Result<(), String> {
        self.0.take_facts(folder, place, native, facts)
    }
    fn rules(&self, _source: &Source) -> Result<Arc<dyn JournalRules>, String> {
        Ok(Arc::new(Rules(self.0.clone())))
    }
    async fn version(&self) -> Result<Option<String>, String> {
        self.0.version().await
    }
}

struct One(Head);

#[async_trait::async_trait]
impl Heads for One {
    async fn heads(&self) -> Result<Vec<Head>, crate::Error> {
        Ok(vec![self.0.clone()])
    }
}

impl RestoreHeads for One {
    fn head(&self, session_ref: &str) -> Option<Head> {
        (session_ref == self.0.session_ref).then(|| self.0.clone())
    }
}

struct WithJournals(Arc<Agent>);

#[async_trait::async_trait]
impl Hosts for WithJournals {
    async fn session_info(&self, _server: &str, _native: &str) -> Result<Option<Vec<u8>>, String> {
        Ok(None)
    }
    async fn version(&self, _head: &Head) -> Option<String> {
        Some("1".into())
    }
    fn journals(&self) -> Option<Arc<dyn ChatFolders>> {
        Some(Arc::new(Shared(self.0.clone())))
    }
}

const REF: &str = "0123456789abcdef0123456789abcdef";

struct Rig {
    dir: tempfile::TempDir,
    store: Arc<cortexkit_store::SqliteStore>,
    _ledger: crate::management::SharedLedger,
    door: Arc<StandInDoor>,
    agent: Arc<Agent>,
    heads: Arc<One>,
}

fn rig() -> Rig {
    rig_with(|_| {})
}

fn rig_with(change: impl FnOnce(&mut Agent)) -> Rig {
    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let mut agent = Agent::new(dir.path());
    change(Arc::get_mut(&mut agent).unwrap());
    Rig {
        store,
        _ledger: ledger,
        door: Arc::new(StandInDoor::uploading()),
        heads: Arc::new(One(Head {
            session_ref: REF.into(),
            harness: "made-up".into(),
            native: NATIVE.into(),
            source: agent.source(),
            project_root: dir.path().display().to_string(),
            last_activity: 1,
        })),
        agent,
        dir,
    }
}

impl Rig {
    fn driver(&self) -> Driver {
        self.driver_at(self.door.clone(), Pacing::default())
    }

    fn driver_at(&self, door: Arc<dyn Transport>, pacing: Pacing) -> Driver {
        Driver::new(Parts {
            store: self.store.clone(),
            door,
            heads: self.heads.clone(),
            hosts: Arc::new(WithJournals(self.agent.clone())),
            pacing: Pacing {
                backoff_start: Duration::ZERO,
                backoff_max: Duration::ZERO,
                poll: Duration::ZERO,
                sweep: Duration::ZERO,
                ..pacing
            },
            restored: false,
            naming: ContainerNaming::SessionRef,
            stops: Arc::new(|_| {}),
        })
        .unwrap()
    }

    fn cursors(&self) -> Cursors {
        Cursors::for_naming(self.store.clone(), ContainerNaming::SessionRef).unwrap()
    }

    fn cursor(&self) -> Cursor {
        self.cursors().load(REF).unwrap().unwrap()
    }

    fn frames(&self) -> Vec<Frame> {
        let (floor, bytes) = self.door.stream(REF);
        let mut decoder = Decoder::new(floor);
        let frames = decoder.feed(&bytes).unwrap();
        decoder.finish().unwrap();
        frames
    }

    /// The stream's records and files as a rebuild takes them.
    fn replay(&self) -> (Vec<u8>, spool::RecordSpool) {
        let mut records = Records::create(&self.dir.path().canonicalize().unwrap()).unwrap();
        let mut info = None;
        for frame in self.frames() {
            write::take(&mut records, &mut info, frame).unwrap();
        }
        records.index_payloads().unwrap();
        (info.unwrap(), records.finish().unwrap())
    }

    /// What the stream holds of step `idx`.
    fn streamed(&self, idx: i64) -> Option<Json> {
        let (_, records) = self.replay();
        let mut found = None;
        spool::lock(&records)
            .visit(&mut 0, usize::MAX, |payload| {
                let row: Json = serde_json::from_slice(payload).unwrap();
                if row["id"] == format!("steps/{idx}") {
                    found = Some(row["row"].clone());
                }
                Ok(())
            })
            .unwrap();
        found
    }

    async fn restore(&self, dry_run: bool) -> Json {
        let restorer = Restorer {
            door: Door::new(self.door.clone() as Arc<dyn Transport>),
            cursors: Arc::new(Cursors::open(self.store.clone()).unwrap()),
            move_cursors: None,
            heads: self.heads.clone(),
            opencode2: None,
            journals: Some(Arc::new(Shared(self.agent.clone()))),
            residence: Default::default(),
        }
        .with_move_cursors(self.store.clone())
        .unwrap();
        let answer = restorer
            .run(RestoreRequest {
                dry_run,
                sessions: None,
            })
            .await
            .unwrap();
        answer["sessions"][0].clone()
    }
}

fn text(row: &Json) -> String {
    String::from_utf8(
        STANDARD
            .decode(row["payload"]["b64"].as_str().unwrap())
            .unwrap(),
    )
    .unwrap()
}

/// Everything a database declares and holds, as SQL literals.
fn dump(file: &Path) -> Vec<String> {
    let db = Connection::open(file).unwrap();
    let schema = schema(&db).unwrap();
    let mut all = Facts::new(&schema, Map::new()).statements;
    all.push(format!("version {}", schema.user_version));
    for table in &schema.tables {
        let columns: Vec<String> = table
            .columns
            .iter()
            .map(|name| format!("quote({0}) || typeof({0})", quoted(name)))
            .collect();
        let mut query = db
            .prepare(&format!(
                "SELECT {} FROM {} ORDER BY {}",
                columns.join("||','||"),
                quoted(&table.name),
                quoted(&table.key)
            ))
            .unwrap();
        let rows = query.query_map([], |row| row.get::<_, String>(0)).unwrap();
        all.extend(rows.map(|row| format!("{}: {}", table.name, row.unwrap())));
    }
    all
}

/// A chat with a table and a column this code has never heard of comes back whole after its
/// folder is lost, with the text it started with and the picture beside its step.
#[tokio::test]
async fn a_lost_chat_is_rebuilt_with_tables_and_columns_nobody_knows() {
    let rig = rig();
    let db = rig.agent.chat(3);
    db.execute_batch(
        "CREATE TABLE \"new table\"(\"a key\" TEXT PRIMARY KEY, \"x\"\"y\" BLOB) WITHOUT ROWID;
         INSERT INTO \"new table\" VALUES ('5', x'01'), ('a/b', NULL);
         ALTER TABLE steps ADD COLUMN later TEXT DEFAULT 'since';",
    )
    .unwrap();
    std::fs::create_dir(rig.agent.place().join("files")).unwrap();
    std::fs::write(rig.agent.place().join("files/1"), b"picture").unwrap();
    drop(db);
    rig.driver().settle().await;
    let kinds: Vec<Kind> = rig.frames().iter().map(|frame| frame.kind).collect();
    assert_eq!(kinds[..2], [Kind::Header, Kind::SessionInfo]);
    let blob = kinds.iter().position(|kind| *kind == Kind::Blob).unwrap();
    assert_eq!(
        blob, 3,
        "the picture goes right before the step that names it"
    );
    let before = dump(&rig.agent.db());
    assert_eq!(rig.restore(false).await["action"], "present");

    std::fs::remove_dir_all(rig.agent.place()).unwrap();
    assert_eq!(rig.restore(true).await["action"], "rebuild");
    assert!(!rig.agent.place().exists());
    assert_eq!(rig.restore(false).await["action"], "rebuilt");
    assert_eq!(dump(&rig.agent.db()), before);
    let place = rig.agent.place();
    assert_eq!(std::fs::read(place.join("files/1")).unwrap(), b"picture");
    assert_eq!(std::fs::read(place.join("start")).unwrap(), b"start text");
    assert_eq!(rig.restore(false).await["action"], "present");
    let left: Vec<_> = std::fs::read_dir(&rig.agent.root)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(left, ["chat"], "the restore left something behind");

    // The producer finds nothing new in the rebuilt chat.
    let frames = rig.frames().len();
    rig.driver().settle().await;
    assert_eq!(rig.frames().len(), frames);
}

#[tokio::test]
async fn an_emptied_step_goes_out_whole_and_emptying_a_streamed_one_sends_nothing() {
    let rig = rig();
    let db = rig.agent.chat(3);
    rig.agent
        .saved
        .lock()
        .unwrap()
        .insert(0, b"step 0".to_vec());
    let empty = |idx: i64| {
        db.execute("UPDATE steps SET payload='-', status=5 WHERE idx=?1", [idx])
            .unwrap();
        db.execute(
            "UPDATE steps SET payload=CAST(payload AS BLOB) WHERE idx=?1",
            [idx],
        )
        .unwrap();
    };
    // Emptied before the first pass: one was saved, of the other nothing is left.
    empty(0);
    empty(1);
    rig.driver().settle().await;
    assert_eq!(text(&rig.streamed(0).unwrap()), "step 0");
    assert_eq!(rig.streamed(0).unwrap()["status"], 3);
    assert_eq!(text(&rig.streamed(1).unwrap()), "-");

    // Emptied after it was streamed: nothing goes out, saved or not.
    let frames = rig.frames().len();
    empty(2);
    rig.driver().settle().await;
    assert_eq!(rig.frames().len(), frames);
    rig.agent
        .saved
        .lock()
        .unwrap()
        .insert(2, b"step 2".to_vec());
    rig.driver().settle().await;
    assert_eq!(rig.frames().len(), frames);
    assert_eq!(text(&rig.streamed(2).unwrap()), "step 2");
}

/// An agent that keeps the whole request in its newest row costs the stream one short row for
/// each request, and nothing when it shortens the row itself.
#[tokio::test]
async fn a_request_that_only_the_newest_row_holds_never_goes_out() {
    let rig = rig();
    let db = rig.agent.chat(3);
    db.execute_batch("CREATE TABLE requests(idx INTEGER PRIMARY KEY, messages BLOB, used INTEGER)")
        .unwrap();
    let mut driver = rig.driver();
    driver.settle().await;
    let before = rig.door.stream(REF).1.len();
    for idx in 0..5 {
        db.execute("UPDATE requests SET messages=NULL", []).unwrap();
        db.execute(
            "INSERT INTO requests VALUES (?1, zeroblob(1000000), ?1)",
            [idx],
        )
        .unwrap();
        driver.settle().await;
    }
    let sent = rig.frames().len();
    let bytes = rig.door.stream(REF).1.len() - before;
    assert!(bytes < 10_000, "five requests took {bytes} bytes");
    db.execute("UPDATE requests SET messages=NULL", []).unwrap();
    driver.settle().await;
    assert_eq!(
        rig.frames().len(),
        sent,
        "the agent's own short row went out"
    );

    // What the row says beside the request comes back.
    drop(db);
    std::fs::remove_dir_all(rig.agent.place()).unwrap();
    assert_eq!(rig.restore(false).await["action"], "rebuilt");
    let used: Vec<i64> = Connection::open(rig.agent.db())
        .unwrap()
        .prepare("SELECT used FROM requests ORDER BY idx")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(used, [0, 1, 2, 3, 4]);
}

/// An undo cuts rows at the end; the same numbers written anew replace them.
#[tokio::test]
async fn an_undo_removes_its_rows_and_the_same_numbers_written_anew_replace_them() {
    let rig = rig();
    let db = rig.agent.chat(200);
    let mut driver = rig.driver();
    driver.settle().await;
    db.execute("DELETE FROM steps WHERE idx>=120", []).unwrap();
    db.execute("DELETE FROM sizes", []).unwrap();
    driver.settle().await;
    let (_, records) = rig.replay();
    assert_eq!(spool::lock(&records).count().unwrap(), 121);
    assert!(rig.streamed(119).is_some());
    assert!(rig.streamed(120).is_none());

    for idx in 118..125 {
        put(&db, idx, &format!("anew {idx}"));
    }
    driver.settle().await;
    assert_eq!(text(&rig.streamed(118).unwrap()), "anew 118");
    assert_eq!(text(&rig.streamed(124).unwrap()), "anew 124");
    let Position::Journal { keys, count, .. } = rig.cursor().position else {
        panic!("a journal has a journal position");
    };
    assert_eq!(keys["steps"], Key::Number(124));
    assert!(!keys.contains_key("sizes"));
    assert_eq!(count, 126);

    // An undo so long that the newest rows alone don't show it, found at the run's end.
    for idx in 10..125 {
        put(&db, idx, &format!("third {idx}"));
    }
    driver.settle().await;
    assert_eq!(text(&rig.streamed(20).unwrap()), "step 20");
    crate::agent_streams::note(&rig.store, REF, crate::agent_streams::Change::RunEnded);
    driver.settle().await;
    assert_eq!(text(&rig.streamed(20).unwrap()), "third 20");
}

/// The first unfinished step ends the steps of a pass; the other tables don't wait for it.
#[tokio::test]
async fn a_pass_ends_before_the_first_unfinished_step() {
    let rig = rig();
    let db = rig.agent.chat(5);
    put(&db, 3, "~half");
    let mut driver = rig.driver();
    driver.settle().await;
    assert!(rig.streamed(2).is_some());
    assert!(rig.streamed(3).is_none() && rig.streamed(4).is_none());
    let (_, records) = rig.replay();
    assert_eq!(spool::lock(&records).count().unwrap(), 6);
    put(&db, 3, "whole");
    driver.settle().await;
    assert_eq!(text(&rig.streamed(3).unwrap()), "whole");
    assert!(rig.streamed(4).is_some());
    // A streamed step that is being written again is gone until it is finished.
    put(&db, 4, "~again");
    driver.settle().await;
    assert!(rig.streamed(4).is_none());
}

/// Every file of a table is replaced when its step is written anew with another picture, and
/// the stream takes the earlier picture back when the step does.
#[tokio::test]
async fn a_step_written_anew_brings_its_own_picture() {
    let rig = rig();
    let db = rig.agent.chat(2);
    let picture = rig.agent.place().join("files/1");
    std::fs::create_dir(picture.parent().unwrap()).unwrap();
    let mut driver = rig.driver();
    for name in ["first", "second", "first"] {
        std::fs::write(&picture, name).unwrap();
        put(&db, 1, name);
        driver.settle().await;
        let (_, records) = rig.replay();
        assert_eq!(
            spool::lock(&records).file("files/1").unwrap(),
            name.as_bytes()
        );
    }
}

/// A long chat costs a pass with one new step no more than a short one: a page of rows, not
/// the chat.
#[tokio::test]
async fn a_pass_with_one_new_step_reads_a_page_of_a_chat_of_100_000_steps() {
    let rig = rig();
    let mut db = rig.agent.chat(0);
    let tx = db.transaction().unwrap();
    for idx in 0..100_000 {
        put(&tx, idx, &"x".repeat(200));
    }
    tx.commit().unwrap();
    let mut driver = rig.driver();
    driver.settle().await;
    let looked = Arc::new(Mutex::new(0));
    *rig.agent.looked.lock().unwrap() = Some(Box::new({
        let looked = looked.clone();
        move |_| *looked.lock().unwrap() += 1
    }));
    put(&db, 100_000, "new");
    LARGEST_PAGE.with(|page| page.set(0));
    let cursors = rig.cursors();
    let produced = produce(Input {
        file: &rig.agent.db(),
        rules: &Rules(rig.agent.clone()),
        position: &rig.cursor().position,
        held: &Streamed {
            cursors: &cursors,
            session_ref: REF,
        },
        full_scan: false,
        scan: None,
        check_removals: false,
        missing_file: crate::agent_streams::files::MissingFile::Allow,
        budget: 8 * 1024 * 1024,
        partial: None,
    })
    .unwrap();
    assert!(produced.caught_up);
    assert_eq!(produced.frames.len(), 1);
    let looked = *looked.lock().unwrap();
    assert!(
        looked <= RECENT_ROWS + 1,
        "the pass looked at {looked} steps"
    );
    assert!(
        cursors
            .digest_rows_read
            .load(std::sync::atomic::Ordering::Relaxed)
            < 200
    );
    LARGEST_PAGE.with(|page| assert!(page.get() < 64 * 1024, "{} bytes", page.get()));

    // A whole comparison reads everything, and never holds more than a page of it.
    LARGEST_PAGE.with(|page| page.set(0));
    let produced = produce(Input {
        file: &rig.agent.db(),
        rules: &Rules(rig.agent.clone()),
        position: &rig.cursor().position,
        held: &Streamed {
            cursors: &cursors,
            session_ref: REF,
        },
        full_scan: true,
        scan: None,
        check_removals: true,
        missing_file: crate::agent_streams::files::MissingFile::Allow,
        budget: 8 * 1024 * 1024,
        partial: None,
    })
    .unwrap();
    assert_eq!(produced.frames.len(), 1);
    LARGEST_PAGE.with(|page| assert!(page.get() < 256 * 1024, "{} bytes", page.get()));
}

/// The pass takes no lock that a writer waits for: the agent writes its journal in the
/// middle of one, without waiting at all.
#[tokio::test]
async fn the_agent_writes_its_journal_while_a_pass_reads_it() {
    let rig = rig();
    let db = rig.agent.chat(300);
    db.busy_timeout(Duration::ZERO).unwrap();
    let wrote = Arc::new(Mutex::new(0));
    *rig.agent.looked.lock().unwrap() = Some(Box::new({
        let wrote = wrote.clone();
        move |idx| {
            if idx < 300 && idx % 50 == 0 {
                put(&db, 1000 + idx, "during the pass");
                *wrote.lock().unwrap() += 1;
            }
        }
    }));
    rig.driver().round().await;
    assert!(*wrote.lock().unwrap() >= 6);
}

/// A shape that a rebuild would get wrong stops the stream by name.
#[tokio::test]
async fn a_table_without_a_key_of_its_own_stops_the_stream_by_name() {
    for table in [
        "CREATE TABLE bare(a TEXT)",
        "CREATE TABLE paired(a INTEGER, b INTEGER, PRIMARY KEY(a, b))",
    ] {
        let rig = rig();
        rig.agent.chat(1).execute_batch(table).unwrap();
        let mut driver = rig.driver();
        driver.settle().await;
        assert_eq!(driver.stopped(REF).unwrap().0, UNSUPPORTED, "{table}");
    }
}

/// Without the text the chat started with, a rebuilt chat would send another one and nothing
/// would say so.
#[tokio::test]
async fn a_chat_without_its_start_text_stops_the_stream_by_name() {
    let rig = rig();
    let _db = rig.agent.chat(1);
    *rig.agent.start.lock().unwrap() = None;
    let mut driver = rig.driver();
    driver.settle().await;
    assert_eq!(driver.stopped(REF).unwrap().0, "test_start_text_missing");
}

/// A folder that is there is never written into: it is set aside under a name that says so,
/// and stays.
#[tokio::test]
async fn a_damaged_chat_is_set_aside_and_a_whole_one_is_left_alone() {
    let rig = rig();
    drop(rig.agent.chat(4));
    rig.driver().settle().await;
    let before = dump(&rig.agent.db());
    let short = |steps: i64| {
        Connection::open(rig.agent.db())
            .unwrap()
            .execute("DELETE FROM steps WHERE idx>=?1", [steps])
            .unwrap();
    };
    // Fewer steps than the stream, then no database at all.
    for (n, damage) in [
        Box::new(|| short(2)) as Box<dyn Fn()>,
        Box::new(|| std::fs::write(rig.agent.db(), "no database at all").unwrap()),
    ]
    .iter()
    .enumerate()
    {
        damage();
        std::fs::write(rig.agent.place().join("own"), format!("{n}")).unwrap();
        *rig.agent.runs.lock().unwrap() = true;
        let refused = rig.restore(false).await;
        assert_eq!(refused["refused"]["code"], "agent_stream_chat_runs");
        assert!(rig.agent.place().join("own").exists());
        *rig.agent.runs.lock().unwrap() = false;
        assert_eq!(rig.restore(false).await["action"], "rebuilt");
        assert_eq!(dump(&rig.agent.db()), before);
        assert!(!rig.agent.place().join("own").exists());
        let aside = set_aside(&rig.agent.place());
        assert_eq!(aside.len(), n + 1);
        assert_eq!(
            rig.restore(true).await["set_aside"]
                .as_array()
                .unwrap()
                .len(),
            n + 1
        );
    }
    let mut kept: Vec<String> = set_aside(&rig.agent.place())
        .iter()
        .map(|folder| std::fs::read_to_string(folder.join("own")).unwrap())
        .collect();
    kept.sort();
    assert_eq!(kept, ["0", "1"]);
    // One that went on since the last pass is whole.
    put(&Connection::open(rig.agent.db()).unwrap(), 4, "more");
    assert_eq!(rig.restore(false).await["action"], "present");
}

/// A restore cut short between its two renames leaves the chat missing. The next one says
/// where the earlier copy is, and builds the chat.
#[tokio::test]
async fn a_restore_cut_between_its_renames_is_finished_by_the_next() {
    let rig = rig();
    drop(rig.agent.chat(4));
    rig.driver().settle().await;
    let before = dump(&rig.agent.db());
    let aside = rig.agent.root.join("chat.set-aside-20260101T000000Z");
    std::fs::rename(rig.agent.place(), &aside).unwrap();
    let building = rig.agent.root.join(format!(".building-{NATIVE}"));
    std::fs::create_dir(&building).unwrap();
    std::fs::write(building.join("journal.db"), "half a chat").unwrap();
    let found = rig.restore(true).await;
    assert_eq!(found["action"], "rebuild");
    assert_eq!(found["set_aside"], json!([aside]));
    assert_eq!(rig.restore(false).await["action"], "rebuilt");
    assert_eq!(dump(&rig.agent.db()), before);
    assert!(aside.join("journal.db").exists());
    assert!(!building.exists());
}

/// `session_info` with a long plan text and several layouts is larger than one admit. It goes
/// out over several, comes back whole, and stays far below what a receiver takes in one
/// frame.
#[tokio::test]
async fn a_long_start_text_and_three_layouts_fit_into_session_info() {
    let start = "Plan \"text\"\n".repeat(25_600);
    let layout = "{\"messages\":{\"a\\\\b\":1}}".repeat(100_000);
    let rig = rig_with(|agent| {
        *agent.start.get_mut().unwrap() = Some(start.clone());
        agent.layouts = vec![layout.clone(); 3];
    });
    assert!(start.len() >= 300 * 1024 && layout.len() > 2 * 1024 * 1024);
    drop(rig.agent.chat(1));
    rig.driver().settle().await;
    let info = rig
        .frames()
        .into_iter()
        .find(|frame| frame.kind == Kind::SessionInfo)
        .unwrap();
    assert!(info.payload.len() > crate::agent_streams::door::PAYLOAD_CAP);
    assert!(info.payload.len() < crate::agent_data::bounded::ITEM_BYTES / 8);
    std::fs::remove_dir_all(rig.agent.place()).unwrap();
    assert_eq!(rig.restore(false).await["action"], "rebuilt");
    let taken = rig.agent.taken.lock().unwrap();
    assert_eq!(taken[0]["start"], start.as_str());
    assert_eq!(taken[0]["layouts"], json!(vec![layout; 3]));
}

/// A frame that Engram took only a part of goes on from the same row after a restart, also
/// when other frames would come before it by then.
#[tokio::test]
async fn a_frame_cut_by_a_restart_goes_on_with_the_same_bytes() {
    let rig = rig();
    let db = rig.agent.chat(2);
    let mut driver = rig.driver();
    driver.settle().await;
    let large = "large".repeat(700_000);
    put(&db, 2, &large);
    drop(driver);
    let cut = Arc::new(OneMoreAdmit(rig.door.clone(), Mutex::new(1)));
    rig.driver_at(cut, Pacing::default()).round().await;
    let partial = rig.cursor();
    assert!(partial.partial.is_some(), "the frame wasn't cut");
    // The host's facts changed meanwhile, and so did an earlier row.
    *rig.agent.start.lock().unwrap() = Some("another".into());
    put(&db, 0, "changed");
    let mut driver = rig.driver();
    driver.settle().await;
    assert_eq!(driver.stopped(REF), None);
    assert_eq!(text(&rig.streamed(2).unwrap()), large);
    assert_eq!(text(&rig.streamed(0).unwrap()), "changed");
}

/// An update can come while the build before it sends a request whole. The stream has the start
/// of that frame, so the new build finishes it. It doesn't send the row again, and a chat that
/// arrives with such a row is the stream's.
#[tokio::test]
async fn a_whole_request_that_an_older_build_began_is_finished() {
    let rig = rig();
    let db = rig.agent.chat(2);
    db.execute_batch("CREATE TABLE requests(idx INTEGER PRIMARY KEY, messages BLOB, used INTEGER)")
        .unwrap();
    rig.driver().settle().await;
    *rig.agent.whole.lock().unwrap() = true;
    db.execute("INSERT INTO requests VALUES (0, zeroblob(3000000), 7)", [])
        .unwrap();
    let cut = Arc::new(OneMoreAdmit(rig.door.clone(), Mutex::new(1)));
    rig.driver_at(cut, Pacing::default()).round().await;
    assert!(rig.cursor().partial.is_some(), "the frame wasn't cut");

    *rig.agent.whole.lock().unwrap() = false;
    let mut driver = rig.driver();
    driver.settle().await;
    assert_eq!(driver.stopped(REF), None);
    assert!(rig.cursor().partial.is_none());
    let frames = rig.frames();
    let last: Json = serde_json::from_slice(&frames.last().unwrap().payload).unwrap();
    assert!(last["row"]["messages"]["b64"].is_string());
    assert_eq!(last["row"]["used"], 7);
    let (_, records) = rig.replay();
    let host = Shared(rig.agent.clone());
    write::matches(&host, &rig.agent.source(), &records)
        .map_err(|why| why.message)
        .unwrap();
}

/// A door that takes so many more admits and then can't be reached.
struct OneMoreAdmit(Arc<StandInDoor>, Mutex<usize>);

#[async_trait::async_trait]
impl Transport for OneMoreAdmit {
    async fn call(
        &self,
        method: &str,
        params: Json,
    ) -> Result<Json, crate::agent_streams::door::DoorError> {
        if method == "session.admit" {
            let mut left = self.1.lock().unwrap();
            if *left == 0 {
                return Err(crate::agent_streams::door::DoorError::new(
                    "unavailable",
                    "the test cut the connection",
                ));
            }
            *left -= 1;
        }
        self.0.call(method, params).await
    }
}

/// The stream's rows as builds before the journal source read them: they know two kinds of
/// position and refuse any other. A row they refuse would fail `agent_streams.restore` for
/// every session.
#[tokio::test]
async fn an_older_build_reads_the_stream_rows_beside_a_journal() {
    #[derive(serde::Deserialize)]
    #[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
    #[allow(dead_code)]
    enum OldPosition {
        Records {
            seq: i64,
            time_updated: i64,
            count: u64,
            info: Option<String>,
            since_snapshot: u64,
            #[serde(default)]
            blobs: std::collections::BTreeSet<String>,
        },
        File {
            offset: u64,
            prefix: String,
            window: String,
        },
    }
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    #[allow(dead_code)]
    struct OldUnconfirmed {
        end: u64,
        hash: String,
        position: OldPosition,
    }
    let rig = rig();
    let db = rig.agent.chat(3);
    let mut driver = rig.driver();
    driver.settle().await;
    put(&db, 3, "more");
    driver.settle().await;
    let read = |column: &str| -> Vec<String> {
        rig.store
            .with_read(|conn| {
                conn.prepare(&format!("SELECT {column} FROM harness_runner_move_stream"))?
                    .query_map([], |row| row.get(0))?
                    .collect()
            })
            .unwrap()
    };
    let positions = read("position");
    assert_eq!(positions.len(), 1);
    for position in positions {
        serde_json::from_str::<OldPosition>(&position).unwrap();
    }
    for unconfirmed in read("unconfirmed") {
        assert!(!serde_json::from_str::<Vec<OldUnconfirmed>>(&unconfirmed)
            .unwrap()
            .is_empty());
    }
    // This build reads the position back from its own table, at every end.
    let cursor = rig.cursor();
    assert!(
        matches!(&cursor.position, Position::Journal { keys, count: 7, .. }
        if keys["steps"] == Key::Number(3))
    );
    assert!(cursor
        .unconfirmed
        .iter()
        .all(|entry| matches!(entry.position, Position::Journal { .. })));
    assert_eq!(rig.cursors().all().unwrap(), [cursor]);
}

/// Engram lost bytes it hadn't uploaded: the producer goes back to an end both hold and
/// sends the rest again.
#[tokio::test]
async fn rows_after_a_lost_tail_are_sent_again() {
    let mut rig = rig();
    rig.door = Arc::new(StandInDoor::new());
    let db = rig.agent.chat(3);
    let mut driver = rig.driver();
    driver.settle().await;
    rig.door.upload(REF, None);
    driver.settle().await;
    put(&db, 3, "lost");
    put(&db, 0, "edited");
    driver.settle().await;
    assert!(rig.streamed(3).is_some());
    rig.door.lose_unconfirmed(REF);
    assert!(rig.streamed(3).is_none());
    put(&db, 4, "after");
    driver.settle().await;
    for (idx, held) in [(0, "edited"), (3, "lost"), (4, "after")] {
        assert_eq!(text(&rig.streamed(idx).unwrap()), held);
    }
}

#[test]
fn a_value_keeps_its_kind_through_the_stream() {
    for value in [
        Column::Null,
        Column::Integer(i64::MIN),
        Column::Integer(9007199254740993),
        Column::Real(1.0),
        Column::Real(-0.0),
        Column::Real(1e300),
        Column::Text("{\"b64\":\"AA==\"}".into()),
        Column::Text("null \u{0} \"§\"".into()),
        Column::Blob(vec![0, 255, 34]),
        Column::Blob(Vec::new()),
    ] {
        let row = Row {
            key: Key::Number(1),
            columns: vec![("k".into(), Column::Integer(1)), ("v".into(), value)],
        };
        let payload = row.encode("t", "t/1").unwrap();
        let record: super::row::Record = serde_json::from_slice(&payload).unwrap();
        assert_eq!((record.id.as_str(), record.table.as_str()), ("t/1", "t"));
        assert_eq!(record.key, row.key);
        assert_eq!(record.columns.0, row.columns);
    }
}

mod moves {
    use super::*;
    use crate::agent_data::receive::{test_root, Receiver, TestInventory};
    use crate::runner::host::ANTIGRAVITY;
    use crate::runner_snapshot;
    use cortexkit_role_agent_data::errors::{ErrorBody, RefusalCode};
    use cortexkit_role_agent_data::request::Request;

    const CUT: &str = "0123456789abcdef0123456789abcdef";
    const KIND: &str = "antigravity-session";

    /// A chat of another computer, sealed for a move, and the runner that takes it in.
    struct Cut {
        from: Rig,
        local: crate::runner::stand_in::Fixture,
        door: Arc<StandInDoor>,
        /// The receiving computer's host of such chats.
        to: Arc<Agent>,
        reference: String,
    }

    async fn cut(version: &str) -> Cut {
        cut_after(version, None).await
    }

    /// `border` is the number of the last message that the chat left in sealed files.
    async fn cut_after(version: &str, border: Option<u64>) -> Cut {
        let from = rig();
        let db = from.agent.chat(40);
        std::fs::create_dir(from.agent.place().join("files")).unwrap();
        std::fs::write(from.agent.place().join("files/7"), b"picture").unwrap();
        drop(db);
        from.driver().settle().await;
        let reference = crate::move_sessions::session_ref(crate::MODULE_ID, ANTIGRAVITY, "head");
        let mut source = Connection::open_in_memory().unwrap();
        for (_, chain) in crate::store_schema::CHAINS {
            for migration in chain {
                source.execute_batch(migration.statements).unwrap();
            }
        }
        let tx = source.transaction().unwrap();
        let session = json!({"harness":ANTIGRAVITY,"session":"head","lineage":"line",
            "lineage_no":1,"last_activity":100,"excluded_message_ids":["left behind"]});
        tx.execute(
            "INSERT INTO harness_runner_session VALUES (?1,?2,100)",
            rusqlite::params![reference, session.to_string()],
        )
        .unwrap();
        tx.execute(
            "INSERT INTO harness_runner_lineage(session_ref,lineage,entry_count) VALUES (?1,'line',0)",
            [&reference],
        )
        .unwrap();
        tx.execute(
            "INSERT INTO harness_runner_window(session_ref,lineage,first_ordinal) VALUES (?1,'line',1)",
            [&reference],
        )
        .unwrap();
        if let Some(border) = border {
            let views = crate::neutral::views::Views {
                border: Some(thalamus_harness_archive::SealedThrough::new(
                    border, "closed", 0,
                )),
                ..Default::default()
            };
            tx.execute(
                "INSERT INTO runner_compaction_session VALUES (?1,?2,'{\"seq\":0}','{}')",
                rusqlite::params![reference, serde_json::to_string(&views).unwrap()],
            )
            .unwrap();
            for sql in [
                "UPDATE harness_runner_lineage SET entry_count=?2 WHERE session_ref=?1",
                "UPDATE harness_runner_window SET first_ordinal=?2 WHERE session_ref=?1",
            ] {
                tx.execute(sql, rusqlite::params![reference, border as i64 + 1])
                    .unwrap();
            }
        }
        let state = runner_snapshot::snapshot_with_source(
            &tx,
            &reference,
            Some(runner_snapshot::Source {
                agent_id: "agent-1".into(),
                harness: ANTIGRAVITY.into(),
                host_version: version.into(),
            }),
        )
        .unwrap();
        // What a restart left behind isn't in the moved store otherwise, and readers have to
        // be told to leave it out.
        assert!(String::from_utf8_lossy(&state).contains("left behind"));
        let door = Arc::new(StandInDoor::uploading());
        let transport = Door::new(door.clone() as Arc<dyn Transport>);
        let mut end = 0;
        let header = json!({"format":1,"harness":ANTIGRAVITY,"session_ref":reference,
            "native_session":NATIVE,"host_version":"an earlier one"});
        for frame in from.frames() {
            let payload = match frame.kind {
                Kind::Header => serde_json::to_vec(&header).unwrap(),
                _ => frame.payload,
            };
            let bytes = frame::encode(frame.kind, &payload);
            end = transport
                .admit(&reference, end, &bytes)
                .await
                .unwrap()
                .durable_offset;
        }
        let bytes = frame::encode(Kind::RunnerState, &state);
        end = transport
            .admit(&reference, end, &bytes)
            .await
            .unwrap()
            .durable_offset;
        door.seal_for_move(CUT, &reference, end);
        let local = crate::runner::stand_in::fixture();
        std::fs::create_dir(local._dir.path().join("project")).unwrap();
        let to = Arc::new(Agent {
            root: local._dir.path().canonicalize().unwrap().join("chats"),
            saved: Mutex::default(),
            start: Mutex::new(Some("start text".into())),
            layouts: vec!["layout".into()],
            runs: Mutex::default(),
            whole: Mutex::default(),
            looked: Mutex::default(),
            taken: Mutex::default(),
            home: Some(NATIVE.into()),
        });
        Cut {
            from,
            local,
            door,
            to,
            reference,
        }
    }

    impl Cut {
        fn receiver(&self, chats: Option<Arc<dyn ChatFolders>>) {
            let root = self.local._dir.path();
            self.local.runner.set_move_receiver(
                Receiver::new(
                    root,
                    self.door.clone(),
                    Arc::new(TestInventory {
                        roots: vec![test_root(root.join("project"), "bound")],
                        resolves: "the-project",
                    }),
                    None,
                )
                .with_chats(chats),
            );
        }

        async fn call(&self, op: &str) -> Result<Json, ErrorBody> {
            let params = match op {
                "describe" => json!({}),
                _ => json!({"cutId":CUT,"refs":[{"ref_kind":KIND,"ref":self.reference}]}),
            };
            let request = Request::decode(&format!("agent_data.{op}"), &params).unwrap();
            self.local.runner.agent_data(request).await
        }
    }

    /// A chat moves to a computer that was restored from its backup, whose record of the chat
    /// waits because the chat is elsewhere: the move takes the record's place.
    #[tokio::test]
    async fn a_chat_moves_to_a_restored_computer_whose_record_waits_for_it() {
        use crate::runner::{stand_in::owner, store::harness_content::ContentLocator};
        let cut = cut("1.6.1").await;
        cut.receiver(Some(Arc::new(Shared(cut.to.clone()))));
        let f = &cut.local;
        let start = json!({"prompt":"hello", "send_id":"first"});
        f.call(&owner(), "session.send", start).await.unwrap();
        let like = owner().session_ref().unwrap();
        f.handover_finished(&like).await;
        let content = ContentLocator::Antigravity {
            file: cut.to.root.join("a-folder-that-was-lost/chat.db"),
            session: NATIVE.into(),
            executable: "agy".into(),
            version: "1.6.1".into(),
            sha256: "0".repeat(64),
        };
        f.runner
            .restore_elsewhere_for_test(&like, &cut.reference, "head", content);
        for (op, state) in [("diverged", "at_cut"), ("busy", "idle")] {
            let mut params = json!({"refs":[{"ref_kind":KIND,"ref":cut.reference}]});
            if op == "diverged" {
                params["cutId"] = json!(CUT);
            }
            let request = Request::decode(&format!("agent_data.{op}"), &params).unwrap();
            let answer = f.runner.agent_data(request).await.unwrap();
            assert_eq!(answer, json!({"refs":[{"state":state}]}), "{op}");
        }
        cut.call("import").await.unwrap();
        assert!(f.runner.is_returning(&cut.reference));
        cut.call("activate").await.unwrap();
        assert_eq!(dump(&cut.to.db()), dump(&cut.from.agent.db()));
        assert!(!f.runner.is_returning(&cut.reference));
        assert!(f.runner.session(&cut.reference).unwrap().is_none());
    }

    /// A chat moves to a computer that has never seen it: it gets the folder named by its
    /// conversation, whole, and its stream goes on from the cut without sending it again.
    #[tokio::test]
    async fn a_chat_moves_to_another_computer_and_its_stream_goes_on() {
        let cut = cut("1.5.29").await;
        cut.receiver(Some(Arc::new(Shared(cut.to.clone()))));
        let formats = cut.call("describe").await.unwrap()["formats"].clone();
        assert_eq!(formats["writes"], json!({KIND: "antigravity/1.6.1/1"}));
        assert_eq!(
            formats["reads"],
            json!([
                "antigravity/1.6.1/1",
                "antigravity/1.5.29/1",
                "antigravity/1.5.32/1"
            ])
        );
        cut.call("import").await.unwrap();
        assert!(!cut.to.place().exists(), "import must only stage the cut");
        cut.call("activate").await.unwrap();
        assert_eq!(dump(&cut.to.db()), dump(&cut.from.agent.db()));
        assert_eq!(cut.to.place().file_name().unwrap(), NATIVE);
        assert_eq!(
            std::fs::read(cut.to.place().join("files/7")).unwrap(),
            b"picture"
        );
        assert_eq!(cut.call("activate").await.unwrap(), json!({}));

        let before = cut.door.stream(&cut.reference).1;
        let heads = Arc::new(One(Head {
            session_ref: cut.reference.clone(),
            harness: ANTIGRAVITY.into(),
            native: NATIVE.into(),
            source: cut.to.source(),
            project_root: String::new(),
            last_activity: 1,
        }));
        let mut driver = Driver::new(Parts {
            store: cut.local.store.clone(),
            door: cut.door.clone(),
            heads,
            hosts: Arc::new(WithJournals(cut.to.clone())),
            pacing: Pacing {
                sweep: Duration::ZERO,
                ..Pacing::default()
            },
            restored: false,
            naming: ContainerNaming::SessionRef,
            stops: Arc::new(|_| {}),
        })
        .unwrap();
        driver.settle().await;
        assert_eq!(driver.stopped(&cut.reference), None);
        assert_eq!(cut.door.stream(&cut.reference).1, before);
        put(&Connection::open(cut.to.db()).unwrap(), 40, "here");
        driver.settle().await;
        let after = cut.door.stream(&cut.reference).1;
        let frames = Decoder::new(before.len() as u64)
            .feed(&after[before.len()..])
            .unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].kind, Kind::RecordPut);
    }

    /// The first start here opens the chat before the session has a record, and already names
    /// its steps as the other computer did.
    #[tokio::test]
    async fn a_moved_chat_keeps_the_names_of_its_steps() {
        use crate::neutral::antigravity::StepNames;
        let native: uuid::Uuid = NATIVE.parse().unwrap();
        for (border, names) in [
            (None, StepNames::plain()),
            (Some(4), StepNames::after_border(native)),
        ] {
            let cut = cut_after("1.6.1", border).await;
            cut.receiver(Some(Arc::new(Shared(cut.to.clone()))));
            cut.call("import").await.unwrap();
            cut.call("activate").await.unwrap();
            let runner = &cut.local.runner;
            assert!(runner.session(&cut.reference).unwrap().is_none());
            assert_eq!(runner.step_names(&cut.reference, native).unwrap(), names);
        }
    }

    /// Moves are refused before anything is written: without a host for such chats, from a
    /// newer release than the one here, and onto a folder that is there.
    #[tokio::test]
    async fn a_chat_that_cannot_go_on_here_is_refused() {
        let cut = cut("1.7.0").await;
        cut.receiver(None);
        let refused = cut.call("import").await.unwrap_err();
        assert!(refused.message.contains("cannot start Antigravity heads"));

        let newer = super::moves::cut("1.7.0").await;
        newer.receiver(Some(Arc::new(Shared(newer.to.clone()))));
        let refused = newer.call("import").await.unwrap_err();
        assert_eq!(refused.code, RefusalCode::IncompatibleVersion);
        assert_eq!(
            refused.detail.unwrap(),
            json!({"found":"antigravity/1.7.0/1","required":"antigravity/1.6.1/1"})
        );

        let taken = super::moves::cut("1.6.1").await;
        taken.receiver(Some(Arc::new(Shared(taken.to.clone()))));
        taken.call("import").await.unwrap();
        std::fs::create_dir_all(taken.to.place()).unwrap();
        std::fs::write(taken.to.place().join("own"), "another's").unwrap();
        let refused = taken.call("activate").await.unwrap_err();
        assert_eq!(refused.code, RefusalCode::LocalAdvanced);
        assert_eq!(std::fs::read_dir(taken.to.place()).unwrap().count(), 1);
    }

    /// The copy this computer closed, and the longer history a return brings: the closed copy
    /// has to be exactly what the stream held, and is set aside, not deleted.
    #[tokio::test]
    async fn a_return_checks_the_closed_copy_and_sets_it_aside() {
        let from = rig();
        let db = from.agent.chat(5);
        from.driver().settle().await;
        let (info, closed) = from.replay();
        put(&db, 5, "elsewhere");
        from.driver().settle().await;
        let (_, longer) = from.replay();
        let host = Arc::new(Agent {
            root: from.agent.root.clone(),
            saved: Mutex::default(),
            start: Mutex::new(Some("start text".into())),
            layouts: vec!["layout".into()],
            runs: Mutex::default(),
            whole: Mutex::default(),
            looked: Mutex::default(),
            taken: Mutex::default(),
            home: None,
        });
        let chat = crate::agent_data::receive::chat::Chat::for_test(
            Arc::new(Shared(host.clone())),
            NATIVE,
            Some(host.db()),
        );
        assert!(chat.present().unwrap());
        // With the extra step the copy went on after it was closed.
        chat.verify(&info, &closed, None).unwrap_err();
        db.execute("DELETE FROM steps WHERE idx=5", []).unwrap();
        chat.verify(&info, &closed, Some("4")).unwrap();
        let unindexed = chat.verify(&info, &closed, Some("5")).unwrap_err();
        assert_eq!(unindexed.code, RefusalCode::DigestMismatch);
        db.execute("UPDATE meta SET data=x'01'", []).unwrap();
        assert_eq!(
            chat.verify(&info, &closed, None).unwrap_err().code,
            RefusalCode::DigestMismatch
        );
        drop(db);

        chat.write(&info, &longer, true).unwrap();
        assert!(!host.place().exists());
        let copies = set_aside(&host.place());
        assert_eq!(copies.len(), 1);
        assert!(copies[0]
            .file_name()
            .unwrap()
            .to_string_lossy()
            .ends_with("-move"));
        let moved = host.root.join(NATIVE).join("journal.db");
        assert!(dump(&moved)
            .iter()
            .any(|row| row.starts_with("steps: 5integer")));
        // A write that may not replace anything refuses a folder that is already there.
        chat.write(&info, &longer, false).unwrap_err();
    }
}
