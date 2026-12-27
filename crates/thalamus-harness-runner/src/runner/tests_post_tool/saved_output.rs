//! The file with the whole text of a cut result, through the code every host uses: for each
//! way a provider's result can come in, with the hooks that the text passes before it, and
//! with a disk that fails, hangs or isn't asked at all.
use super::*;
use crate::native_tools::saved_outputs::{Call, Files, Keeper};
use crate::native_tools::test_log::Log;
use crate::runner::stand_in::Fixture;
use crate::runner::tests_sweep_cost::session_decodes_async;
use cortexkit_role_llm_runner::saved_output::{self, Opens, SavedOutput, SavedOutputs};
use cortexkit_role_llm_runner::session_retention::{Keep, RetentionPolicy};
use cortexkit_role_llm_runner::tool_result_limit::cut_note_saved;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Condvar, Mutex};
use std::time::SystemTime;

const LINE: &str = "0123456789abcde\n";

/// Let the plan's `read` tool open saved outputs. The host installs the tools of the plan, as
/// the real ones do, so the session's record has their tags.
fn with_reader(f: &Fixture, plan: &mut Value) {
    let installs = &f.host.serves_admitted;
    installs.store(true, std::sync::atomic::Ordering::SeqCst);
    for tool in plan["composition"]["providers"][0]["tools"]
        .as_array_mut()
        .unwrap()
    {
        if tool["name"] == "read" {
            let tags = tool["capabilities"].as_array_mut().unwrap();
            tags.push(json!("output.read/v1"));
        }
    }
    let digest = cortexkit_role_tool_provider::catalog::composition_digest;
    plan["composition_digest"] = json!(digest(&plan["composition"]).unwrap());
}

/// A CortexKit data folder of its own.
struct Data(tempfile::TempDir);

impl Data {
    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }

    fn path(&self) -> PathBuf {
        self.0.path().canonicalize().unwrap()
    }

    /// The texts of all files below the folder, by their paths.
    fn files(&self) -> Vec<(PathBuf, String)> {
        fn below(folder: &Path, found: &mut Vec<(PathBuf, String)>) {
            let Ok(entries) = std::fs::read_dir(folder) else {
                return;
            };
            for entry in entries {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    below(&path, found);
                    continue;
                }
                match std::fs::read_to_string(&path) {
                    Ok(text) => found.push((path, text)),
                    // The runner renamed or removed it since the folder was listed.
                    Err(error) => assert_eq!(error.kind(), std::io::ErrorKind::NotFound),
                }
            }
        }
        let mut found = Vec::new();
        below(&self.path(), &mut found);
        found
    }

    fn writer(&self, harness: &str) -> SavedOutputs {
        SavedOutputs::new(self.path(), crate::MODULE_ID, harness).unwrap()
    }
}

impl Rig {
    /// A session whose plan can read saved outputs, which go below `data`.
    async fn keeping(items: Vec<Value>, way: Way, data: &Data) -> Self {
        let rig = Self::results_of(items, way, with_reader).await;
        rig.f.runner.save_outputs_below(data.path());
        rig
    }

    /// The same with `disk` for the files.
    async fn on(disk: Arc<Disk>, way: Way) -> Self {
        let rig = Self::results_of(vec![], way, with_reader).await;
        let set = rig.f.runner.saved_outputs.set(Keeper::with(disk));
        assert!(set.is_ok());
        rig
    }

    fn bind(&self) -> subc_protocol::BindIdentity {
        let session = self.f.runner.session(&self.reference).unwrap().unwrap();
        session.session_bind().identity
    }

    fn change_session(&self, change: impl FnOnce(&mut SessionRecord)) {
        let mut session = self.f.runner.session(&self.reference).unwrap().unwrap();
        change(&mut session);
        let store = &self.f.runner.store;
        store
            .write(&self.reference, |tx| tx.put_session(&session, 1))
            .unwrap();
    }
}

/// The name of the file for call `key` of the session bound to `bind`.
fn place(data: &Data, bind: &subc_protocol::BindIdentity, key: &str) -> PathBuf {
    saved_output::folder(&data.path(), crate::MODULE_ID, &bind.harness, &bind.session)
        .unwrap()
        .join(saved_output::file_name(key))
}

/// The longer notes for `cut` that a runner may write now; the date can change meanwhile.
fn named(cut: &ResultCut, path: &Path, long_lines: bool, since: SystemTime) -> [String; 2] {
    [since, SystemTime::now()].map(|written| {
        let until = written + saved_output::KEEP;
        cut_note_saved(cut, path.to_str().unwrap(), until, long_lines)
    })
}

#[tokio::test]
async fn the_whole_text_is_in_the_file_that_the_note_names_however_the_result_comes_in() {
    let whole = LINE.repeat(4_000);
    for way in WAYS {
        let log = Log::default();
        let _logging = log.enter();
        let data = Data::new();
        let since = SystemTime::now();
        let rig = Rig::keeping(vec![], way, &data).await;
        let got = rig.arrives(way, &whole).await;

        let bind = rig.bind();
        // The host of an unkeyed call names it by the model's id alone.
        let key = if way == Way::Unkeyed { "call_1" } else { KEY };
        let path = place(&data, &bind, key);
        assert_eq!(data.files(), [(path.clone(), whole.clone())], "{way:?}");
        let opens =
            |session: &str| saved_output::opens(&data.path(), &bind.harness, session, &path);
        assert_eq!(opens(&bind.session), Opens::Yes, "{way:?}");
        assert_eq!(opens("another"), Opens::OtherSession, "{way:?}");

        let kept = got.matches(LINE).count();
        let cut = ResultCut::new(4_000 - kept, whole.len() - kept * LINE.len());
        let note = note_in(&got).unwrap();
        assert!(
            named(&cut, &path, false, since).iter().any(|n| n == note),
            "{way:?}: {note}"
        );
        // Neither the path nor the text gets into the log.
        for line in log.events("") {
            let line = line.to_string();
            assert!(!line.contains("tool-outputs"), "{way:?}: logged {line}");
            assert!(!line.contains(LINE.trim()), "{way:?}: logged {line}");
        }
    }
}

#[tokio::test]
async fn the_file_has_the_text_that_the_last_hook_left() {
    for way in WAYS {
        let data = Data::new();
        let since = SystemTime::now();
        let rig = Rig::keeping(vec![hooked(&["replace", "append"], "refuse")], way, &data).await;
        rig.hook(|request| {
            let mut answer = hides(request)?;
            let added = json!({"op": "append", "block": 0, "text": "[checked by rules]"});
            answer["ops"].as_array_mut()?.push(added);
            Some(answer)
        });
        let got = rig.arrives(way, &across_the_cut()).await;
        let files = data.files();
        let [(path, text)] = files.as_slice() else {
            panic!("{way:?}: {files:?}");
        };
        let clean = across_the_cut().replace(SECRET, HIDDEN);
        assert_eq!(*text, clean.clone() + "[checked by rules]", "{way:?}");
        // What a hook added isn't counted.
        let text = got.find("xx").unwrap()..got.find("[checked by rules]").unwrap();
        assert_eq!(text.len(), LIMIT, "{way:?}");
        let cut = ResultCut::new(0, clean.len() - LIMIT);
        let note = note_in(&got).unwrap();
        assert!(
            named(&cut, path, true, since).iter().any(|n| n == note),
            "{way:?}: {note}"
        );
        rig.holds_no_piece_of_the_secret(&format!("{way:?}")).await;
    }
}

/// A hook that saw only the start of the text can't have removed anything from the rest.
#[tokio::test]
async fn a_text_that_a_hook_got_only_in_part_is_not_saved() {
    let text = "0123456789abcd\n".repeat(100_000);
    for way in WAYS {
        let data = Data::new();
        let rig = Rig::keeping(vec![hooked(&["append"], "refuse")], way, &data).await;
        rig.hook(passes);
        let got = rig.arrives(way, &text).await;
        assert!(!note_in(&got).unwrap().contains("saved"), "{way:?}");
        assert_eq!(data.files(), [], "{way:?}");
    }
}

/// Without a tool that could open the file on this computer, and in a session that keeps
/// nothing, the result is byte for byte what it was before there were files.
#[tokio::test]
async fn a_session_without_files_gets_the_result_as_it_always_was() {
    let text = LINE.repeat(4_000);
    for way in WAYS {
        let today = Rig::results(vec![], way).await.arrives(way, &text).await;
        assert!(!note_in(&today).unwrap().contains("saved"));

        let data = Data::new();
        let without = Rig::results(vec![], way).await;
        without.f.runner.save_outputs_below(data.path());
        assert_eq!(without.arrives(way, &text).await, today, "{way:?}");
        assert_eq!(data.files(), [], "{way:?}");

        let elsewhere = Rig::keeping(vec![], way, &data).await;
        elsewhere.change_session(|session| {
            let mut away = session.registrations[0].clone();
            session.registrations[0].names.retain(|name| name != "read");
            away.names = vec!["read".into()];
            away.module_id = "fed:work:aft".into();
            session.registrations.push(away);
        });
        assert_eq!(elsewhere.arrives(way, &text).await, today, "{way:?}");
        assert_eq!(
            data.files(),
            [],
            "{way:?}: the reader is on another computer"
        );

        let unkept = Rig::keeping(vec![], way, &data).await;
        unkept.change_session(|session| {
            let policy = RetentionPolicy::new(Keep::None, 0, false, false);
            session.retention_policy = Some(retention::FrozenPolicy::starter(policy));
        });
        assert_eq!(unkept.arrives(way, &text).await, today, "{way:?}");
        assert_eq!(data.files(), [], "{way:?}: the session keeps nothing");
    }
}

/// A disk that counts what is asked of it, and that can fail or hang.
struct Disk {
    writer: PathBuf,
    fails: bool,
    /// Whether a save may go on.
    open: (Mutex<bool>, Condvar),
    asked: Mutex<Vec<&'static str>>,
}

impl Disk {
    fn new(data: &Data, fails: bool, open: bool) -> Arc<Self> {
        Arc::new(Self {
            writer: data.path(),
            fails,
            open: (Mutex::new(open), Condvar::new()),
            asked: Mutex::default(),
        })
    }

    fn asked(&self, what: &'static str) {
        self.asked.lock().unwrap().push(what);
    }

    fn times(&self, what: &str) -> usize {
        let asked = self.asked.lock().unwrap();
        asked.iter().filter(|asked| **asked == what).count()
    }

    fn open(&self) {
        *self.open.0.lock().unwrap() = true;
        self.open.1.notify_all();
    }
}

impl Files for Disk {
    fn save(&self, call: &Call, text: &str) -> io::Result<SavedOutput> {
        self.asked("save");
        let open = self.open.0.lock().unwrap();
        drop(self.open.1.wait_while(open, |open| !*open).unwrap());
        if self.fails {
            let place = self.writer.join("tool-outputs").display().to_string();
            return Err(io::Error::new(io::ErrorKind::PermissionDenied, place));
        }
        let saved = SavedOutputs::new(&self.writer, crate::MODULE_ID, &call.harness)?.save(
            &call.session,
            &call.key,
            text,
        );
        self.asked("saved");
        saved
    }

    fn forget(&self, _: &str, _: &str) -> io::Result<()> {
        self.asked("forget");
        Ok(())
    }

    fn clean(&self) -> io::Result<()> {
        self.asked("clean");
        Ok(())
    }
}

/// The one warning about a result that wasn't saved.
fn warning(log: &Log) -> Value {
    let warnings = log.events("the whole text of a cut result was not saved");
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(!warnings[0].to_string().contains("tool-outputs"));
    warnings[0].clone()
}

#[tokio::test]
async fn a_disk_that_fails_or_hangs_costs_only_the_file() {
    let text = LINE.repeat(4_000);
    for way in WAYS {
        let today = Rig::results(vec![], way).await.arrives(way, &text).await;
        let key = if way == Way::Unkeyed { "call_1" } else { KEY };

        let log = Log::default();
        let _logging = log.enter();
        let data = Data::new();
        let rig = Rig::on(Disk::new(&data, true, true), way).await;
        assert_eq!(rig.arrives(way, &text).await, today, "{way:?}");
        let warned = warning(&log);
        assert_eq!(warned["kind"], "PermissionDenied", "{warned}");
        assert_eq!(warned["call_key"], key, "{warned}");
        assert_eq!(data.files(), []);

        let log = Log::default();
        let _logging = log.enter();
        let disk = Disk::new(&data, false, false);
        let rig = Rig::on(disk.clone(), way).await;
        let arrives = rig.arrives(way, &text);
        let got = tokio::time::timeout(Duration::from_secs(20), arrives).await;
        assert_eq!(got.expect("the call waits for its disk"), today, "{way:?}");
        assert_eq!(warning(&log)["kind"], "TimedOut");
        assert_eq!(disk.times("saved"), 0);
        // The writer that nobody waits for any more takes its file away again.
        disk.open();
        until("the late writer left its file", || {
            (disk.times("clean") == 1 && data.files().is_empty()).then_some(())
        })
        .await;
        assert_eq!(disk.times("saved"), 1, "{way:?}");
    }
}

/// A result within the limits asks nothing of the disk, and neither it nor a cut one reads
/// more of the store than in a session without files.
#[tokio::test]
async fn a_result_within_the_limits_costs_nothing_new() {
    for (text, saves) in [(LINE.repeat(1_000), 0), (LINE.repeat(4_000), 1)] {
        for way in WAYS {
            let plain = Rig::results(vec![], way).await;
            let (_, reads, _) = session_decodes_async(plain.arrives(way, &text)).await;
            let data = Data::new();
            let disk = Disk::new(&data, false, true);
            let rig = Rig::on(disk.clone(), way).await;
            let (got, with_files, _) = session_decodes_async(rig.arrives(way, &text)).await;
            assert_eq!(disk.times("save"), saves, "{way:?}");
            assert_eq!(note_in(&got).is_some(), saves == 1, "{way:?}");
            if saves == 0 {
                assert_eq!(*disk.asked.lock().unwrap(), [""; 0], "{way:?}");
            }
            // A call that waits for a late answer looks at the session again from time to time, so
            // its reads depend on the clock.
            if matches!(way, Way::Direct | Way::Older | Way::Refusal | Way::Unkeyed) {
                assert_eq!(with_files, reads, "{way:?}");
            }
        }
    }
}

/// An attempt that ended before its result was stored left a file. The call that comes again
/// takes its place, and a stored result is never touched any more.
#[tokio::test]
async fn a_repeated_call_replaces_its_file_until_its_result_is_stored() {
    let data = Data::new();
    let mut rig = Rig::keeping(vec![], Way::Direct, &data).await;
    let bind = rig.bind();
    let earlier = data.writer(&bind.harness);
    earlier
        .save(&bind.session, KEY, "an earlier attempt")
        .unwrap();
    let whole = LINE.repeat(4_000);
    let got = rig.arrives(Way::Direct, &whole).await;
    let path = place(&data, &bind, KEY);
    assert_eq!(data.files(), [(path.clone(), whole)]);

    let answer = rig.settled().await;
    // As JSON writes it: a path of Windows has backslashes.
    let named = json!(path.to_str().unwrap()).to_string();
    assert!(
        answer.to_string().contains(named.trim_matches('"')),
        "{got}"
    );
    std::fs::write(&path, "changed").unwrap();
    assert_eq!(rig.settled().await, answer);
    assert_eq!(data.files(), [(path.clone(), "changed".into())]);
    std::fs::remove_file(&path).unwrap();
    rig.restart();
    rig.f.runner.save_outputs_below(data.path());
    rig.tools.resume();
    assert_eq!(
        rig.settled().await,
        answer,
        "the note stays when the file is gone"
    );
    assert_eq!(data.files(), []);
}

/// The tool that opens the file looks in the folder of its own route. The call's route keeps the
/// identity it was opened with, whatever the session's record says by then.
#[tokio::test]
async fn the_folder_is_that_of_the_route_and_not_of_the_record() {
    let data = Data::new();
    let rig = Rig::keeping(vec![], Way::Direct, &data).await;
    let bind = rig.bind();
    rig.script(text_result("short"));
    let mut first = written();
    first["call_key"] = json!("msg_0/call_1");
    rig.settle(first).await;
    rig.change_session(|session| session.session = "renamed".into());
    assert_eq!(rig.bind().session, "renamed");
    rig.arrives(Way::Direct, &LINE.repeat(4_000)).await;
    let files = data.files();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].0, place(&data, &bind, KEY));
}

#[tokio::test]
async fn an_erased_session_leaves_no_file_and_another_sessions_stays() {
    let data = Data::new();
    let rig = Rig::keeping(vec![], Way::Direct, &data).await;
    let got = rig.arrives(Way::Direct, &LINE.repeat(4_000)).await;
    let other = data.writer(&rig.bind().harness);
    let other = other.save("another session", KEY, "stays").unwrap();
    assert_eq!(data.files().len(), 2);
    rig.host_stores(&got).await;
    rig.read("session.release", json!({})).await;
    until("the erased session's file is still there", || {
        (data.files() == [(PathBuf::from(&other.path), "stays".into())]).then_some(())
    })
    .await;
    // The files go after the session's rows, so the rows are gone by now.
    let store = &rig.f.runner.store;
    let pending = store.snapshot(&rig.reference, |tx| tx.content_erase_pending());
    assert!(!pending.unwrap());
}

/// Each call has a file of its own, so the notes of equal results differ. The guard against a
/// model that repeats a call goes by the results without the names.
#[tokio::test]
async fn a_repeated_cut_result_still_counts_as_the_same() {
    let data = Data::new();
    let rig = Rig::keeping(vec![], Way::Direct, &data).await;
    rig.script(text_result(&LINE.repeat(4_000)));
    let mut answers = Vec::new();
    for step in 1..=3 {
        let mut request = written();
        request["call_key"] = json!(format!("msg_{step}/call_1"));
        answers.push(rig.settle(request).await.to_string());
    }
    assert_ne!(answers[0], answers[1]);
    let guided = |answer: &String| answer.contains("Tool repetition guidance");
    assert_eq!(
        answers.iter().map(guided).collect::<Vec<_>>(),
        [false, false, true]
    );
    assert_eq!(data.files().len(), 3);
}

#[tokio::test]
async fn a_start_removes_files_that_are_seven_days_old() {
    let data = Data::new();
    let writer = data.writer("any harness");
    let old = writer.save("session", "old", "old").unwrap();
    let new = writer.save("session", "new", "new").unwrap();
    let written = SystemTime::now() - saved_output::KEEP - Duration::from_secs(60);
    let file = std::fs::File::options()
        .write(true)
        .open(&old.path)
        .unwrap();
    file.set_modified(written).unwrap();
    let rig = Rig::results(vec![], Way::Direct).await;
    rig.f.runner.save_outputs_below(data.path());
    until("the old file is still there", || {
        (data.files() == [(PathBuf::from(&new.path), "new".into())]).then_some(())
    })
    .await;
}
