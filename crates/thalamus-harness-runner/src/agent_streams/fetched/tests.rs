use super::*;

#[test]
fn provenance_does_not_claim_a_claude_or_antigravity_folder_that_was_already_there() {
    let data = tempfile::tempdir().unwrap();
    let root = data.path().canonicalize().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let claude = Path::new("claude-code/sessions").join(&id);
    let antigravity = Path::new("antigravity").join(&id);
    for (harness, folder, source) in [
        (
            "claude-code",
            &claude,
            Source::File {
                path: root
                    .join(&claude)
                    .join(format!("config/projects/project/{id}.jsonl")),
            },
        ),
        (
            "antigravity",
            &antigravity,
            Source::Journal {
                file: root.join(&antigravity).join(format!(
                    "home/.gemini/antigravity-cli/conversations/{id}.db"
                )),
                native: id.clone(),
                program: super::super::sources::Program {
                    executable: PathBuf::new(),
                    version: "1".into(),
                    sha256: "unused".into(),
                },
            },
        ),
    ] {
        let head = Head {
            session_ref: id.clone(),
            harness: harness.into(),
            native: id.clone(),
            source,
            project_root: String::new(),
            last_activity: 0,
        };
        assert_eq!(new_place(&root, &head).as_ref(), Some(folder));
        fs::create_dir_all(root.join(folder)).unwrap();
        fs::write(root.join(folder).join("pre-existing"), b"already here").unwrap();
        assert_eq!(new_place(&root, &head), None);
    }
}

#[test]
fn opencode_fetch_provenance_records_the_native_id_without_a_path() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(include_str!("../../runner/store/fetched.sql"))
        .unwrap();
    let head = Head {
        session_ref: "streamed".into(),
        harness: "opencode2".into(),
        native: "native-opencode".into(),
        source: Source::Records {
            database: "database.db".into(),
            native: "native-opencode".into(),
            server: "server".into(),
        },
        project_root: String::new(),
        last_activity: 9,
    };
    record(&db, Some(Path::new("unused")), &head, 31).unwrap();
    let saved = db.query_row("SELECT harness,place,native,fetched_at_ms FROM harness_runner_fetched WHERE session_ref='streamed'", [], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?, row.get::<_, i64>(3)?))
    }).unwrap();
    assert_eq!(
        saved,
        (
            "opencode2".into(),
            String::new(),
            "native-opencode".into(),
            31
        )
    );
}
