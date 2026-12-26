use super::*;

pub(super) const CONTINUATION: &str = "CONTINUATION";
const PIXEL: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC";
const TEST: &str = "runner::import::tests_real::opencode2::converted::real_opencode2_imports_converted_open_code_1";

pub(super) fn bin(name: &str) -> PathBuf {
    fs::canonicalize(std::env::var_os(name).unwrap_or_else(|| panic!("set {name}"))).unwrap()
}

/// One chat with every kind of message, written by OpenCode 1. Its id.
pub(super) fn write_v1(writer: &Path, version: &str, data: &Path, folder: &Path) -> String {
    let [id] = &run_v1(writer, version, data, folder, None)[..] else {
        panic!("not one chat");
    };
    id.clone()
}

/// Make each of `chats` in OpenCode 1, or go on with it if it names a chat. `write_v1.py` says
/// what they hold. The chats' ids.
pub(super) fn run_v1(
    writer: &Path,
    version: &str,
    data: &Path,
    folder: &Path,
    chats: Option<Value>,
) -> Vec<String> {
    let output = process::Command::new(writer)
        .arg("--version")
        .output()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), version);
    let script = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src/runner/import/tests_real/opencode2/write_v1.py");
    let output = process::Command::new("python3")
        .arg(script)
        .arg(writer)
        .arg(data)
        .arg(folder)
        .arg(PIXEL)
        .args(chats.map(|chats| chats.to_string()))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{version}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let ids = String::from_utf8(output.stdout).unwrap();
    let ids: Vec<_> = ids.lines().map(str::to_owned).collect();
    assert!(ids.iter().all(|id| id.starts_with("ses_")), "{ids:?}");
    ids
}

pub(super) fn converted_rows(
    db: &Path,
    native: &str,
    version: &str,
    has_parts: bool,
) -> Vec<Value> {
    let db = crate::host_db::open_readonly(db).unwrap();
    db.read(|conn| {
        assert_eq!(
            conn.query_row(
                "SELECT version FROM session_v2 WHERE id=?1",
                [native],
                |row| row.get::<_, String>(0)
            )?,
            version
        );
        if has_parts {
            assert_eq!(
                conn.query_row(
                    "SELECT count(*) FROM session_part WHERE session_id=?1",
                    [native],
                    |row| row.get::<_, i64>(0)
                )?,
                0
            );
        } else {
            assert!(conn.prepare("SELECT 1 FROM session_part").is_err());
        }
        let mut stmt = conn
            .prepare("SELECT id,type,data FROM session_message WHERE session_id=?1 ORDER BY seq")?;
        let rows = stmt
            .query_map([native], |row| {
                let (id, kind, data): (String, String, String) =
                    (row.get(0)?, row.get(1)?, row.get(2)?);
                let mut value: Value = serde_json::from_str(&data).unwrap();
                value["id"] = json!(id);
                value["type"] = json!(kind);
                Ok(value)
            })?
            .collect::<rusqlite::Result<_>>()?;
        Ok(rows)
    })
    .unwrap()
}

pub(super) fn numbered(source: &[Value]) -> Vec<Row<'_>> {
    const TEXT: &[(usize, &str)] = &[(1, "Fixture reply.")];
    const TOOLS: &[(usize, &str)] = &[(1, "read result"), (2, "read error")];
    const PLAIN: &[(usize, &str)] = &[(0, "PLAIN_PRE")];
    const PAIR_PRE: &[(usize, &str)] = &[(0, "PAIR_PRE")];
    const PAIR_POST: &[(usize, &str)] = &[(0, "PAIR_POST")];
    const IMAGE_PRE: &[(usize, &str)] = &[(0, "IMAGE_PRE")];
    const IMAGE_POST: &[(usize, &str)] = &[(0, "IMAGE_POST")];
    let types: Vec<_> = source
        .iter()
        .map(|row| row["type"].as_str().unwrap())
        .collect();
    assert_eq!(
        types,
        [
            "user",
            "assistant",
            "user",
            "assistant",
            "assistant",
            "user",
            "assistant",
            "compaction",
            "user",
            "assistant",
            "assistant",
            "user",
            "assistant",
            "system"
        ]
    );
    assert_eq!(source[7]["status"], "completed");
    assert_eq!(source[7]["summary"], "Fixture checkpoint.");
    for (index, phase) in [(3, "pre"), (9, "post")] {
        let parts = source[index]["content"].as_array().unwrap();
        assert_eq!(parts.len(), 3, "{parts:?}");
        assert_eq!(parts[0]["type"], "reasoning");
        assert_eq!(parts[0]["text"], "Fixture reasoning.");
        for (number, state) in [(0, "completed"), (1, "error")] {
            assert_eq!(parts[number + 1]["type"], "tool");
            assert_eq!(parts[number + 1]["id"], format!("call_{phase}_{number}"));
            assert_eq!(parts[number + 1]["state"]["status"], state);
        }
    }
    for (index, prompt) in [(5, "IMAGE_PRE"), (11, "IMAGE_POST")] {
        assert_eq!(source[index]["text"], prompt);
        let files = source[index]["files"].as_array().unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0]["mime"], "image/png");
        assert_eq!(files[0]["data"], PIXEL);
    }
    source
        .iter()
        .zip([
            Some(PLAIN),
            Some(TEXT),
            Some(PAIR_PRE),
            Some(TOOLS),
            Some(TEXT),
            Some(IMAGE_PRE),
            Some(TEXT),
            None,
            Some(PAIR_POST),
            Some(TOOLS),
            Some(TEXT),
            Some(IMAGE_POST),
            Some(TEXT),
            Some(&[]),
        ])
        .filter_map(|(row, numbered)| {
            numbered.map(|numbered| Row {
                mid: row["id"].as_str().unwrap(),
                numbered,
            })
        })
        .collect()
}

pub(super) fn assert_image_positions(list: &Value, messages: &[Value]) {
    for index in [5, 11] {
        let id = &messages[index]["id"];
        let entry = list["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| &row["mid"] == id)
            .unwrap();
        let parts = entry["parts"].as_array().unwrap();
        assert_eq!(parts.len(), 2, "{entry}");
        assert_eq!(parts[0]["kind"], "text");
        assert_eq!(parts[1]["kind"], "file");
        assert_eq!(parts[1]["part"], format!("{}:1", id.as_str().unwrap()));
        assert_eq!(entry["numbers"][0]["part"], 0);
    }
}

pub(super) fn untag(value: &mut Value) {
    match value {
        Value::Array(values) => values.iter_mut().for_each(untag),
        Value::Object(values) => values.values_mut().for_each(untag),
        Value::String(text) => {
            if let Some((tag, rest)) = text.strip_prefix('§').and_then(|v| v.split_once("§ ")) {
                if tag.parse::<u64>().is_ok() {
                    *text = rest.to_owned();
                }
            }
        }
        _ => {}
    }
}

fn post_compaction(messages: &[Value]) -> Vec<Value> {
    let start = messages
        .iter()
        .position(|row| row["role"] == "user" && row["content"].to_string().contains("PAIR_POST"))
        .unwrap();
    let end = messages
        .iter()
        .position(|row| row["role"] == "user" && row["content"].to_string().contains(CONTINUATION))
        .unwrap();
    let retained: Vec<_> = messages[start..end]
        .iter()
        .filter(|row| !row["content"].to_string().contains("<system-update>"))
        .cloned()
        .collect();
    let roles: Vec<_> = retained
        .iter()
        .map(|row| row["role"].as_str().unwrap())
        .collect();
    assert_eq!(
        roles,
        [
            "user",
            "assistant",
            "tool",
            "tool",
            "assistant",
            "user",
            "assistant"
        ],
        "{messages:?}"
    );
    retained
}

/// `early` is a build from before OpenCode 2's first release that converts the chats in
/// place of `target`, the release that takes them in.
async fn scenario(
    source: &Path,
    writer: &Path,
    version: &str,
    target: &Path,
    early: Option<&Path>,
) {
    let rig = Rig::new(target.to_owned());
    let folder = rig.root.path().join("project");
    let v1_data = rig.root.path().join("writer");
    fs::create_dir(&folder).unwrap();
    fs::create_dir(&v1_data).unwrap();
    let native = write_v1(writer, version, &v1_data, &folder);
    fs::create_dir_all(source.join("opencode")).unwrap();
    for file in ["opencode.db", "opencode.db-wal", "opencode.db-shm"] {
        let origin = v1_data.join("opencode").join(file);
        if origin.exists() || file == "opencode.db" {
            fs::copy(origin, source.join("opencode").join(file)).unwrap();
        }
    }
    let converter = SourceServer::start(
        early.unwrap_or(target),
        source,
        &folder,
        false,
        &rig.config.providers,
    )
    .await;
    tokio::time::timeout(Duration::from_secs(15), async {
        let session = format!("/api/session/{native}");
        loop {
            if converter
                .curl("GET", &session, None)
                .is_some_and(|v| v["data"]["id"] == native)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("OpenCode 2 did not publish the converted session");
    let messages = converted_rows(
        &source.join("opencode/opencode.db"),
        &native,
        version,
        early.is_none(),
    );
    let rows = numbered(&messages);
    let (runner, running) = rig.open().await;
    let (chat, list) = Chat::install_with(
        &runner,
        &folder,
        "opencode2",
        &native,
        &rows,
        12,
        |source| {
            assert_eq!(source["writer_version"], version);
        },
    )
    .await;
    assert_eq!(chat.highest, 54);
    assert_image_positions(&list, &messages);
    let client = running.host().running_client().await.unwrap();
    let (landed, _) = client.messages(&native, "asc", None, 50).await.unwrap();
    assert_eq!(
        landed, messages,
        "all converted messages and parts survived install"
    );
    drop(client);

    // Stock OpenCode replays its saved summary instead of the earlier turns.
    // Thalamus uses Magic Context's import view; this empty view keeps those turns.
    // The converted notice about OpenCode built-in tools does not apply to the
    // hosted tool catalog, so the host keeps it on disk but not in the request.
    chat.start(&runner, &rig.mc, 0, None).await;
    let hosted = chat.turn(&runner, &rig.model, CONTINUATION).await;
    assert!(hosted.contains("PLAIN_PRE"), "{hosted}");
    assert!(!hosted.contains("<conversation-checkpoint>"), "{hosted}");
    assert!(!hosted.contains("<system-update>"), "{hosted}");
    assert_tag(&hosted, CONTINUATION, 55);
    let mut hosted: Vec<Value> = serde_json::from_str(&hosted).unwrap();
    hosted.iter_mut().for_each(untag);
    if early.is_some() {
        // That build's own requests differ from the release's, so there is nothing to compare.
        running.shutdown().await;
        return;
    }

    let before = rig.model.captures().len();
    let accepted = converter
        .curl(
            "POST",
            &format!("/api/session/{native}/prompt"),
            Some(&json!({
                "id":crate::opencode2::message_id(), "text":CONTINUATION, "delivery":"queue",
            })),
        )
        .unwrap();
    let stock = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Some(capture) = rig
                .model
                .captures()
                .into_iter()
                .skip(before)
                .find(|capture| {
                    capture["body"]["messages"]
                        .to_string()
                        .contains(CONTINUATION)
                })
            {
                break capture["body"]["messages"].as_array().unwrap().clone();
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("stock continuation did not reach the provider: {accepted}"));
    assert!(json!(stock)
        .to_string()
        .contains("<conversation-checkpoint>"));
    assert!(json!(stock).to_string().contains("<system-update>"));
    assert_eq!(post_compaction(&hosted), post_compaction(&stock));
    running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Linux OpenCode 1.19.6, 1.18.35 and 1.2.21 writers, OpenCode 2.5.1 and the holder image"]
async fn real_opencode2_imports_converted_open_code_1() {
    let Some(source) = isolated(TEST, "XDG_DATA_HOME") else {
        return;
    };
    let target = bin("THALAMUS_OPENCODE2_BIN");
    let early = std::env::var_os("THALAMUS_OPENCODE2_EARLY_BIN")
        .map(|early| fs::canonicalize(early).unwrap());
    for (variable, version) in [
        ("THALAMUS_OPENCODE1_BIN", "1.19.6"),
        ("THALAMUS_OPENCODE1_18_BIN", "1.18.35"),
        ("THALAMUS_OPENCODE1_2_BIN", "1.2.21"),
    ] {
        scenario(&source, &bin(variable), version, &target, early.as_deref()).await;
        // Start with a new database for each writer so a prior migration cannot
        // make OpenCode skip conversion of the next fixture.
        for dir in ["opencode", "tmp", "cache", "config", "state"] {
            if source.join(dir).exists() {
                fs::remove_dir_all(source.join(dir)).unwrap();
            }
        }
    }
}
