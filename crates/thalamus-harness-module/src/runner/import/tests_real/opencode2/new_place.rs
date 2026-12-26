use super::*;

const TEST: &str = "runner::import::tests_real::opencode2::new_place::real_opencode2_starts_an_imported_chat_in_another_folder";
const TEXTS: [&str; 4] = [
    "FIRST_QUESTION",
    "FIRST_ANSWER",
    "SECOND_QUESTION",
    "SECOND_ANSWER",
];

fn git(folder: &Path, args: &[&str]) {
    let output = process::Command::new("git")
        .args([
            "-c",
            "user.name=Example",
            "-c",
            "user.email=example@example.com",
        ])
        .args(args)
        .current_dir(folder)
        .output()
        .unwrap();
    assert!(output.status.success(), "git {args:?}: {output:?}");
}

fn messages(mids: &[String]) -> Vec<Value> {
    let row = |(row, mid): (usize, &String)| {
        let ms = CREATED_MS + row as u64;
        if row % 2 == 0 {
            return json!({"id":mid,"type":"user","text":TEXTS[row],"time":{"created":ms}});
        }
        json!({"id":mid,"type":"assistant","agent":"build","model":native_model(),
            "content":[{"type":"text","text":TEXTS[row]}],"time":{"created":ms,"completed":ms},
            "finish":"stop","cost":0,
            "tokens":{"input":30,"output":5,"reasoning":0,"cache":{"read":0,"write":0}}})
    };
    mids.iter().enumerate().map(row).collect()
}

/// The source chats lived in a folder that is gone, in a subfolder and a git worktree of the
/// project, and in the project under another name. Prefrontal's scope names the project.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.6.7 in THALAMUS_OPENCODE2_BIN, python3, curl, git and the holder image"]
async fn real_opencode2_starts_an_imported_chat_in_another_folder() {
    let Some(source) = isolated(TEST, "XDG_DATA_HOME") else {
        return;
    };
    let binary = fs::canonicalize(std::env::var_os("THALAMUS_OPENCODE2_BIN").unwrap()).unwrap();
    let rig = Rig::new(binary.clone());
    let root = rig.root.path().canonicalize().unwrap();
    let project = root.join("the project");
    let gone = root.join("old project");
    let chats = [
        ("ses_gone", gone.clone(), 1),
        ("ses_subfolder", project.join("web"), 1),
        ("ses_worktree", root.join("worktree"), 1),
        ("ses_linked", root.join("link"), 0),
    ];
    fs::create_dir_all(project.join("web")).unwrap();
    fs::create_dir(&gone).unwrap();
    git(&project, &["init", "--quiet"]);
    git(
        &project,
        &["commit", "--quiet", "--allow-empty", "-m", "start"],
    );
    git(&project, &["worktree", "add", "--quiet", "../worktree"]);
    std::os::unix::fs::symlink(&project, root.join("link")).unwrap();
    let mids: Vec<Vec<String>> = (0..chats.len())
        .map(|chat| {
            (0..4)
                .map(|row| {
                    let at = (CREATED_MS + row) * 4096;
                    format!("msg_{at:012x}MOVED{chat:04}{row:05}")
                })
                .collect()
        })
        .collect();
    let source_server =
        SourceServer::start(&binary, &source, &project, false, &rig.config.providers).await;
    for ((native, old, _), mids) in chats.iter().zip(&mids) {
        source_server.seed(old, native, messages(mids));
    }
    drop(source_server);
    fs::remove_dir(&gone).unwrap();

    let (runner, running) = rig.open().await;
    let client = running.host().running_client().await.unwrap();
    let numbered = TEXTS.map(|text| [(0, text)]);
    for ((native, old, moves), mids) in chats.iter().zip(&mids) {
        let rows: Vec<_> = mids
            .iter()
            .zip(&numbered)
            .map(|(mid, numbered)| Row { mid, numbered })
            .collect();
        let mut chat = Chat::install(&runner, old, "opencode2", native, &rows, 4).await;
        let info = client.session(native).await.unwrap().unwrap();
        assert_eq!(info["location"]["directory"], json!(old), "{info}");

        chat.start_elsewhere(&runner, &rig.mc, 1, &project).await;
        let info = client.session(native).await.unwrap().unwrap();
        let directory = Path::new(info["location"]["directory"].as_str().unwrap());
        assert_eq!(directory.canonicalize().unwrap(), project, "{info}");
        chat.assert_turn_elsewhere(&runner, &rig.model, &rig.provider, 1, *moves)
            .await;
        let (stored, _) = client.messages(native, "asc", None, 50).await.unwrap();
        let switched = stored
            .iter()
            .filter(|row| row["type"] == "location-switched")
            .count();
        assert_eq!(switched as u64, *moves, "{native}: {stored:?}");
    }
    drop(client);
    running.shutdown().await;
}
