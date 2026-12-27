//! What `harness.status` says of the Pi a person installed.

use super::*;
use crate::{harness_programs::Programs, pi_program::find::PACKAGE};

impl Rig {
    /// Pi's package under npm prefix `prefix`, with its `pi`, and a Node of that prefix that
    /// calls itself `node` and answers what a script says of itself.
    pub(crate) fn npm_pi(&self, prefix: &str, version: &str, node: &str) -> PathBuf {
        let folder = format!("{prefix}/lib/node_modules/{PACKAGE}");
        let manifest = json!({"name": PACKAGE, "version": version,
            "bin": {"pi": "dist/bundle/cli.js"}, "engines": {"node": ">=22.19.0"}});
        fs::create_dir_all(self.path(&format!("{folder}/dist/bundle"))).unwrap();
        fs::write(
            self.path(&format!("{folder}/package.json")),
            manifest.to_string(),
        )
        .unwrap();
        let cli = self.path(&format!("{folder}/dist/bundle/cli.js"));
        fs::write(&cli, format!("never run by itself, {version}")).unwrap();
        self.script(
            &format!("{prefix}/bin/node"),
            &format!(
                "echo \"$*\" >> '{}'\nif [ \"$1\" = --version ]; then echo {node}; else sed 's/.*, //' \"$1\"; fi",
                self.path("asked").display()
            ),
        );
        // Without the `.` of a prefix, as the search joins it.
        let pi: PathBuf = self
            .path(&format!("{prefix}/bin/pi"))
            .components()
            .collect();
        let _ = fs::remove_file(&pi);
        symlink(&cli, &pi).unwrap();
        pi
    }

    async fn pi_row(&self, prefixes: &[&str]) -> Value {
        let dirs: Vec<_> = prefixes
            .iter()
            .map(|prefix| self.path(&format!("{prefix}/bin")))
            .collect();
        let paths = SearchPaths {
            platform: SearchPlatform::Unix,
            path_dirs: &dirs,
            home: None,
            local_app_data: None,
            app_data: None,
            program_files: None,
            data_home: None,
            shared_dirs: &[],
            login_dirs: &[],
        };
        let config = self.config(json!({"format": 2}));
        let status = self.reader.rows(&config, &paths).await.unwrap();
        let [_, _, _, row] = status.harnesses;
        bare(serde_json::to_value(row).unwrap())
    }

    fn asked(&self) -> usize {
        fs::read_to_string(self.path("asked")).map_or(0, |lines| lines.lines().count())
    }
}

#[tokio::test]
async fn a_persons_pi_is_found_with_its_version_and_label() {
    let rig = Rig::new();
    let pi = rig.npm_pi("new", "1.12.3", "v24.1.0");
    let row = rig.pi_row(&["none", "new"]).await;
    assert_eq!(
        row,
        json!({"harness":"pi", "state":"not_installed", "source":"person", "path":pi,
            "version":"1.12.3", "label":"not_verified_yet"})
    );
    let asked = rig.asked();
    assert_eq!(asked, 2, "Node's version and Pi's");
    rig.pi_row(&["none", "new"]).await;
    assert_eq!(rig.asked(), asked, "an unchanged Pi isn't started again");
    rig.npm_pi("tested", "1.10.0", "v22.19.0");
    assert_eq!(rig.pi_row(&["tested", "new"]).await["label"], "verified");
}

#[tokio::test]
async fn a_pi_that_cant_run_is_passed_over_and_its_reason_kept_when_none_can() {
    let rig = Rig::new();
    let old = rig.npm_pi("old", "1.5.2", "v20.11.0");
    let row = rig.pi_row(&["old"]).await;
    let sentence = "Pi 1.5.2 is too old for CortexKit. It needs Pi 1.6.0 or newer.";
    assert_eq!(
        row,
        json!({"harness":"pi", "state":"needs_update", "source":"person", "path":old,
            "version":"1.5.2", "label":"known_broken", "reason":sentence,
            "newer_version":"1.10.0","causes":[{"code":"program_too_old","group":"update",
                "module":"thalamus-harness","values":{"program":{"id":"pi"},"version":"1.5.2","needed":"1.6.0"}}]})
    );
    assert_eq!(rig.asked(), 0, "a version that can't run needs no start");
    rig.npm_pi("lame", "1.11.0", "v20.11.0");
    // More than any Node that the computer of the test itself has.
    let lame = rig.path(&format!("lame/lib/node_modules/{PACKAGE}/package.json"));
    let manifest = fs::read_to_string(&lame).unwrap();
    fs::write(lame, manifest.replace(">=22.19.0", ">=99.0.0")).unwrap();
    let row = rig.pi_row(&["lame", "old"]).await;
    assert_eq!(
        (&row["state"], &row["version"]),
        (&json!("failed"), &Value::Null)
    );
    assert_eq!(
        row["reason"],
        "Pi 1.11.0 needs Node.js 99.0.0 or newer, and this computer has Node.js 20.11.0."
    );
    assert_eq!(row.get("reason_code"), None, "nothing was downloaded");
    assert_eq!(rig.pi_row(&["old", "lame"]).await["reason"], sentence);

    let good = rig.npm_pi("good", "1.11.0", "v99.1.0");
    let row = rig.pi_row(&["old", "good", "lame"]).await;
    assert_eq!(
        (&row["path"], &row["state"]),
        (&json!(good), &json!("not_installed"))
    );
    // The one whose own Node is too old runs on another of the search.
    let row = rig.pi_row(&["lame", "good"]).await;
    assert_eq!(row["path"], json!(rig.path("lame/bin/pi")));
    assert_eq!(row["label"], "not_verified_yet");
}

/// Nobody has looked at the status since the person installed Pi under another Node.
#[tokio::test]
async fn an_install_finds_a_pi_that_only_the_persons_terminal_leads_to_by_now() {
    const PARAMS: &[u8] = br#"{"harness":"pi"}"#;
    let mut rig = Rig::searching(decisions::listed("2.1.10", 1, json!({})), &["bin"]);
    let use_node = |rig: &Rig, node: &str| {
        let bin = rig.path(&format!("versions/{node}/bin"));
        fs::create_dir_all(&bin).unwrap();
        rig.script(
            "shell",
            &format!(
                "echo asked >> '{}'\nexport PATH='{}'\neval \"$4\"",
                rig.path("shell-asked").display(),
                bin.display()
            ),
        )
    };
    let shell = use_node(&rig, "v24");
    Arc::get_mut(&mut rig.reader).unwrap().login.shells = Some(vec![shell]);
    let _programs = Programs::new(rig.reader.clone());
    let asked = || {
        let lines = fs::read_to_string(rig.path("shell-asked")).unwrap();
        lines.lines().count()
    };

    let missed = rig.reader.install(PARAMS).await.unwrap_err();
    assert_eq!((&*missed.code, asked()), ("harness_not_installed", 1));

    let pi = rig.npm_pi("versions/v26", "1.11.0", "v26.0.0");
    use_node(&rig, "v26");
    let soon = rig.reader.install(PARAMS).await.unwrap_err();
    assert_eq!((&*soon.code, asked()), ("harness_not_installed", 1));

    // Only the wait passes at once. A shell is a real program and needs real time.
    tokio::time::pause();
    tokio::time::advance(login_shell::ASK_AGAIN).await;
    tokio::time::resume();
    let found = rig.reader.install(PARAMS).await.unwrap().result;
    let folder = pi.parent().unwrap().canonicalize().unwrap();
    assert_eq!(
        (found.state, found.path.as_deref()),
        (State::Installing, folder.join("pi").to_str())
    );
    assert_eq!(asked(), 2);
}
