use super::*;
use std::sync::Barrier;
use thalamus_harness_pi::host::{prepare_held_session, SessionLaunch};

#[test]
fn pi_on_demand_competing_first_agents_publish_one_complete_folder() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path();
    let barrier = Barrier::new(2);
    let prepare = || {
        ensure_agent(data, || {
            assert!(!data.join(AGENT).exists());
            barrier.wait();
        })
        .unwrap()
    };
    let (one, two) = std::thread::scope(|scope| {
        let one = scope.spawn(prepare);
        let two = scope.spawn(prepare);
        (one.join().unwrap(), two.join().unwrap())
    });
    assert_eq!(one, two);
    assert_eq!(one, fs::canonicalize(data).unwrap().join(AGENT));
    assert_eq!(fs::read_dir(data).unwrap().count(), 1);
    assert_eq!(
        fs::metadata(&one).unwrap().permissions().mode() & 0o777,
        0o700
    );
    for name in ["settings.json", "auth.json"] {
        assert_eq!(
            fs::metadata(one.join(name)).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    super::super::check_agent(&one).unwrap();
}

#[test]
fn pi_on_demand_an_empty_agent_that_wins_the_rename_race_is_not_replaced() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path();
    let agent = data.join(AGENT);
    let error = ensure_agent(data, || fs::create_dir(&agent).unwrap()).unwrap_err();
    assert!(error.contains("settings.json"), "{error}");
    assert_eq!(fs::read_dir(&agent).unwrap().count(), 0);
    assert_eq!(fs::read_dir(data).unwrap().count(), 1);
}

#[test]
fn pi_on_demand_start_sweeps_interrupted_staging_without_installing_an_agent() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path();
    let interrupted = data.join(format!("{STAGING}interrupted"));
    fs::create_dir(&interrupted).unwrap();
    fs::write(interrupted.join("settings.json"), "incomplete").unwrap();
    let unrelated = data.join(".operator-notes");
    fs::create_dir(&unrelated).unwrap();

    check_at_start(data, &crate::health::Health::default());
    assert!(!interrupted.exists());
    assert!(!data.join(AGENT).exists());
    assert!(unrelated.is_dir());
    super::super::check_agent(&prepare_agent(data, None).unwrap()).unwrap();
}

#[test]
fn pi_on_demand_invalid_existing_agent_is_untouched_and_named_in_health() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path();
    let agent = prepare_agent(data, None).unwrap();
    let settings = agent.join("settings.json");
    let auth = agent.join("auth.json");
    let before = fs::read(&auth).unwrap();
    fs::write(
        &settings,
        b"{\"compaction\":{\"enabled\":true},\"cacheWarming\":\"off\"}\n",
    )
    .unwrap();
    let invalid = fs::read(&settings).unwrap();
    let health = crate::health::Health::default();
    check_at_start(data, &health);
    assert!(health.report().2["host_errors"][AGENT]
        .as_str()
        .unwrap()
        .contains(AGENT_INVALID));
    let refusal = prepare_agent(data, Some(&health)).unwrap_err();
    assert_eq!(refusal["error"], "pi_sessions_agent_invalid");
    assert_eq!(fs::read(&settings).unwrap(), invalid);
    assert_eq!(fs::read(&auth).unwrap(), before);
    assert_eq!(fs::read_dir(data).unwrap().count(), 1);

    fs::write(
        &settings,
        b"{\"compaction\":{\"enabled\":false},\"cacheWarming\":\"off\"}\n",
    )
    .unwrap();
    assert_eq!(prepare_agent(data, Some(&health)).unwrap(), agent);
    assert_eq!(
        fs::read_to_string(&settings).unwrap(),
        "{\"compaction\":{\"enabled\":false},\"cacheWarming\":\"off\"}\n"
    );
    assert!(health.report().2["host_errors"][AGENT].is_null());
}

/// The stored folder is looked for by its name in today's tree, under the same checks as
/// one that never moved.
#[test]
fn pi_on_demand_a_session_folder_is_found_after_the_data_folder_moved() {
    let root = tempfile::tempdir().unwrap();
    let old = root.path().canonicalize().unwrap().join("old");
    fs::create_dir(&old).unwrap();
    let paths = choose_paths(&old, "runner:one:1").unwrap();
    fs::write(&paths.session_file, "journal").unwrap();
    let stored = crate::runner::host::PrivateHostPaths {
        holder_id: paths.host_id.clone(),
        session_dir: paths.session_file.parent().unwrap().to_owned(),
    };
    let new = old.with_file_name("new");
    fs::rename(&old, &new).unwrap();

    let found = checked_stored_paths(&new, &stored).unwrap();
    assert_eq!(fs::read_to_string(&found.session_file).unwrap(), "journal");
    assert_eq!(found.host_id, paths.host_id);
    let expected = plan_paths(&new, "runner:one:1").unwrap();
    assert_eq!(found.session_file, expected.session_file);
    assert_eq!(found.launch_dir, expected.launch_dir);
    assert_eq!(
        launch_dir(&new, &stored.session_dir),
        Some(expected.launch_dir)
    );

    let mut other_holder = stored.clone();
    other_holder.holder_id = "pi-demo".into();
    assert!(checked_stored_paths(&new, &other_holder)
        .is_err_and(|error| error.kind() != io::ErrorKind::NotFound));
    // A link in the folder's place leads out of the tree.
    let folder = found.session_file.parent().unwrap();
    let outside = new.join("outside");
    fs::rename(folder, &outside).unwrap();
    std::os::unix::fs::symlink(&outside, folder).unwrap();
    assert!(checked_stored_paths(&new, &stored)
        .is_err_and(|error| error.kind() != io::ErrorKind::NotFound));
    fs::remove_file(folder).unwrap();
    assert!(checked_stored_paths(&new, &stored)
        .is_err_and(|error| error.kind() == io::ErrorKind::NotFound));
}

fn command(data: &Path, path: &SessionPaths) -> SessionLaunch {
    SessionLaunch {
        executable: data.join("stand-in-pi"),
        node_dir: data.join("node"),
        home: data.to_owned(),
        session_file: path.session_file.clone(),
        extensions: vec![],
        env: vec![],
    }
}

#[tokio::test]
async fn pi_on_demand_paths_prepare_two_launches_without_touching_the_journals() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().canonicalize().unwrap();
    let alias = data.join("module-alias");
    std::os::unix::fs::symlink(&data, &alias).unwrap();
    let a = choose_paths(&alias, "runner:one:lineage").unwrap();
    let b = choose_paths(&alias, "runner:two:lineage").unwrap();
    assert_eq!(
        a.host_id,
        "pi-session.ca47992e180f02c60f92322bd90bb7ca75076834"
    );
    let agent = prepare_agent(&alias, None).unwrap();
    fs::write(data.join("stand-in-pi"), "not executed").unwrap();
    fs::create_dir(data.join("node")).unwrap();
    let a_cwd = data.join("project one");
    let b_cwd = data.join("project-twö");
    for cwd in [&a_cwd, &b_cwd] {
        fs::create_dir(cwd).unwrap();
    }

    assert_ne!(a.session_file, b.session_file);
    assert_eq!(agent, data.join("pi-sessions-agent"));
    for (paths, stub) in [(&a, "first old log"), (&b, "second old log")] {
        fs::create_dir(&paths.launch_dir).unwrap();
        fs::write(paths.launch_dir.join("stderr.log"), stub).unwrap();
        assert!(!paths.session_file.exists());
    }
    // Preparation does not parse a header, even when a file already exists on a relaunch.
    fs::write(&b.session_file, "journal bytes").unwrap();
    let (one, two) = tokio::join!(
        prepare_held_session(
            command(&data, &a),
            a_cwd.clone(),
            agent.clone(),
            a.launch_dir.clone()
        ),
        prepare_held_session(
            command(&data, &b),
            b_cwd.clone(),
            agent.clone(),
            b.launch_dir.clone()
        ),
    );
    for (prepared, paths, cwd, stub) in [
        (one.unwrap(), a, a_cwd, "first old log"),
        (two.unwrap(), b, b_cwd, "second old log"),
    ] {
        let hash = paths
            .session_file
            .parent()
            .unwrap()
            .file_name()
            .unwrap()
            .to_str()
            .unwrap();
        assert_eq!(hash.len(), 64);
        assert_eq!(paths.host_id, format!("pi-session.{}", &hash[..40]));
        assert_eq!(
            paths.session_file,
            data.join("pi-sessions").join(hash).join("session.jsonl")
        );
        assert_eq!(paths.launch_dir, data.join("pi-session-launch").join(hash));
        assert_eq!(prepared.session_file, paths.session_file);
        assert_eq!(
            prepared.arguments,
            [
                "--mode",
                "rpc",
                "--session",
                paths.session_file.to_str().unwrap(),
                "--no-extensions",
                "--no-context-files",
                "--no-skills",
                "--no-prompt-templates",
                "--no-approve",
                "--offline"
            ]
        );
        assert_eq!(prepared.working_dir, cwd);
        assert!(prepared.env.contains(&(
            "PI_CODING_AGENT_DIR".into(),
            agent.to_str().unwrap().to_owned()
        )));
        assert_eq!(prepared.stderr_log, paths.launch_dir.join("stderr.log"));
        assert!(!prepared.stderr_log.exists());
        assert_eq!(
            fs::read_to_string(paths.launch_dir.join("stderr.previous.log")).unwrap(),
            stub
        );
        let artifacts: Vec<_> = fs::read_dir(paths.session_file.parent().unwrap())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        if stub == "first old log" {
            assert!(artifacts.is_empty());
        } else {
            assert_eq!(artifacts, ["session.jsonl"]);
            assert_eq!(
                fs::read_to_string(paths.session_file).unwrap(),
                "journal bytes"
            );
        }
    }
    assert!(!super::super::inventory(&data).exists());
}

#[tokio::test]
async fn pi_on_demand_preparation_requires_the_session_folder_and_separates_logs() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().canonicalize().unwrap();
    let paths = choose_paths(&data, "runner:new:lineage").unwrap();
    let agent = prepare_agent(&data, None).unwrap();
    fs::write(data.join("stand-in-pi"), "not executed").unwrap();
    fs::create_dir(data.join("node")).unwrap();
    let parent = paths.session_file.parent().unwrap();
    fs::remove_dir(parent).unwrap();
    assert!(prepare_held_session(
        command(&data, &paths),
        data.clone(),
        agent.clone(),
        paths.launch_dir.clone()
    )
    .await
    .is_err());
    assert!(!paths.launch_dir.exists());
    fs::create_dir(parent).unwrap();
    let wrong_workdir = data.join("stand-in-pi");
    assert!(prepare_held_session(
        command(&data, &paths),
        wrong_workdir,
        agent.clone(),
        paths.launch_dir.clone()
    )
    .await
    .is_err());
    assert!(!paths.launch_dir.exists());
    let overlap = parent.join("logs");
    assert!(
        prepare_held_session(command(&data, &paths), data.clone(), agent, overlap.clone())
            .await
            .is_err()
    );
    assert!(!overlap.exists());
}

#[test]
fn pi_on_demand_path_selection_refuses_a_symlinked_tree_or_key_folder() {
    use std::os::unix::fs::symlink;

    let root = tempfile::tempdir().unwrap();
    let data = root.path();
    let outside = data.join("outside");
    fs::create_dir(&outside).unwrap();
    let tree = data.join("pi-sessions");
    symlink(&outside, &tree).unwrap();
    let key = "runner:one:lineage";
    assert_eq!(
        choose_paths(data, key).unwrap_err().kind(),
        io::ErrorKind::AlreadyExists
    );
    assert_eq!(fs::read_dir(&outside).unwrap().count(), 0);

    fs::remove_file(&tree).unwrap();
    let chosen = choose_paths(data, key).unwrap();
    let folder = chosen.session_file.parent().unwrap();
    fs::remove_dir(folder).unwrap();
    symlink(&outside, folder).unwrap();
    assert_eq!(
        choose_paths(data, key).unwrap_err().kind(),
        io::ErrorKind::AlreadyExists
    );
    assert_eq!(fs::read_dir(&outside).unwrap().count(), 0);
}
