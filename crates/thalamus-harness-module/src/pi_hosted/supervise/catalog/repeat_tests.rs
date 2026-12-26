//! When Pi's list is read again: against a stand-in Pi under a real holder, which answers with
//! the file `models` beside it and notes each start in `starts`, and against stand-in RPC pipes
//! of the Pis that already run.

use super::*;
use crate::{
    management::OpenModel,
    pi_head::{launch_hash, Model, PiHeadHost},
    pi_hosted::{
        rpc::tests::{model, FakePi},
        tests::{home_with, settings, Layout},
    },
};
use serde_json::json;
use std::path::PathBuf;
use thalamus_harness::contract::SessionId;

const WAIT: Duration = Duration::from_secs(60);
const CHANGED: &str = "cortexkit:thalamus:models-changed:v1";
const LISTING_PI: &str = r#"#!/bin/sh
here=$(/usr/bin/dirname "$0")
echo $$ >> "$here/starts"
while IFS= read -r line; do
  case "$line" in
    *'"get_available_models"'*)
      id=${line#*\"id\":\"}
      id=${id%%\"*}
      if [ -e "$here/broken" ]; then
        printf '{"type":"response","id":"%s","command":"get_available_models","success":false,"error":"broken"}\n' "$id"
      else
        printf '{"type":"response","id":"%s","command":"get_available_models","success":true,"data":{"models":%s}}\n' "$id" "$(/bin/cat "$here/models")"
      fi ;;
  esac
done
"#;

async fn until(what: &str, mut check: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + WAIT;
    while !check() {
        assert!(tokio::time::Instant::now() < deadline, "no {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

struct Rig {
    layout: Layout,
    _home: tempfile::TempDir,
    settings: Arc<Settings>,
    state: Arc<State>,
    halt: watch::Sender<Halt>,
}

impl Rig {
    fn new(catalog_every: Duration) -> Self {
        crate::holder_launch::image().expect("holder image");
        let layout = Layout::new("demo");
        let (home_dir, home) = home_with(json!(["../../auth/@cortexkit/pi-anthropic-auth"]));
        let mut settings = settings(&layout, &home, Some("012345678"));
        settings.catalog_every = catalog_every;
        for folder in ["bin", "node"] {
            std::fs::create_dir_all(layout.root.join(folder)).unwrap();
        }
        thalamus_harness::test_support::write_executable(
            &settings.hosted.pi,
            LISTING_PI.as_bytes(),
        )
        .unwrap();
        let extension = layout.data.join("pi-extension-012345678");
        std::fs::create_dir_all(&extension).unwrap();
        for entry in ["index.ts", "catalog.ts"] {
            std::fs::write(extension.join(entry), "export default () => {};\n").unwrap();
        }
        let rig = Self {
            layout,
            _home: home_dir,
            settings: Arc::new(settings),
            state: Arc::new(State::new(|harness| harness == HARNESS)),
            halt: watch::channel(Halt::Run).0,
        };
        rig.lists(&["old"]);
        rig
    }

    fn beside_pi(&self, name: &str) -> PathBuf {
        self.layout.root.join("bin").join(name)
    }

    /// The models that the Pi started for the list offers from now on.
    fn lists(&self, ids: &[&str]) {
        let rows: Vec<_> = ids.iter().map(|id| model("test", id)).collect();
        let next = self.beside_pi("models.next");
        std::fs::write(&next, json!(rows).to_string()).unwrap();
        std::fs::rename(next, self.beside_pi("models")).unwrap();
    }

    fn starts(&self) -> usize {
        std::fs::read_to_string(self.beside_pi("starts")).map_or(0, |starts| starts.lines().count())
    }

    fn watch(&self) -> tokio::task::JoinHandle<()> {
        tokio::spawn(super::watch(
            self.settings.clone(),
            self.state.clone(),
            self.halt.subscribe(),
        ))
    }

    async fn stop(&self, watching: tokio::task::JoinHandle<()>) {
        self.halt.send_replace(Halt::Stop);
        tokio::time::timeout(WAIT, watching).await.unwrap().unwrap();
    }

    fn published(&self) -> Value {
        super::tests::pi_list(&self.state)
    }

    async fn publishes(&self, ids: &[&str]) {
        let expected = json!([{"provider": "test", "models": ids}]);
        until(&format!("list {ids:?}"), || self.published() == expected).await;
    }

    /// A running Pi, attached under launch token `token`, that offers `ids`.
    fn running_pi(&self, token: &str, ids: &[&str]) -> FakePi {
        let host: &Arc<PiHeadHost> = &self.settings.host;
        let pi = FakePi::start();
        offers(&pi, ids);
        let session = SessionId(token.into());
        let runs = Model {
            model: OpenModel {
                provider: "test".into(),
                id: "old".into(),
            },
            context_window: 1000,
            max_output_tokens: Some(200),
        };
        host.attach(token, token, session.clone(), runs).unwrap();
        host.host_pi(token, self.layout.root.join(token), pi.rpc.clone());
        host.bind_launch(token, token, &session, "/project")
            .unwrap();
        pi
    }
}

fn offers(pi: &FakePi, ids: &[&str]) {
    pi.state.lock().unwrap().models = ids.iter().map(|id| model("test", id)).collect();
}

fn say_changed(pi: &FakePi) {
    pi.emit(
        json!({"type": "extension_ui_request", "method": "notify", "notifyType": "info",
        "message": CHANGED}),
    );
}

#[tokio::test(start_paused = true)]
async fn a_list_that_was_read_holds_for_four_hours() {
    let read = Retry::read(READ_AGAIN);
    tokio::time::advance(Duration::from_secs(4 * 60 * 60 - 1)).await;
    assert!(!read.is_due());
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(read.is_due());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn without_a_running_pi_the_list_is_read_again_and_a_failed_read_keeps_it() {
    let rig = Rig::new(Duration::from_millis(300));
    let watching = rig.watch();
    rig.publishes(&["old"]).await;
    rig.lists(&["new", "old"]);
    rig.publishes(&["new", "old"]).await;

    std::fs::write(rig.beside_pi("broken"), "").unwrap();
    rig.lists(&["never"]);
    let before = rig.starts();
    // One start can have read `broken` too late; the second one can't.
    until("failed read", || {
        rig.starts() > before && !rig.settings.data.join(PROBE_ID).exists()
    })
    .await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        rig.published(),
        json!([{"provider": "test", "models": ["new", "old"]}])
    );
    rig.stop(watching).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn while_a_listed_head_runs_it_answers_and_no_pi_is_started_for_the_list() {
    let every = Duration::from_millis(300);
    let rig = Rig::new(every);
    let session_file = std::fs::read_dir(rig.layout.root.join("sessions"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let data = &rig.settings.data;
    let added = crate::pi_hosted::run(
        ["add", "--data", data.to_str().unwrap(), "--name", "demo"]
            .into_iter()
            .chain(["--session-file", session_file.to_str().unwrap()])
            .map(Into::into)
            .collect(),
    );
    assert_eq!(added, 0);
    let head = read_records(&folder(data)).0.remove("demo").unwrap();
    let pi = rig.running_pi("listed", &["old"]);
    let facts = head_facts(
        program_facts(&rig.settings.hosted, &rig.settings.home).unwrap(),
        &head,
        &rig.settings.hosted,
        &rig.settings.home,
        false,
    );
    let mut held = crate::holder_launch::compat::tests::record();
    held.host_id = host_id("demo");
    held.launch_digest = digest::launch_digest(&facts);
    held.digest_algorithm = Some(digest::ALGORITHM.into());
    held.pi = Some(record::PiEntry {
        head: "demo".into(),
        session_file: head.session_file.clone(),
        launch_token_hash: launch_hash("listed"),
    });
    let holders = thalamus_holder::holders_dir(data);
    std::fs::create_dir_all(&holders).unwrap();
    let holder = record::record_path(&holders, &held.host_id);
    record::write_record(&holder, &held).unwrap();

    rig.lists(&["from-another-start"]);
    let watching = rig.watch();
    rig.publishes(&["old"]).await;
    tokio::time::sleep(every * 5).await;
    assert_eq!(rig.starts(), 0, "the running head answers for the list");
    offers(&pi, &["new", "old"]);
    tokio::time::sleep(every).await;
    say_changed(&pi);
    rig.publishes(&["new", "old"]).await;
    assert_eq!(rig.starts(), 0, "the running head was asked again");

    std::fs::remove_file(&holder).unwrap();
    rig.publishes(&["from-another-start"]).await;
    rig.stop(watching).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_the_chats_pis_learn_starts_one_pi_for_the_list_and_not_again_for_the_same() {
    let rig = Rig::new(READ_AGAIN);
    let chats = [
        rig.running_pi("chat-one", &["old"]),
        rig.running_pi("chat-two", &["old"]),
    ];
    let watching = rig.watch();
    rig.publishes(&["old"]).await;
    assert_eq!(rig.starts(), 1);

    // The Pi started for the list knows one of the two new models.
    rig.lists(&["new", "old"]);
    for pi in &chats {
        offers(pi, &["old", "new", "only-in-chats"]);
        say_changed(pi);
    }
    rig.publishes(&["new", "old"]).await;
    let quiet = || tokio::time::sleep(Duration::from_secs(1));
    quiet().await;
    assert_eq!(rig.starts(), 2, "both chats learned the same");
    for pi in &chats {
        say_changed(pi);
    }
    quiet().await;
    assert_eq!(rig.starts(), 2, "the same models were asked for already");

    rig.lists(&["new", "newer", "old"]);
    offers(&chats[1], &["old", "new", "newer"]);
    say_changed(&chats[1]);
    rig.publishes(&["new", "newer", "old"]).await;
    assert_eq!(rig.starts(), 3);
    rig.stop(watching).await;
}

/// Somebody without a running Pi adds a key: Pi's list is read again at once, not hours later.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_login_starts_a_pi_for_the_list_and_other_news_of_the_vault_doesnt() {
    use crate::vault_relay::{stand_in::StandIn, vault::Service, Relay};
    let mut rig = Rig::new(READ_AGAIN);
    let vault = StandIn::new();
    let relay = Relay::start(&rig.settings.data, vault.clone()).unwrap();
    let settings = Arc::get_mut(&mut rig.settings).unwrap();
    settings.vault_relay = Some(HostVault::Relay(relay.hosted()));
    let packages = ["anthropic-auth", "claustrum-auth"].map(|id| {
        let package = rig.layout.root.join(id);
        std::fs::create_dir_all(&package).unwrap();
        package
    });
    settings.hosted.plugins = Some(packages.to_vec());
    let rows = |change: &dyn Fn(&mut Vec<Value>)| {
        let mut listing = vault.listing.lock().unwrap();
        let mut body: Value = serde_json::from_str(&listing).unwrap();
        change(body["result"]["credentials"].as_array_mut().unwrap());
        *listing = body.to_string();
    };
    let key = json!({"id": "apikey:new", "type": "apikey", "auth_method": "apikey",
        "categories": ["llm-provider"], "provider_ids": ["openai-platform"], "record_version": 1});
    let notice = |view: &str| vault.notify(Service::Claustrum, &json!({"view": view}).to_string());

    let watching = rig.watch();
    rig.publishes(&["old"]).await;
    until("watch", || vault.open_watches(Service::Claustrum) == 1).await;
    // A refreshed login and one of a plugin that this Pi doesn't load change nothing.
    rows(&|rows| {
        rows[0]["record_version"] = json!(99);
        rows.retain(|row| row["refresh_adapter"] != "openai");
    });
    notice("refreshed");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(rig.starts(), 1);

    rig.lists(&["new", "old"]);
    rows(&|rows| rows.push(key.clone()));
    notice("added");
    rig.publishes(&["new", "old"]).await;
    assert_eq!(rig.starts(), 2);

    // One that is added while the vault can't be watched is found once it can.
    rig.lists(&["old"]);
    rows(&|rows| rows.retain(|row| row["id"] != "apikey:new"));
    vault.end_watches(Service::Claustrum, crate::vault_relay::vault::End::Lost);
    rig.publishes(&["old"]).await;
    assert_eq!(rig.starts(), 3);
    rig.stop(watching).await;
}

/// The online list as pi.dev answers it, with one model that no released Pi has.
pub(crate) fn write_online_list(folder: &std::path::Path) {
    let later = json!({"id": "deepseek-released-later", "name": "Released later",
        "api": "openai-completions", "baseUrl": "https://api.deepseek.com", "reasoning": false,
        "input": ["text"], "cost": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0},
        "contextWindow": 8192, "maxTokens": 1024});
    std::fs::write(
        folder.join("deepseek.json"),
        json!({"models": [later]}).to_string(),
    )
    .unwrap();
}

/// A sign-in package that puts the stand-in for pi.dev into the Pi that loads it.
pub(crate) fn online_package(folder: &std::path::Path) -> PathBuf {
    let package = folder.join("package");
    std::fs::create_dir(&package).unwrap();
    std::fs::write(
        package.join("package.json"),
        json!({"name": "online", "type": "module", "pi": {"extensions": ["./index.mjs"]}})
            .to_string(),
    )
    .unwrap();
    std::fs::write(package.join("index.mjs"), include_str!("online-models.mjs")).unwrap();
    package.canonicalize().unwrap()
}

pub(crate) const DEEPSEEK_LOGIN: &str = "cortexkit-claustrum-auth-v1-deepseek";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs real Pi 1.12.0 (PI_BIN), Node and THALAMUS_TEST_HOLDER_IMAGE; no credentials or network"]
async fn real_pi_started_for_its_list_offers_a_model_released_after_it() {
    let layout = Layout::new("demo");
    let home = layout.root.join("home");
    std::fs::create_dir(&home).unwrap();
    let mut settings = settings(&layout, &home, Some("012345678"));
    let extension = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../pi-extension/thalamus")
        .canonicalize()
        .unwrap();
    std::os::unix::fs::symlink(&extension, layout.data.join("pi-extension-012345678")).unwrap();
    settings.hosted.pi = std::fs::canonicalize(std::env::var_os("PI_BIN").unwrap()).unwrap();
    settings.hosted.node = std::env::split_paths(&std::env::var_os("PATH").unwrap())
        .find(|dir| dir.join("node").is_file())
        .unwrap();
    let online = layout.root.join("pi.dev");
    std::fs::create_dir(&online).unwrap();
    write_online_list(&online);
    settings.hosted.plugins = Some(vec![online_package(&layout.root)]);
    settings.hosted.env.extend(
        [
            ("ONLINE_MODELS", online.to_str().unwrap()),
            ("ONLINE_MODELS_TAKEN", "deepseek"),
            ("PI_SKIP_VERSION_CHECK", "1"),
            ("PI_TELEMETRY", "0"),
        ]
        .map(|(name, value)| (name.to_owned(), value.to_owned())),
    );
    let agent = crate::pi_hosted::sessions::prepare_agent(&settings.data, None).unwrap();
    let auth = agent.join("auth.json");
    let mut logins: Value = serde_json::from_slice(&std::fs::read(&auth).unwrap()).unwrap();
    logins["deepseek"] = json!({"type": "api_key", "key": DEEPSEEK_LOGIN});
    std::fs::write(&auth, logins.to_string()).unwrap();

    let (_halt, mut stop) = watch::channel(Halt::Run);
    let ids = |rows: Vec<Value>| -> Vec<String> {
        rows.iter()
            .filter(|row| row["provider"] == "deepseek")
            .map(|row| row["id"].as_str().unwrap().to_owned())
            .collect()
    };
    let later = "deepseek-released-later".to_owned();
    settings.hosted.env.insert("PI_OFFLINE".into(), "1".into());
    let offline = one_shot(&settings, &settings.hosted, None, &mut stop).await;
    let offline = ids(offline.unwrap());
    assert!(
        !offline.is_empty() && !offline.contains(&later),
        "{offline:?}"
    );
    assert!(!online.join("asked").exists(), "PI_OFFLINE was ignored");

    settings.hosted.env.remove("PI_OFFLINE");
    let found = one_shot(&settings, &settings.hosted, None, &mut stop).await;
    let found = ids(found.unwrap());
    let read = |file: PathBuf| std::fs::read_to_string(file).unwrap_or_default();
    assert!(
        found.contains(&later),
        "{found:?}; Pi asked for: {}; it keeps: {}",
        read(online.join("asked")),
        read(agent.join("models-store.json"))
    );
    assert!(offline.iter().all(|id| found.contains(id)), "{found:?}");

    // Behind a firewall that drops the requests, Pi still lists what it has, in time.
    std::fs::remove_file(agent.join("models-store.json")).unwrap();
    std::fs::remove_file(online.join("asked")).unwrap();
    settings
        .hosted
        .env
        .insert("ONLINE_MODELS_SILENT".into(), "1".into());
    let started = std::time::Instant::now();
    let silent = one_shot(&settings, &settings.hosted, None, &mut stop).await;
    assert_eq!(ids(silent.unwrap()), offline);
    assert!(online.join("asked").exists());
    eprintln!("listed after {:?}", started.elapsed());
}

/// The Pi started for the list has ended, so nothing keeps the person's Pi from being removed,
/// and the reader of the list doesn't bring it back.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_persons_pi_can_be_removed_while_its_list_holds() {
    use crate::{
        config::HostedHeadsConfig, harness_install::download_tests::Registry,
        harness_ops::tests::Rig as Person, harness_programs::Programs,
    };

    crate::holder_launch::image().expect("holder image");
    let npm = Registry::start().await;
    let person = Person::searching(
        json!({"pi": {"default": "1.11.0", "sign_ins": [npm.pi_sign_ins("1", "*")],
            "versions": [{"version": "1.11.0", "label": "verified"}]}}),
        &["bin"],
    );
    person.npm_pi(".", "1.11.0", "v24.1.0");
    let programs = Programs::new(person.reader.clone());
    let layout = Layout::new("demo");
    let (_home, home) = home_with(json!([]));
    let mut settings = settings(&layout, &home, None);
    settings.catalog_every = READ_AGAIN;
    settings.data = programs.root().to_owned();
    settings.persons = Some(programs.pi.clone());
    settings.hosted = HostedHeadsConfig {
        found: Some(Default::default()),
        plugins: Some(Vec::new()),
        ..Default::default()
    };
    let (halt, halted) = watch::channel(Halt::Run);
    let state = Arc::new(State::new(|harness| harness == HARNESS));
    programs.pi.need().unwrap();
    let watching = tokio::spawn(super::watch(Arc::new(settings), state, halted));
    tokio::time::timeout(WAIT, programs.pi.list_read())
        .await
        .unwrap();
    assert!(programs.pi.is_set_up());
    programs.pi.remove().await.unwrap();
    // It looks again at once after a removal.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!programs.pi.needed() && !programs.pi.is_set_up());
    halt.send_replace(Halt::Stop);
    tokio::time::timeout(WAIT, watching).await.unwrap().unwrap();
}
