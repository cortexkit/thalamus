//! Copies of the catalog's files that stay under one path while a program runs.

use super::{split_model, FactsFile, Paths};
use crate::private_fs;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    io::{self, Read},
    path::{Path, PathBuf},
    sync::Mutex,
};
use thalamus_holder::record::write_private_atomically;

pub(crate) const MODELS: &str = "models.json";
pub(crate) const FACTS: &str = "model-facts.json";

/// The providers whose models the paid ones (`anthropic-platform` and the like) copy.
const VENDORS: [&str; 3] = ["anthropic", "openai", "google"];

/// OpenCode ignores this member of a provider. It changes with the facts file, so OpenCode
/// sees a changed list and has its sign-in plugins look at that file again.
const FACTS_MARK: &str = "cortexkit_facts";

/// Bring the files in `folder` up to `latest`, for a server that offers the providers
/// `enabled`, or all with `None`. A file whose content is the same stays as it is, so a
/// change of another provider doesn't reach the server.
pub(crate) fn write(
    folder: &Path,
    latest: &Paths,
    enabled: Option<&BTreeSet<&str>>,
) -> io::Result<Paths> {
    let used = |provider: &str| {
        enabled.is_none_or(|enabled| enabled.contains(provider) || VENDORS.contains(&provider))
    };
    let used_model = |id: &str| split_model(id).is_some_and(|(provider, _)| used(provider));
    let mut facts: FactsFile = serde_json::from_slice(&read(&latest.facts)?)?;
    facts.models.retain(|id, _| used_model(id));
    for models in facts.sign_ins.values_mut() {
        models.retain(|id, _| used_model(id));
    }
    let own_facts = folder.join(FACTS);
    // The plugins read the facts when OpenCode has taken the list, so the facts go first.
    write_facts(&own_facts, &facts)?;
    let mut own = Paths {
        facts: own_facts,
        models: None,
        trust_id: latest.trust_id.clone(),
    };
    if let Some(models) = &latest.models {
        let mut list: Map<String, Value> = serde_json::from_slice(&read(models)?)?;
        list.retain(|provider, _| used(provider));
        if let Some(provider) = list.values_mut().find_map(Value::as_object_mut) {
            let content = (&facts.trust_id, &facts.models, &facts.sign_ins);
            let digest = Sha256::digest(serde_json::to_vec(&content)?);
            let mark: String = digest[..8].iter().map(|b| format!("{b:02x}")).collect();
            provider.insert(FACTS_MARK.into(), mark.into());
        }
        let bytes = serde_json::to_vec(&list)?;
        let file = folder.join(MODELS);
        if read(&file).ok().as_ref() != Some(&bytes) {
            write_private_atomically(&file, &bytes)?;
        }
        own.models = Some(file);
    }
    Ok(own)
}

/// The facts file of every Pi on this computer. Pi has a model list of its own, and its
/// ChatGPT sign-in looks at this file again when it has changed.
const PI_FACTS: &str = "pi-facts.json";

/// Bring the Pis' file up to `latest`, whose folder it is in, and answer its path.
pub(crate) fn write_pi_facts(latest: &Path) -> io::Result<PathBuf> {
    static WRITING: Mutex<()> = Mutex::new(());
    let file = latest.with_file_name(PI_FACTS);
    let facts = serde_json::from_slice(&read(latest)?)?;
    let _writing = WRITING
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    write_facts(&file, &facts)?;
    Ok(file)
}

/// What a Pi started from the shared `latest` gets.
#[cfg(all(test, target_os = "linux"))]
pub(crate) fn pi_paths(latest: &Paths) -> Paths {
    Paths {
        facts: latest.facts.with_file_name(PI_FACTS),
        ..latest.clone()
    }
}

/// As [`write_pi_facts`], once a Pi was given the file.
pub(super) fn follow_pi_facts(latest: &Path) -> io::Result<()> {
    match std::fs::symlink_metadata(latest.with_file_name(PI_FACTS)) {
        Ok(_) => write_pi_facts(latest).map(drop),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

/// Replace the facts in `file` unless they are the same, or newer: a launch that began before
/// a refresh can end after it.
fn write_facts(file: &Path, facts: &FactsFile) -> io::Result<()> {
    let before = match read(file) {
        Ok(bytes) => Some(bytes),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error),
    };
    let before = before.and_then(|bytes| serde_json::from_slice::<FactsFile>(&bytes).ok());
    let keep = before.is_some_and(|before| {
        before.same_facts(facts)
            // Versions only grow within one trust period.
            || before.trust_id == facts.trust_id && before.catalog_version > facts.catalog_version
    });
    if keep {
        return Ok(());
    }
    write_private_atomically(file, &serde_json::to_vec(facts)?)
}

fn read(path: &Path) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    private_fs::open_regular(path)?.read_to_end(&mut bytes)?;
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::time::SystemTime;

    fn publish(folder: &Path, name: &str, limit: u64, kimi: Value, other: Value) -> Paths {
        let facts = json!({"schema": 1, "trust_id": "t", "catalog_version": limit,
            "resolved_at_ms": 1, "models": {"openai/gpt": {"limit": {"context": limit}},
            "other/x": other}, "sign_ins": {"chatgpt": {"openai/gpt": {}, "other/x": {}}}});
        let models = json!({"openai": {"models": {"gpt": {}}}, "kimi": {"models": kimi},
            "other": {"models": {"x": other}}});
        let write = |kind: &str, value: Value| {
            let path = folder.join(format!("{kind}-{name}"));
            std::fs::write(&path, value.to_string()).unwrap();
            path
        };
        Paths {
            facts: write("facts", facts),
            models: Some(write("models", models)),
            trust_id: Some("t".into()),
        }
    }

    #[test]
    fn a_server_gets_what_it_uses_and_only_that_changes_its_files() {
        let shared = tempfile::tempdir().unwrap();
        let own = tempfile::tempdir().unwrap();
        let enabled = BTreeSet::from(["kimi"]);
        let put = |latest: &Paths| write(own.path(), latest, Some(&enabled)).unwrap();
        let json = |path: &Path| -> Value { serde_json::from_slice(&read(path).unwrap()).unwrap() };
        let times = |paths: &Paths| {
            [&paths.facts, paths.models.as_ref().unwrap()]
                .map(|path| path.metadata().unwrap().modified().unwrap())
        };
        let old = |paths: &Paths| {
            for path in [&paths.facts, paths.models.as_ref().unwrap()] {
                let file = std::fs::File::options().write(true).open(path).unwrap();
                file.set_modified(SystemTime::UNIX_EPOCH).unwrap();
            }
        };

        let first = publish(shared.path(), "1", 10, json!({"k3": {}}), json!({}));
        let paths = put(&first);
        assert_eq!(paths.trust_id.as_deref(), Some("t"));
        let list = json(paths.models.as_ref().unwrap());
        let providers: Vec<_> = list.as_object().unwrap().keys().collect();
        assert_eq!(
            providers,
            ["kimi", "openai"],
            "a paid provider copies openai's models"
        );
        let facts = json(&paths.facts);
        assert_eq!(
            facts["models"],
            json!({"openai/gpt": {"limit": {"context": 10}}})
        );
        assert_eq!(facts["sign_ins"], json!({"chatgpt": {"openai/gpt": {}}}));

        // A provider that the server doesn't offer changes.
        old(&paths);
        let before = times(&paths);
        put(&publish(
            shared.path(),
            "2",
            10,
            json!({"k3": {}}),
            json!({"new": 1}),
        ));
        assert_eq!(times(&paths), before);

        // A new model of an offered one: only the list changes.
        put(&publish(
            shared.path(),
            "3",
            10,
            json!({"k3": {}, "k4": {}}),
            json!({}),
        ));
        let newer = json(paths.models.as_ref().unwrap());
        assert!(newer["kimi"]["models"]["k4"].is_object());
        assert_eq!(
            (times(&paths)[0], times(&paths)[1] == before[1]),
            (before[0], false)
        );

        // Only the facts change, and still the list does: that is what the plugins wait for.
        put(&publish(
            shared.path(),
            "4",
            20,
            json!({"k3": {}, "k4": {}}),
            json!({}),
        ));
        let marked = json(paths.models.as_ref().unwrap());
        assert_eq!(
            json(&paths.facts)["models"]["openai/gpt"]["limit"]["context"],
            20
        );
        assert_ne!(marked, newer);
        let without_mark = |mut list: Value| {
            list["kimi"].as_object_mut().unwrap().remove(FACTS_MARK);
            list
        };
        assert_eq!(without_mark(marked), without_mark(newer));
    }

    #[test]
    fn running_pis_keep_one_facts_file_that_only_newer_facts_replace() {
        let shared = tempfile::tempdir().unwrap();
        let version =
            |name: &str, limit| publish(shared.path(), name, limit, json!({}), json!({})).facts;
        let limit = |file: &Path| {
            let facts: Value = serde_json::from_slice(&read(file).unwrap()).unwrap();
            facts["models"]["openai/gpt"]["limit"]["context"].clone()
        };
        let (first, newer) = (version("1", 10), version("2", 20));
        follow_pi_facts(&first).unwrap();
        assert!(!shared.path().join(PI_FACTS).exists(), "no Pi was started");

        let file = write_pi_facts(&first).unwrap();
        assert_eq!(limit(&file), 10);
        follow_pi_facts(&newer).unwrap();
        assert_eq!(limit(&file), 20);
        assert_eq!(write_pi_facts(&first).unwrap(), file);
        assert_eq!(limit(&file), 20, "a late launch brings no older facts back");

        // After a withdrawal the catalog can count anew.
        let text = String::from_utf8(read(&first).unwrap()).unwrap();
        let next = shared.path().join("facts-next");
        std::fs::write(&next, text.replace("\"t\"", "\"next\"")).unwrap();
        follow_pi_facts(&next).unwrap();
        assert_eq!(limit(&file), 10);
    }

    #[cfg(unix)]
    #[test]
    fn a_late_pi_launch_does_not_replace_unreadable_facts() {
        let shared = tempfile::tempdir().unwrap();
        let old = publish(shared.path(), "1", 10, json!({}), json!({}));
        let new = publish(shared.path(), "2", 20, json!({}), json!({}));
        let file = shared.path().join(PI_FACTS);
        // The private reader refuses a final symlink, but atomic rename could replace it.
        std::os::unix::fs::symlink(&new.facts, &file).unwrap();
        assert!(write_pi_facts(&old.facts).is_err());
        assert_eq!(std::fs::read_link(&file).unwrap(), new.facts);
        std::fs::remove_file(&file).unwrap();
        std::fs::copy(&new.facts, &file).unwrap();
        write_pi_facts(&old.facts).unwrap();
        assert_eq!(
            std::fs::read(file).unwrap(),
            std::fs::read(new.facts).unwrap()
        );
    }

    #[test]
    fn a_server_that_offers_every_provider_gets_the_whole_list() {
        let shared = tempfile::tempdir().unwrap();
        let own = tempfile::tempdir().unwrap();
        let latest = publish(shared.path(), "1", 10, json!({}), json!({}));
        let paths = write(own.path(), &latest, None).unwrap();
        let list: Map<String, Value> =
            serde_json::from_slice(&read(paths.models.as_ref().unwrap()).unwrap()).unwrap();
        assert_eq!(list.len(), 3);
        let no_list = Paths {
            models: None,
            ..latest
        };
        assert_eq!(write(own.path(), &no_list, None).unwrap().models, None);
    }
}
