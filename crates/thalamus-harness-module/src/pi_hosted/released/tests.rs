use super::*;

fn head(dir: &Path, name: &str) -> HeadRecord {
    let file = dir.join(format!("{name}.jsonl"));
    let header = serde_json::json!({"type":"session","version":3,"id":name,
        "timestamp":"2026-10-30T00:00:00.000Z","cwd":"/work"});
    std::fs::write(&file, format!("{header}\n")).unwrap();
    HeadRecord {
        name: name.into(),
        session_file: file,
        agent_dir: dir.join("agent"),
    }
}

fn listing(heads: &[&HeadRecord]) -> BTreeMap<String, HeadRecord> {
    heads
        .iter()
        .map(|head| (head.name.clone(), (*head).clone()))
        .collect()
}

/// A released chat's head stays out of the listing the supervisor runs, whether the module
/// remembers the release or finds the chat erased after a restart, until its owner asks
/// for the chat again.
#[test]
fn a_released_head_stays_stopped_until_its_owner_adopts_it_again() {
    let dir = tempfile::tempdir().unwrap();
    let (kept, gone) = (head(dir.path(), "kept"), head(dir.path(), "gone"));
    let chat = reference(&gone.session_file).unwrap();
    let running = |releases: &Releases, erased: bool| {
        let mut listed = listing(&[&kept, &gone]);
        let released = exclude(&mut listed, releases, |reference| {
            erased && reference == chat
        });
        let left: Vec<_> = listed.into_keys().collect();
        (left, released)
    };
    let both = || vec!["gone".to_owned(), "kept".to_owned()];
    let one = || {
        (
            vec!["kept".to_owned()],
            BTreeMap::from([("gone".to_owned(), gone.session_file.clone())]),
        )
    };

    let releases = Releases::default();
    assert_eq!(running(&releases, false).0, both());
    releases.stop(&chat);
    assert_eq!(
        running(&releases, false),
        one(),
        "it stops before the erase"
    );
    assert_eq!(running(&releases, true), one());
    assert_eq!(
        running(&Releases::default(), true),
        one(),
        "after a restart"
    );

    releases.adopt(&chat);
    assert!(releases.adopting(&chat));
    assert_eq!(running(&releases, true).0, both());
    releases.stop(&chat);
    assert!(!releases.adopting(&chat), "a second release holds again");
    assert_eq!(running(&releases, false), one());
}

/// `pi-head list` names a released head from the file the module keeps beside the listing,
/// never one that was listed anew on another session file since.
#[test]
fn the_released_heads_are_kept_for_the_list_command() {
    let dir = tempfile::tempdir().unwrap();
    let (kept, gone) = (head(dir.path(), "kept"), head(dir.path(), "gone"));
    let folder = dir.path().join("hosted-heads");
    put(&folder, &kept);
    put(&folder, &gone);
    let released = BTreeMap::from([(gone.name.clone(), gone.session_file.clone())]);
    save(&folder, &released).unwrap();
    let (records, problems) = super::super::read_records(&folder);
    assert_eq!((records.len(), problems.len()), (2, 0));
    assert_eq!(saved(&folder, &records), ["gone"]);
    assert!(hint("gone").contains("pi-head remove"));

    let mut elsewhere = records.clone();
    elsewhere.get_mut("gone").unwrap().session_file = kept.session_file.clone();
    assert!(saved(&folder, &elsewhere).is_empty());
    save(&folder, &BTreeMap::new()).unwrap();
    assert!(saved(&folder, &records).is_empty());
    save(&folder, &BTreeMap::new()).unwrap();
}

fn put(folder: &Path, head: &HeadRecord) {
    super::super::put(folder, head).unwrap();
}

/// The person who listed a head isn't told of a fault: its chat was released on purpose.
#[test]
fn a_released_head_is_a_fact_on_health_and_no_fault() {
    let health = crate::health::Health::default();
    let before = health.report().0;
    assert!(health.released_pi_heads(vec!["gone".into()]));
    assert!(!health.released_pi_heads(vec!["gone".into()]), "no change");
    let (status, detail, metrics) = health.report();
    assert_eq!(status, before);
    assert!(!detail.unwrap_or_default().contains("gone"));
    assert_eq!(metrics["released_pi_heads"]["gone"], hint("gone"));
    assert_eq!(health.host_error("pi-head:gone"), None);
    health.released_pi_heads(Vec::new());
    assert!(health.report().2.get("released_pi_heads").is_none());
}
