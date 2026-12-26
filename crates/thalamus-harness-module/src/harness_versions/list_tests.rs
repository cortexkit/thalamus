use std::{fs, path::Path};

use cortexkit_trust::TrustRoot;
use ed25519_dalek::{Signer, SigningKey};
use jiff::Timestamp;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::{
    high_water::{CACHE_FILE, HIGH_WATER_FILE},
    DefaultRefusal, Harness, Label, ListError, ListState, Trust,
};

pub(crate) const BUNDLE: &[u8] =
    include_bytes!("../../tests/fixtures/harness-versions/bundled-envelope.json");
pub(super) const BUNDLE_DIGEST: &str =
    "6e8c11c9fed44e41ecde8cd99d978f2e21022bc3e0ce6f5b457a233a1613a476";
const SIGNER_ID: &str = "3d4017c3e843895a";
const ROOT_ID: &str = "fixture-root";

// Existing public test keys from RFC 8032 §7.1, TEST 1 (root) and TEST 2 (signer).
fn root() -> SigningKey {
    SigningKey::from_bytes(b"\x9d\x61\xb1\x9d\xef\xfd\x5a\x60\xba\x84\x4a\xf4\x92\xec\x2c\xc4\x44\x49\xc5\x69\x7b\x32\x69\x19\x70\x3b\xac\x03\x1c\xae\x7f\x60")
}

fn signer() -> SigningKey {
    SigningKey::from_bytes(b"\x4c\xcd\x08\x9b\x28\xff\x96\xda\x9d\xb6\xc3\x46\xec\x11\x4e\x0f\x5b\x8a\x31\x9f\x35\xab\xa6\x24\xda\x8c\xf6\xed\x4f\xb8\xa6\xfb")
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn sign(document: &str, key_id: &str, key: &SigningKey, prefix: &[u8]) -> Vec<u8> {
    let digest = Sha256::digest(document);
    let input = [prefix, &digest[..]].concat();
    serde_json::to_vec(&json!({
        "document": document,
        "key_id": key_id,
        "signature": hex(&key.sign(&input).to_bytes()),
    }))
    .unwrap()
}

pub(super) fn envelope(document: &str) -> Vec<u8> {
    sign(document, SIGNER_ID, &signer(), b"harness-versions/v1\0")
}

pub(super) fn trust(purpose: &str, state: &str, cutoff: Option<(u64, &str)>) -> Trust {
    let (root, bytes) = signed_keys(purpose, state, cutoff);
    Trust::Fleet(Box::new(cortexkit_trust::verify(&bytes, &root).unwrap()))
}

/// A list of keys with one signer, and the root that signed it.
pub(super) fn signed_keys(
    purpose: &str,
    state: &str,
    cutoff: Option<(u64, &str)>,
) -> (TrustRoot, Vec<u8>) {
    let mut entry = json!({
        "purpose": purpose,
        "key_id": SIGNER_ID,
        "public_key": hex(signer().verifying_key().as_bytes()),
        "state": state,
    });
    if let Some((seq, sha256)) = cutoff {
        entry["cutoff"] = json!({"seq":seq, "sha256":sha256});
    }
    let document = json!({
        "format": "cortexkit-keys/v1",
        "seq": 17,
        "issued_at": "2040-01-01T00:00:00Z",
        "keys": [entry],
    });
    let bytes = sign(
        &document.to_string(),
        ROOT_ID,
        &root(),
        b"cortexkit-keys/v1\0",
    );
    let root = TrustRoot {
        key_id: ROOT_ID.into(),
        public_key: root().verifying_key(),
    };
    (root, bytes)
}

pub(crate) fn active() -> Trust {
    trust("harness-versions", "active", None)
}

pub(crate) fn now() -> Timestamp {
    "2040-01-01T00:00:00Z".parse().unwrap()
}

pub(crate) fn expired() -> Timestamp {
    "2040-01-02T00:00:00Z".parse().unwrap()
}

/// When nothing is installed from [`BUNDLE`] any more.
pub(crate) fn too_old() -> Timestamp {
    "2040-04-01T00:00:00Z".parse().unwrap()
}

/// A list with `harnesses`, signed by the key that [`active`] trusts.
pub(crate) fn signed_bundle(harnesses: Value) -> Vec<u8> {
    signed_list(1, harnesses)
}

pub(crate) fn signed_list(seq: u64, harnesses: Value) -> Vec<u8> {
    // Reuse the public RFC 8032 example signer already trusted by the list fixtures.
    let signer = SigningKey::from_bytes(b"\x4c\xcd\x08\x9b\x28\xff\x96\xda\x9d\xb6\xc3\x46\xec\x11\x4e\x0f\x5b\x8a\x31\x9f\x35\xab\xa6\x24\xda\x8c\xf6\xed\x4f\xb8\xa6\xfb");
    let document = json!({
        "format":"harness-versions/v1", "seq":seq, "issued_at":now().to_string(),
        "valid_until":expired().to_string(), "harnesses":harnesses,
    })
    .to_string();
    let digest = Sha256::digest(&document);
    let sig = signer.sign(&[b"harness-versions/v1\0".as_slice(), &digest].concat());
    let signature: String = sig.to_bytes().iter().map(|b| format!("{b:02x}")).collect();
    serde_json::to_vec(
        &json!({"document":document,"key_id":"3d4017c3e843895a","signature":signature}),
    )
    .unwrap()
}

/// OpenCode's four sign-in plugins as the list names them. `file` gives the download of each
/// package, by its name and version. Plugins share some packages, and one has a package of
/// its own inside another.
pub(crate) fn sign_ins(revision: &str, file: impl Fn(&str, &str) -> Value) -> Value {
    sign_ins_for("opencode", revision, file)
}

/// [`sign_ins`] for the plugins of Pi, as one set.
pub(crate) fn pi_sign_ins(revision: &str, file: impl Fn(&str, &str) -> Value) -> Value {
    let mut set = sign_ins_for("pi", revision, file);
    set["min_level"] = json!(3);
    set
}

fn sign_ins_for(host: &str, revision: &str, file: impl Fn(&str, &str) -> Value) -> Value {
    let package = |path: &str, name: &str, version: &str| {
        let mut package = file(name, version);
        package["path"] = json!(path);
        package
    };
    let plugins: Vec<_> = [
        ("anthropic-auth", "2.29.0"),
        ("openai-auth", "1.32.0"),
        ("antigravity-auth", "3.2.14"),
        ("claustrum-auth", "0.6.6"),
    ]
    .into_iter()
    .map(|(plugin, version)| {
        let name = format!("@cortexkit/{host}-{plugin}");
        let folder = format!("node_modules/{name}");
        let mut packages = vec![
            package(&folder, &name, version),
            package("node_modules/jsonc-parser", "jsonc-parser", "3.3.1"),
        ];
        if plugin == "antigravity-auth" {
            // The outer package comes last, as nothing promises an order.
            packages.extend([
                package(
                    "node_modules/@cortexkit/subc-client/node_modules/zod",
                    "zod",
                    "3.0.0",
                ),
                package("node_modules/zod", "zod", "4.6.7"),
                package(
                    "node_modules/@cortexkit/subc-client",
                    "@cortexkit/subc-client",
                    "0.28.0",
                ),
            ]);
        }
        json!({"plugin": plugin, "folder": folder, "packages": packages})
    })
    .collect();
    json!({"revision": revision, "plugins": plugins})
}

fn bundle_wire() -> Value {
    serde_json::from_slice(BUNDLE).unwrap()
}

fn document() -> String {
    bundle_wire()["document"].as_str().unwrap().into()
}

pub(super) fn product_seq(seq: &str) -> String {
    document().replace("\"seq\": 1,", &format!("\"seq\": {seq},"))
}

fn invalid_signature() -> Vec<u8> {
    let mut wire = bundle_wire();
    wire["signature"] = json!("0".repeat(128));
    serde_json::to_vec(&wire).unwrap()
}

/// A module data folder. macOS's temporary folder lies behind a link, which the list's files
/// are never read through.
pub(super) fn data_dir() -> tempfile::TempDir {
    tempfile::tempdir_in(std::env::temp_dir().canonicalize().unwrap()).unwrap()
}

pub(crate) fn boot(dir: &Path, trust: &Trust) -> ListState {
    ListState::open(dir, Some(trust), now(), Some(BUNDLE))
}

fn default(list: &ListState, trust: &Trust, time: Timestamp) -> Result<String, DefaultRefusal> {
    list.eligible_default(Harness::ClaudeCode, "linux-x64", Some(trust), time)
        .map(|default| default.version.to_owned())
}

pub(super) fn files(dir: &Path) -> (Vec<u8>, Vec<u8>) {
    (
        fs::read(dir.join(HIGH_WATER_FILE)).unwrap(),
        fs::read(dir.join(CACHE_FILE)).unwrap(),
    )
}

fn reject(list: &mut ListState, bytes: &[u8], trust: Option<&Trust>, why: &str) {
    let result = list.accept(bytes, trust, now());
    assert!(
        matches!(&result, Err(ListError::Rejected(reason)) if reason.contains(why)),
        "expected {why:?}: {result:?}"
    );
}

#[test]
fn bundled_list_starts_offline_and_persists_exact_document_digest() {
    let dir = data_dir();
    let trust = active();
    let list = boot(dir.path(), &trust);
    assert_eq!(list.held_seq(), Some(1));
    assert_eq!(
        list.label(Harness::ClaudeCode, "2.1.9", Some(&trust)),
        Label::KnownBroken {
            reason: "Exits while reading café"
        }
    );
    assert_eq!(default(&list, &trust, now()).as_deref(), Ok("2.1.10"));
    let (floor, cached) = files(dir.path());
    assert_eq!(
        serde_json::from_slice::<Value>(&floor).unwrap(),
        json!({"seq":1,"sha256":BUNDLE_DIGEST})
    );
    assert_eq!(cached, BUNDLE);
    drop(list);

    let reopened = ListState::open(dir.path(), Some(&trust), now(), None);
    assert_eq!(reopened.revalidate(Some(&trust)).unwrap(), Some(1));
    assert_eq!(default(&reopened, &trust, now()).as_deref(), Ok("2.1.10"));
}

#[test]
fn malformed_outer_envelopes_never_replace_the_cache_or_high_water() {
    let dir = data_dir();
    let trust = active();
    let mut list = boot(dir.path(), &trust);
    let before = files(dir.path());
    let wire = bundle_wire();
    let cases = [
        (b"{\"document\":".to_vec(), "envelope"),
        (serde_json::to_vec(&json!([wire["document"], wire["key_id"], wire["signature"]])).unwrap(), "JSON object"),
        (serde_json::to_vec(&json!({"document": wire["document"], "key_id": SIGNER_ID})).unwrap(), "missing field"),
        (serde_json::to_vec(&json!({"document": wire["document"], "key_id": SIGNER_ID, "signature":wire["signature"], "extra":1})).unwrap(), "unknown field"),
        (format!("{{\"key_id\":\"{SIGNER_ID}\",{}", &wire.to_string()[1..]).into_bytes(), "duplicate field"),
        (serde_json::to_vec(&json!({"document": {}, "key_id": SIGNER_ID, "signature":wire["signature"]})).unwrap(), "invalid type"),
        ([BUNDLE, b"null"].concat(), "trailing"),
        (sign(&document(), "000000000000000g", &signer(), b"harness-versions/v1\0"), "16 hex"),
        (serde_json::to_vec(&json!({"document": wire["document"], "key_id": SIGNER_ID, "signature":"a".repeat(127)})).unwrap(), "128 hex"),
    ];
    for (bytes, why) in cases {
        reject(&mut list, &bytes, Some(&trust), why);
        assert_eq!(files(dir.path()), before);
    }
    assert_eq!(list.held_seq(), Some(1));
}

#[test]
fn signature_and_purpose_are_checked_before_the_product_is_parsed() {
    let dir = data_dir();
    let active = active();
    let wrong_purpose = trust("bot-policy", "active", None);
    let mut list = boot(dir.path(), &active);
    let before = files(dir.path());
    let unknown = sign(
        "not JSON",
        "fedcba9876543210",
        &signer(),
        b"harness-versions/v1\0",
    );
    let wrong_domain = sign("not JSON", SIGNER_ID, &signer(), b"harness-versions/v1");
    reject(&mut list, &unknown, Some(&active), "unknown_key");
    reject(
        &mut list,
        &wrong_domain,
        Some(&wrong_purpose),
        "unknown_key",
    );
    reject(
        &mut list,
        &wrong_domain,
        Some(&active),
        "invalid list signature",
    );
    reject(
        &mut list,
        &envelope("not JSON"),
        Some(&active),
        "document must be a JSON object",
    );
    reject(&mut list, BUNDLE, None, "no key is trusted");
    reject(
        &mut list,
        &invalid_signature(),
        Some(&active),
        "invalid list signature",
    );
    assert_eq!(files(dir.path()), before);
}

#[test]
fn signed_invalid_documents_never_advance_or_replace_the_list() {
    let dir = data_dir();
    let trust = active();
    let mut list = boot(dir.path(), &trust);
    let before = files(dir.path());
    let seq_two = product_seq("2");
    for (text, reason) in [
        (
            seq_two.replace("2040-01-02T00:00:00Z", "2040-01-01T00:00:00Z"),
            "valid_until",
        ),
        (
            seq_two.replace("2040-01-01T00:00:00Z", "2040-01-02T00:00:01Z"),
            "issued_at",
        ),
        (
            seq_two.replace("harness-versions/v1", "harness-versions/v2"),
            "format",
        ),
        (product_seq("1.5"), "seq"),
        (product_seq("2.0"), "seq"),
        (product_seq("2e0"), "seq"),
        (product_seq("0"), "seq"),
        (product_seq("9007199254740992"), "seq"),
        (
            r#"["harness-versions/v1",2,"2040-01-01T00:00:00Z","2040-01-02T00:00:00Z",{}]"#.into(),
            "JSON object",
        ),
    ] {
        reject(&mut list, &envelope(&text), Some(&trust), reason);
        assert_eq!(files(dir.path()), before);
    }
    assert_eq!(
        list.accept(
            &envelope(&product_seq("9007199254740991")),
            Some(&trust),
            now()
        )
        .unwrap(),
        9_007_199_254_740_991
    );
}

#[test]
fn restart_never_uses_older_or_conflicting_cache_or_bundle_and_can_recover() {
    let trust = active();
    let dir = data_dir();
    let mut list = boot(dir.path(), &trust);
    let newer = envelope(&product_seq("3"));
    let conflict = envelope(&format!("{} ", product_seq("3")));
    list.accept(&newer, Some(&trust), now()).unwrap();
    let (floor, cached) = files(dir.path());
    reject(&mut list, BUNDLE, Some(&trust), "below high-water 3");
    reject(
        &mut list,
        &conflict,
        Some(&trust),
        "conflicts with the high-water digest",
    );
    assert_eq!(files(dir.path()), (floor.clone(), cached));
    drop(list);

    for (cached, bundle) in [(BUNDLE, BUNDLE), (conflict.as_slice(), conflict.as_slice())] {
        fs::write(dir.path().join(CACHE_FILE), cached).unwrap();
        let restarted = ListState::open(dir.path(), Some(&trust), now(), Some(bundle));
        assert_eq!(restarted.held_seq(), None);
        assert_eq!(
            restarted.label(Harness::ClaudeCode, "2.1.10", Some(&trust)),
            Label::NotVerifiedYet
        );
        assert_eq!(
            default(&restarted, &trust, now()),
            Err(DefaultRefusal::NoList)
        );
        assert_eq!(files(dir.path()), (floor.clone(), cached.to_vec()));
    }

    fs::remove_file(dir.path().join(CACHE_FILE)).unwrap();
    let mut restarted = boot(dir.path(), &trust);
    assert_eq!(restarted.held_seq(), None);
    // Outer formatting isn't part of the signed document or its digest.
    let differently_wrapped =
        serde_json::to_vec_pretty(&serde_json::from_slice::<Value>(&newer).unwrap()).unwrap();
    assert_eq!(
        restarted
            .accept(&differently_wrapped, Some(&trust), now())
            .unwrap(),
        3
    );
    assert_eq!(restarted.held_seq(), Some(3));
    assert_eq!(files(dir.path()), (floor, differently_wrapped));
}

#[test]
fn list_use_rechecks_the_key_state_and_outlives_the_lists_end() {
    let active = active();
    let closed = trust("harness-versions", "retired", None);
    let with_history = trust("harness-versions", "compromised", Some((1, BUNDLE_DIGEST)));
    let dir = data_dir();
    let list = boot(dir.path(), &active);
    assert_eq!(default(&list, &active, now()).as_deref(), Ok("2.1.10"));
    assert_eq!(list.held_seq(), Some(1));
    assert!(matches!(
        list.revalidate(Some(&closed)),
        Err(ListError::Rejected(_))
    ));
    assert_eq!(
        list.label(Harness::ClaudeCode, "2.1.10", Some(&closed)),
        Label::NotVerifiedYet
    );
    assert_eq!(default(&list, &closed, now()), Err(DefaultRefusal::NoList));
    let update = |trust, time| {
        list.update_available(
            Harness::ClaudeCode,
            "linux-x64",
            Some("2.1.9"),
            Some(trust),
            time,
        )
    };
    assert_eq!(update(&closed, now()), None);
    for trust in [&active, &with_history] {
        assert_eq!(default(&list, trust, expired()).as_deref(), Ok("2.1.10"));
        assert_eq!(update(trust, expired()), Some(true));
        assert_eq!(
            default(&list, trust, too_old()),
            Err(DefaultRefusal::ListExpired(expired()))
        );
        assert_eq!(update(trust, too_old()), None);
    }
    assert_eq!(
        default(&list, &with_history, now()).as_deref(),
        Ok("2.1.10")
    );
    assert_eq!(
        list.label(Harness::ClaudeCode, "2.1.10", Some(&with_history)),
        Label::Verified
    );

    let floor = files(dir.path()).0;
    fs::remove_file(dir.path().join(CACHE_FILE)).unwrap();
    // The record says that it was accepted, so it is taken again after its end.
    let reopened = ListState::open(dir.path(), Some(&active), expired(), Some(BUNDLE));
    assert_eq!(reopened.held_seq(), Some(1));
    assert_eq!(fs::read(dir.path().join(HIGH_WATER_FILE)).unwrap(), floor);
}

/// Whether a version is known to be broken doesn't depend on the list's age, or on a restart.
#[test]
fn the_last_accepted_list_keeps_its_judgements_after_its_end() {
    let active = active();
    let dir = data_dir();
    drop(boot(dir.path(), &active));
    let restarted = ListState::open(dir.path(), Some(&active), too_old(), None);
    assert_eq!(restarted.held_seq(), Some(1));
    assert_eq!(
        restarted.label(Harness::ClaudeCode, "2.1.10", Some(&active)),
        Label::Verified
    );
    assert!(matches!(
        restarted.label(Harness::ClaudeCode, "2.1.9", Some(&active)),
        Label::KnownBroken { .. }
    ));
}

/// Somebody between this computer and the server could hand out a list that ran out long ago.
#[test]
fn a_list_that_was_never_accepted_is_refused_for_its_time_and_says_so() {
    let active = active();
    let dir = data_dir();
    let mut list = ListState::open(dir.path(), Some(&active), expired(), None);
    assert_eq!(
        default(&list, &active, expired()),
        Err(DefaultRefusal::NoList)
    );
    let days = |days: i64| jiff::SignedDuration::from_hours(24 * days);
    let early = now().checked_sub(days(2)).unwrap();
    for (time, refusal) in [
        (expired(), DefaultRefusal::ListExpired(expired())),
        (early, DefaultRefusal::ClockWrong(early)),
    ] {
        assert!(list.accept(BUNDLE, Some(&active), time).is_err());
        assert_eq!(list.held_seq(), None);
        assert_eq!(default(&list, &active, time), Err(refusal));
    }
    assert!(!dir.path().join(CACHE_FILE).exists());

    // A clock that is a few hours behind gets the list.
    let behind = now().checked_sub(days(1)).unwrap();
    list.accept(BUNDLE, Some(&active), behind).unwrap();
    assert_eq!(default(&list, &active, behind).as_deref(), Ok("2.1.10"));
}

#[test]
fn closed_key_requires_the_exact_granted_sequence_and_raw_signed_digest() {
    let with_history = trust("harness-versions", "retired", Some((1, BUNDLE_DIGEST)));
    let dir = data_dir();
    let mut list = ListState::open(dir.path(), Some(&with_history), now(), None);
    let reserialized = serde_json::from_str::<Value>(&document())
        .unwrap()
        .to_string();
    reject(
        &mut list,
        &envelope(&reserialized),
        Some(&with_history),
        "history_mismatch",
    );
    reject(
        &mut list,
        &envelope(&product_seq("2")),
        Some(&with_history),
        "history_mismatch",
    );
    reject(
        &mut list,
        &invalid_signature(),
        Some(&with_history),
        "invalid list signature",
    );
    let wrong_seq_grant = trust("harness-versions", "retired", Some((2, BUNDLE_DIGEST)));
    reject(
        &mut list,
        BUNDLE,
        Some(&wrong_seq_grant),
        "seq does not match",
    );
    assert!(
        matches!(list.accept(BUNDLE, Some(&with_history), expired()), Err(ListError::Rejected(reason)) if reason.contains("valid_until"))
    );
    assert!(!dir.path().join(HIGH_WATER_FILE).exists());
    assert!(!dir.path().join(CACHE_FILE).exists());

    assert_eq!(list.accept(BUNDLE, Some(&with_history), now()).unwrap(), 1);
    assert_eq!(list.revalidate(Some(&with_history)).unwrap(), Some(1));
    let active = active();
    list.accept(&envelope(&product_seq("2")), Some(&active), now())
        .unwrap();
    let before = files(dir.path());
    reject(&mut list, BUNDLE, Some(&with_history), "below high-water 2");
    assert_eq!(files(dir.path()), before);
}

#[test]
fn damaged_high_water_is_never_repaired_and_install_gets_list_damaged() {
    let active = active();
    for damaged in [
        b"torn record".as_slice(),
        br#"{"seq":1,"sha256":"invalid"}"#,
        br#"{"seq":0,"sha256":"6e8c11c9fed44e41ecde8cd99d978f2e21022bc3e0ce6f5b457a233a1613a476"}"#,
    ] {
        let dir = data_dir();
        let held = boot(dir.path(), &active);
        fs::write(dir.path().join(HIGH_WATER_FILE), damaged).unwrap();
        assert_eq!(
            held.label(Harness::ClaudeCode, "2.1.10", Some(&active)),
            Label::NotVerifiedYet
        );
        assert_eq!(
            default(&held, &active, now()),
            Err(DefaultRefusal::ListDamaged)
        );

        let mut restarted = boot(dir.path(), &active);
        assert_eq!(restarted.held_seq(), None);
        assert_eq!(
            default(&restarted, &active, now()),
            Err(DefaultRefusal::ListDamaged)
        );
        assert!(matches!(
            restarted.accept(&envelope(&product_seq("2")), Some(&active), now()),
            Err(ListError::Damaged(_))
        ));
        assert_eq!(files(dir.path()), (damaged.to_vec(), BUNDLE.to_vec()));
    }

    let dir = data_dir();
    fs::create_dir(dir.path().join(HIGH_WATER_FILE)).unwrap();
    let unreadable = boot(dir.path(), &active);
    assert_eq!(
        default(&unreadable, &active, now()),
        Err(DefaultRefusal::ListDamaged)
    );
    assert!(dir.path().join(HIGH_WATER_FILE).is_dir());
    assert!(!dir.path().join(CACHE_FILE).exists());
}

/// A disk that fails for a moment says nothing about the record, but a damaged one stays refused.
#[test]
fn a_high_water_that_cant_be_read_now_is_read_again() {
    use std::sync::atomic::Ordering::Relaxed;
    let active = active();
    let dir = data_dir();
    let mut list = boot(dir.path(), &active);
    let (high_water, _) = files(dir.path());
    list.unreadable.store(true, Relaxed);
    assert!(matches!(
        list.revalidate(Some(&active)),
        Err(ListError::Storage(_))
    ));
    assert_eq!(default(&list, &active, now()), Err(DefaultRefusal::NoList));
    assert!(list.accept(BUNDLE, Some(&active), now()).is_err());
    list.unreadable.store(false, Relaxed);
    assert_eq!(default(&list, &active, now()).as_deref(), Ok("2.1.10"));

    fs::write(dir.path().join(HIGH_WATER_FILE), "bad").unwrap();
    assert!(matches!(
        list.revalidate(Some(&active)),
        Err(ListError::Damaged(_))
    ));
    fs::write(dir.path().join(HIGH_WATER_FILE), high_water).unwrap();
    assert!(matches!(
        list.revalidate(Some(&active)),
        Err(ListError::Damaged(_))
    ));
}

#[test]
fn a_cache_write_failure_cannot_make_the_old_envelope_eligible() {
    let active = active();
    let dir = data_dir();
    let mut list = boot(dir.path(), &active);
    let new = envelope(&product_seq("2"));
    let cache = dir.path().join(CACHE_FILE);
    fs::remove_file(&cache).unwrap();
    fs::create_dir(&cache).unwrap();
    assert!(matches!(
        list.accept(&new, Some(&active), now()),
        Err(ListError::Storage(_))
    ));
    assert_eq!(list.held_seq(), None);
    assert_eq!(default(&list, &active, now()), Err(DefaultRefusal::NoList));
    fs::remove_dir(&cache).unwrap();
    drop(list);

    let mut restarted = boot(dir.path(), &active);
    assert_eq!(restarted.held_seq(), None);
    assert_eq!(restarted.accept(&new, Some(&active), now()).unwrap(), 2);
    assert_eq!(fs::read(&cache).unwrap(), new);
}

#[test]
fn rejected_lists_warn_with_the_reason() {
    use std::{
        fmt,
        sync::{Arc, Mutex},
    };

    #[derive(Clone, Default)]
    struct Warnings(Arc<Mutex<Vec<String>>>);

    impl crate::test_tracing::Capture for Warnings {
        fn event(&self, event: &tracing::Event<'_>) {
            if *event.metadata().level() == tracing::Level::WARN {
                event.record(&mut Reason(&mut self.0.lock().unwrap()));
            }
        }
    }

    struct Reason<'a>(&'a mut Vec<String>);
    impl tracing::field::Visit for Reason<'_> {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn fmt::Debug) {
            if field.name() == "reason" {
                self.0.push(format!("{value:?}"));
            }
        }
    }

    let warnings = Warnings::default();
    let _capture = crate::test_tracing::enter(warnings.clone());
    let dir = data_dir();
    let trust = active();
    let mut list = boot(dir.path(), &trust);
    reject(
        &mut list,
        &invalid_signature(),
        Some(&trust),
        "invalid list signature",
    );
    let mut empty = ListState::open(data_dir().path(), Some(&trust), expired(), None);
    assert!(empty.accept(BUNDLE, Some(&trust), expired()).is_err());
    assert_eq!(
        *warnings.0.lock().unwrap(),
        ["invalid list signature", "list valid_until has passed"]
    );
}
