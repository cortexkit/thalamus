use std::cmp::Ordering::{Equal, Greater, Less};

use serde_json::{json, Value};

use super::{
    compare_versions, list_tests, parse_claude_code_version_output, parse_opencode_version_output,
    parse_pi_version_output, valid_version_token, DefaultRefusal, Document, Harness, Label,
    ProbeVersionError, HARNESS_LIST_LEVEL,
};

const FIXTURE: &str = include_str!("../../tests/fixtures/harness-versions/document.json");
const ISSUED: &str = "2040-01-01T00:00:00Z";
const EXPIRES: &str = "2040-01-02T00:00:00Z";
/// 90 days after [`EXPIRES`].
const TOO_OLD: &str = "2040-04-01T00:00:00Z";

fn stamp(input: &str) -> jiff::Timestamp {
    input.parse().unwrap()
}

fn json_fixture() -> Value {
    serde_json::from_str(FIXTURE).unwrap()
}

fn parse_changed(value: &Value) -> Result<Document, String> {
    Document::parse(&value.to_string())
}

#[test]
fn version_tokens_enforce_the_full_ascii_token_bound() {
    let full = format!("{}.{}", "7".repeat(32), "9".repeat(31));
    assert_eq!(full.len(), 64);
    assert!(valid_version_token(&full));
    assert!(valid_version_token(&"7".repeat(64)));
    assert_eq!(parse_pi_version_output(&full), Ok(full.as_str()));
    assert!(!valid_version_token(&format!("{full}0")));
    assert!(!valid_version_token(&"7".repeat(65)));

    for token in ["1", "a", "2.1-RC+test_42", "1..2", "1+"] {
        assert!(valid_version_token(token), "{token:?}");
    }
    for token in ["", ".1", "-1", "_1", "+1", "1.", "é1", "1/2", "1\\2", "1 2"] {
        assert!(!valid_version_token(token), "{token:?}");
    }
}

#[test]
fn version_wrappers_return_unlisted_tokens_without_widening_the_wrapper() {
    assert_eq!(
        parse_opencode_version_output("opencode v2.6.7\r\n"),
        Ok("2.6.7")
    );
    assert_eq!(
        parse_claude_code_version_output("99.7-test (Claude Code)\n"),
        Ok("99.7-test")
    );
    assert_eq!(parse_pi_version_output("99.8\n"), Ok("99.8"));

    assert_eq!(parse_opencode_version_output("1.19.5\n"), Ok("1.19.5"));
    for other in ["2.6.7", "", "Error: 1.19.5"] {
        assert!(matches!(
            parse_opencode_version_output(other),
            Err(ProbeVersionError::WrongWrapper { .. })
        ));
    }
    assert!(matches!(
        parse_claude_code_version_output("99.7-test"),
        Err(ProbeVersionError::WrongWrapper { .. })
    ));
    for result in [
        parse_opencode_version_output("opencode v2.6.7 extra"),
        parse_claude_code_version_output("2.1.353  (Claude Code)"),
        parse_pi_version_output("Pi 99.8"),
        parse_pi_version_output("99.8\n99.9"),
        parse_opencode_version_output("opencode v2.6.7."),
    ] {
        let error = result.unwrap_err();
        assert_eq!(error, ProbeVersionError::InvalidToken);
        assert!(error.to_string().contains("version token"));
    }
}

#[test]
fn version_order_compares_unbounded_decimal_components_only() {
    for (left, right, order) in [
        ("2.1.10", "2.1.9", Some(Greater)),
        ("2.1.9", "2.1.10", Some(Less)),
        ("2.1", "2.1.0", Some(Equal)),
        ("2.1.0000.1", "2.1", Some(Greater)),
        ("002.01.000", "2.1", Some(Equal)),
        ("2.09.8", "2.9.9", Some(Less)),
        (
            "18446744073709551616",
            "18446744073709551615",
            Some(Greater),
        ),
        ("2.1.10-rc.1", "2.1.9", None),
        ("v2.1.9", "2.1.9", None),
        ("2.1.", "2.1", None),
        ("2..1", "2.1", None),
        ("", "0", None),
    ] {
        assert_eq!(compare_versions(left, right), order, "{left:?}, {right:?}");
    }
    let sixty_four_digits = "9".repeat(64);
    assert_eq!(compare_versions(&sixty_four_digits, "1"), Some(Greater));
}

#[test]
fn document_header_requires_an_exact_safe_sequence_and_current_window() {
    let document = Document::parse(FIXTURE).unwrap();
    assert_eq!(document.seq(), 1);
    assert!(document
        .check_current(stamp("2040-01-01T23:59:59.999999999Z"))
        .is_ok());
    let refused = |time: &str| document.check_current(stamp(time)).unwrap_err();
    assert!(refused(EXPIRES).contains("valid_until"));
    // A clock that is a little behind the signer's is no reason to refuse the list.
    assert!(document
        .check_current(stamp("2039-12-31T00:00:00Z"))
        .is_ok());
    assert!(refused("2039-12-30T23:59:59.999999999Z").contains("issued_at"));
    let mut value = json_fixture();
    value["format"] = json!("harness-versions/v2");
    assert!(parse_changed(&value).unwrap_err().contains("format"));
    value["format"] = json!("harness-versions/v1");
    value["seq"] = json!(9_007_199_254_740_991_u64);
    assert_eq!(parse_changed(&value).unwrap().seq(), 9_007_199_254_740_991);
    for seq in [
        json!(0),
        json!(-1),
        json!(1.5),
        json!(1.0),
        json!("1"),
        json!(9_007_199_254_740_992_u64),
    ] {
        value["seq"] = seq;
        assert!(parse_changed(&value).unwrap_err().contains("seq"));
    }
    value["seq"] = json!(1);
    value["issued_at"] = json!("2040-01-01");
    assert!(parse_changed(&value).unwrap_err().contains("issued_at"));
}

#[test]
fn labels_use_exact_versions_and_the_current_build_level() {
    use Harness::{Antigravity, ClaudeCode, OpenCode, Pi};
    let mut value = json_fixture();
    value["harnesses"]["claude-code"]["versions"][2]["min_level"] = json!(HARNESS_LIST_LEVEL + 1);
    let document = parse_changed(&value).unwrap();
    for (harness, version) in [
        (ClaudeCode, "2.1"),
        (Antigravity, "1.5.29"),
        (OpenCode, "2.5.1"),
        (Pi, "1.10.0"),
    ] {
        assert_eq!(document.label(harness, version), Label::Verified);
    }
    assert_eq!(
        document.label(ClaudeCode, "2.1.9"),
        Label::KnownBroken {
            reason: "Stalls before the first reply"
        }
    );
    for version in ["2.1.0", "2.1.8", "2.1.7", "2.1.11"] {
        assert_eq!(
            document.label(ClaudeCode, version),
            Label::NotVerifiedYet,
            "{version}"
        );
    }
    assert_eq!(document.label(OpenCode, "2.6.7"), Label::NotVerifiedYet);
    let mut value = json_fixture();
    value["harnesses"]
        .as_object_mut()
        .unwrap()
        .remove("antigravity");
    assert_eq!(
        parse_changed(&value).unwrap().label(Antigravity, "1.5.29"),
        Label::NotVerifiedYet
    );
}

#[test]
fn document_rejects_bad_defaults_duplicates_reasons_and_levels_for_known_harnesses() {
    let mut value = json_fixture();
    value["harnesses"]["pi"] = Value::Null;
    assert!(parse_changed(&value).unwrap_err().contains("harnesses.pi"));

    for default in ["99.0", "2.1.9", "2.1.0"] {
        value = json_fixture();
        value["harnesses"]["claude-code"]["default"] = json!(default);
        assert!(
            parse_changed(&value).unwrap_err().contains("default"),
            "{default}"
        );
    }
    value = json_fixture();
    value["harnesses"]["pi"]["versions"] = json!([
        {"version":"1.10.0","label":"verified"},
        {"version":"1.10.0","label":"verified"}
    ]);
    assert!(parse_changed(&value).unwrap_err().contains("duplicate"));

    for reason in [None, Some(""), Some(" \t ")] {
        value = json_fixture();
        let entry = value["harnesses"]["claude-code"]["versions"][1]
            .as_object_mut()
            .unwrap();
        if let Some(reason) = reason {
            entry.insert("reason".into(), json!(reason));
        } else {
            entry.remove("reason");
        }
        assert!(parse_changed(&value).unwrap_err().contains("reason"));
    }
    for level in [
        json!(null),
        json!(false),
        json!(0),
        json!(-1),
        json!(1.0),
        json!("1"),
        json!(9_007_199_254_740_992_u64),
    ] {
        value = json_fixture();
        value["harnesses"]["antigravity"]["versions"][0]["min_level"] = level;
        assert!(parse_changed(&value).unwrap_err().contains("min_level"));
    }
}

#[test]
fn document_rejects_unsafe_managed_version_components_and_case_collisions() {
    for harness in ["claude-code", "antigravity"] {
        let mut value = json_fixture();
        for unsafe_version in [
            "CON", "con.1", "PRN", "AuX.2", "nul", "COM1.2", "lPt9", "1.2.", "../1.2", "1/2",
            "1\\2", "1:2", "1.é",
        ] {
            value["harnesses"][harness]["default"] = json!(unsafe_version);
            value["harnesses"][harness]["versions"][0]["version"] = json!(unsafe_version);
            assert!(
                parse_changed(&value)
                    .unwrap_err()
                    .contains("unsafe version"),
                "{harness} {unsafe_version}"
            );
        }
        value["harnesses"][harness] = json!({
            "default":"1.2-RC",
            "versions":[
                {"version":"1.2-RC","label":"verified"},
                {"version":"1.2-rc","label":"known_broken","reason":"test"}
            ]
        });
        assert!(parse_changed(&value).unwrap_err().contains("case"));
    }
    let mut value = json_fixture();
    value["harnesses"]["antigravity"] = json!({
        "default":"COM10.2",
        "versions":[{"version":"COM10.2","label":"verified"}]
    });
    assert!(parse_changed(&value).is_ok());
}

#[test]
fn eligible_defaults_use_the_literal_platform_artifact_matrix_not_the_url() {
    use Harness::{Antigravity, ClaudeCode, OpenCode, Pi};
    let now = stamp(ISSUED);
    let document = Document::parse(FIXTURE).unwrap();
    for (platform, claude_entry, agy_kind, agy_entry) in [
        ("darwin-arm64", "package/claude", "tar.gz", "antigravity"),
        ("darwin-x64", "package/claude", "tar.gz", "antigravity"),
        ("linux-x64", "package/claude", "tar.gz", "antigravity"),
        ("linux-arm64", "package/claude", "tar.gz", "antigravity"),
        (
            "win32-x64",
            "package/claude.exe",
            "file",
            "cli_windows_x64.exe",
        ),
        (
            "win32-arm64",
            "package/claude.exe",
            "file",
            "cli_windows_arm64.exe",
        ),
    ] {
        let cc = document
            .eligible_default(ClaudeCode, platform, now)
            .unwrap();
        assert_eq!(
            (
                cc.version,
                cc.artifact.kind.as_str(),
                cc.artifact.entry.as_str()
            ),
            ("2.1.10", "tgz", claude_entry)
        );
        let agy = document
            .eligible_default(Antigravity, platform, now)
            .unwrap();
        assert_eq!(
            (
                agy.version,
                agy.artifact.kind.as_str(),
                agy.artifact.entry.as_str()
            ),
            ("1.5.29", agy_kind, agy_entry)
        );
    }
    let artifact = document
        .eligible_default(ClaudeCode, "linux-x64", now)
        .unwrap()
        .artifact;
    assert_eq!(artifact.url, "https://artifacts.example.invalid/claude.tgz");
    assert_eq!(artifact.sha256, "1".repeat(64));
    for (harness, refusal) in [
        // The fixture's OpenCode has no sign-in plugins.
        (OpenCode, DefaultRefusal::NotListed),
        (Pi, DefaultRefusal::UnsupportedHarness),
    ] {
        assert_eq!(
            document
                .eligible_default(harness, "linux-x64", now)
                .unwrap_err(),
            refusal
        );
    }
    assert_eq!(
        document
            .eligible_default(ClaudeCode, "freebsd-x64", now)
            .unwrap_err(),
        DefaultRefusal::UnsupportedPlatform
    );
}

#[test]
fn a_signed_list_can_name_a_future_antigravity_platform() {
    let mut value = json_fixture();
    value["seq"] = json!(2);
    let artifacts = &mut value["harnesses"]["antigravity"]["versions"][0]["artifacts"];
    artifacts["freebsd-x64"] = artifacts["linux-x64"].clone();
    let signed = list_tests::envelope(&value.to_string());
    let (dir, trust, now) = (
        list_tests::data_dir(),
        list_tests::active(),
        list_tests::now(),
    );
    let mut list = list_tests::boot(dir.path(), &trust);
    list.accept(&signed, Some(&trust), now).unwrap();

    assert!(list
        .eligible_default(Harness::Antigravity, "linux-x64", Some(&trust), now)
        .is_ok());
    assert_eq!(
        list.eligible_default(Harness::Antigravity, "freebsd-x64", Some(&trust), now)
            .unwrap_err(),
        DefaultRefusal::UnsupportedPlatform
    );
}

/// A default that needs a newer build doesn't stop this one from installing what it knows.
#[test]
fn a_default_of_a_later_level_leaves_the_newest_known_version_to_this_build() {
    let mut value = json_fixture();
    let versions = value["harnesses"]["claude-code"]["versions"]
        .as_array_mut()
        .unwrap();
    let default = versions[0].clone();
    versions[0]["min_level"] = json!(HARNESS_LIST_LEVEL + 1);
    for version in ["2.0.9", "2.0.10"] {
        let mut older = default.clone();
        older["version"] = json!(version);
        versions.push(older);
    }
    let document = parse_changed(&value).unwrap();
    let install = document.eligible_default(Harness::ClaudeCode, "linux-x64", stamp(ISSUED));
    assert_eq!(install.unwrap().version, "2.0.10");
}

#[test]
fn ineligible_defaults_do_not_fall_back_or_disable_another_harness() {
    use Harness::{Antigravity, ClaudeCode};
    let now = stamp(ISSUED);
    for (omit, expected) in [
        ("harness", DefaultRefusal::NotListed),
        ("level", DefaultRefusal::UpdateRequired),
        ("artifacts", DefaultRefusal::UnsupportedPlatform),
        ("platform", DefaultRefusal::UnsupportedPlatform),
    ] {
        let mut value = json_fixture();
        let versions = &mut value["harnesses"]["claude-code"]["versions"];
        if omit == "level" {
            for version in versions.as_array_mut().unwrap() {
                version["min_level"] = json!(9_007_199_254_740_991_u64);
            }
        }
        let cc = &mut versions[0];
        match omit {
            "level" => {}
            "artifacts" => {
                cc.as_object_mut().unwrap().remove("artifacts");
            }
            "platform" => {
                cc["artifacts"].as_object_mut().unwrap().remove("linux-x64");
            }
            "harness" => {
                value["harnesses"]
                    .as_object_mut()
                    .unwrap()
                    .remove("claude-code");
            }
            _ => unreachable!(),
        }
        let document = parse_changed(&value).unwrap();
        assert_eq!(
            document
                .eligible_default(ClaudeCode, "linux-x64", now)
                .unwrap_err(),
            expected,
            "{omit}"
        );
        assert!(document
            .eligible_default(Antigravity, "linux-x64", now)
            .is_ok());
        if omit == "level" {
            assert_eq!(document.label(ClaudeCode, "2.1.10"), Label::NotVerifiedYet);
        }
    }

    for (harness, platform, field, invalid) in [
        (ClaudeCode, "linux-x64", "kind", "zip"),
        (ClaudeCode, "linux-x64", "kind", "file"),
        (ClaudeCode, "linux-x64", "entry", "package/claude.exe"),
        (ClaudeCode, "win32-x64", "entry", "package/claude"),
        (Antigravity, "linux-x64", "kind", "tgz"),
        (Antigravity, "linux-x64", "entry", "./antigravity"),
        (Antigravity, "win32-x64", "entry", "CLI_WINDOWS_X64.EXE"),
        // A zip holds another entry than the bare program's name.
        (Antigravity, "win32-x64", "kind", "zip"),
        (Antigravity, "win32-x64", "entry", "cli_windows_arm64.exe"),
        (Antigravity, "win32-x64", "entry", "../cli_windows_x64.exe"),
    ] {
        let mut value = json_fixture();
        value["harnesses"][harness.as_str()]["versions"][0]["artifacts"][platform][field] =
            json!(invalid);
        let document = parse_changed(&value).unwrap();
        assert_eq!(
            document
                .eligible_default(harness, platform, now)
                .unwrap_err(),
            DefaultRefusal::UnsupportedPlatform,
            "{invalid}"
        );
        let other = if harness == ClaudeCode {
            Antigravity
        } else {
            ClaudeCode
        };
        assert!(document.eligible_default(other, platform, now).is_ok());
    }
}

#[test]
fn update_availability_distinguishes_strictly_newer_from_false_and_absent() {
    use Harness::{Antigravity, ClaudeCode, OpenCode, Pi};
    let now = stamp(ISSUED);
    let document = Document::parse(FIXTURE).unwrap();
    assert_eq!(
        document.update_available(ClaudeCode, "linux-x64", Some("2.1.9"), now),
        Some(true)
    );
    assert_eq!(
        document.update_available(Antigravity, "linux-x64", Some("1.5.28"), now),
        Some(true)
    );
    for version in ["2.1.10", "2.1.010.0", "2.1.11", "2.1.9-rc"] {
        assert_eq!(
            document.update_available(ClaudeCode, "linux-x64", Some(version), now),
            Some(false)
        );
    }
    for harness in [OpenCode, Pi] {
        assert_eq!(
            document.update_available(harness, "linux-x64", Some("1.0"), now),
            None
        );
    }
    assert_eq!(
        document.update_available(ClaudeCode, "linux-x64", None, now),
        None
    );
    assert_eq!(
        document.update_available(ClaudeCode, "darwin-x64", Some("2.1.9"), now),
        Some(true)
    );
    assert_eq!(
        document.update_available(ClaudeCode, "freebsd-x64", Some("2.1.9"), now),
        None
    );
}

#[test]
fn a_list_that_ran_out_offers_its_files_for_ninety_days_more() {
    let set = pi_list(json!([pi_set("1", 3)]));
    let document = parse_changed(&set).unwrap();
    let offers = |time: &str| {
        let time = stamp(time);
        let default = document.eligible_default(Harness::ClaudeCode, "linux-x64", time);
        let default = default.map(|default| default.version.to_owned());
        assert_eq!(
            document.pi_sign_ins(time).err(),
            default.as_ref().err().copied()
        );
        assert_eq!(
            document.update_available(Harness::ClaudeCode, "linux-x64", Some("2.1.9"), time),
            default.is_ok().then_some(true)
        );
        default
    };
    for time in [ISSUED, EXPIRES, "2040-03-31T23:59:59.999999999Z"] {
        assert_eq!(offers(time).as_deref(), Ok("2.1.10"), "{time}");
    }
    let expired = offers(TOO_OLD).unwrap_err();
    assert_eq!(expired.code(), "list_expired");
    assert_eq!(
        expired.to_string(),
        "CortexKit's list of tested versions ran out on 2 January 2040, and no newer one could be fetched. If your internet connection works, it isn't your computer's fault: try again later."
    );
    let wrong = offers("2039-12-05T12:00:00Z").unwrap_err();
    assert_eq!(wrong.code(), "clock_wrong");
    assert_eq!(
        wrong.to_string(),
        "This computer's clock seems to be wrong: it says 5 December 2039."
    );
}

/// Windows has two builds of Antigravity: Google's own release and the one for the ACP registry.
#[test]
fn a_zip_from_google_is_eligible_on_windows() {
    let now = stamp(ISSUED);
    for platform in ["win32-x64", "win32-arm64"] {
        let mut value = json_fixture();
        let artifact = &mut value["harnesses"]["antigravity"]["versions"][0]["artifacts"][platform];
        artifact["kind"] = json!("zip");
        artifact["entry"] = json!("antigravity.exe");
        let document = parse_changed(&value).unwrap();
        let default = document.eligible_default(Harness::Antigravity, platform, now);
        assert_eq!(default.unwrap().artifact.kind, "zip");
    }
}

/// A list whose OpenCode has `versions`, each with sign-in plugins and all platforms. The
/// last one is the list's default.
fn opencode_list(versions: &[&str]) -> Value {
    let entries: Vec<_> = versions
        .iter()
        .map(|version| {
            let artifact = |entry: &str| {
                json!({"url": "https://registry.npmjs.org/@opencode/cli/-/cli.tgz", "kind": "tgz",
                    "sha256": "4".repeat(64), "bytes": 100, "entry": entry})
            };
            let (unix, windows) = ("package/bin/opencode", "package/bin/opencode.exe");
            json!({"version": version, "label": "verified", "min_level": 2,
            "artifacts": {
                "darwin-arm64": artifact(unix), "darwin-x64": artifact(unix), "linux-x64": artifact(unix),
                "linux-arm64": artifact(unix), "win32-x64": artifact(windows),
                "win32-arm64": artifact(windows),
            },
            "sign_ins": list_tests::sign_ins("20261224-1", |name, version| {
                json!({"url": format!("https://registry.npmjs.org/{name}/-/{version}.tgz"),
                    "sha256": "5".repeat(64), "bytes": 7})
            })})
        })
        .collect();
    let mut value = json_fixture();
    value["harnesses"]["opencode"] = json!({"default": versions.last(), "versions": entries});
    value
}

#[test]
fn an_opencode_entry_offers_the_program_with_its_sign_in_plugins() {
    let now = stamp(ISSUED);
    let document = parse_changed(&opencode_list(&["2.6.7"])).unwrap();
    for (platform, entry) in [
        ("darwin-arm64", "package/bin/opencode"),
        ("darwin-x64", "package/bin/opencode"),
        ("linux-x64", "package/bin/opencode"),
        ("linux-arm64", "package/bin/opencode"),
        ("win32-x64", "package/bin/opencode.exe"),
        ("win32-arm64", "package/bin/opencode.exe"),
    ] {
        let default = document
            .eligible_default(Harness::OpenCode, platform, now)
            .unwrap();
        assert_eq!(default.version, "2.6.7");
        assert_eq!(default.folder(), "2.6.7+20261224-1");
        assert_eq!(default.artifact.entry, entry);
        let plugins = default.sign_ins.unwrap().plugins();
        assert_eq!(plugins.len(), 4);
        assert_eq!(plugins[2].packages[2].name(), Some("zod"));
        assert!(default.renews_sign_ins("2.6.7", "2.6.7+20261201-1"));
        assert!(!default.renews_sign_ins("2.6.7", "2.6.7+20261224-1"));
        assert!(!default.renews_sign_ins("2.6.6", "2.6.6+20261201-1"));
    }
    assert_eq!(
        document
            .eligible_default(Harness::OpenCode, "freebsd-x64", now)
            .unwrap_err(),
        DefaultRefusal::UnsupportedPlatform
    );
}

/// The list brings a newer OpenCode to a build that wasn't checked against it, unless that
/// version needs a newer CortexKit. Then the build stays at the newest one it can run.
#[test]
fn a_newer_opencode_is_offered_unless_it_needs_a_newer_build() {
    let now = stamp(ISSUED);
    let offered = |value: &Value| {
        let document = parse_changed(value).unwrap();
        let default = document.eligible_default(Harness::OpenCode, "linux-x64", now);
        let update =
            |probed| document.update_available(Harness::OpenCode, "linux-x64", Some(probed), now);
        (
            default.map(|default| default.version.to_owned()),
            update("2.6.6"),
            update("2.6.7"),
        )
    };
    let newer = (Ok("99.0.0".to_owned()), Some(true), Some(true));
    let mut value = opencode_list(&["2.6.7", "2.6.0", "99.0.0"]);
    assert_eq!(offered(&value), newer);
    value["harnesses"]["opencode"]["versions"][2]["min_level"] = json!(HARNESS_LIST_LEVEL + 1);
    let known = (Ok("2.6.7".to_owned()), Some(true), Some(false));
    assert_eq!(offered(&value), known);
    let none = (Err(DefaultRefusal::UpdateRequired), None, None);
    assert_eq!(offered(&opencode_list(&["2.0.0"])), none);

    // The newest one that also has what this build needs of an entry.
    let mut value = opencode_list(&["2.6.7", "2.6.6"]);
    value["harnesses"]["opencode"]["versions"][0] =
        json!({"version": "2.6.7", "label": "known_broken", "reason": "test"});
    assert_eq!(offered(&value).0.as_deref(), Ok("2.6.6"));
    let mut value = opencode_list(&["2.6.7"]);
    value["harnesses"]["opencode"]["versions"][0]["min_level"] = json!(HARNESS_LIST_LEVEL + 1);
    assert_eq!(offered(&value), none);
}

/// A later level may give the member another form. An older build must still read the rest of
/// the list, or it would lose every update.
#[test]
fn sign_ins_of_a_later_level_are_not_read() {
    let now = stamp(ISSUED);
    let mut value = opencode_list(&["2.6.6", "2.6.7"]);
    let entry = &mut value["harnesses"]["opencode"]["versions"][1];
    entry["sign_ins"] = json!([{"another": "form"}]);
    assert!(parse_changed(&value).unwrap_err().contains("sign_ins"));
    let entry = &mut value["harnesses"]["opencode"]["versions"][1];
    entry["min_level"] = json!(HARNESS_LIST_LEVEL + 1);
    let document = parse_changed(&value).unwrap();
    assert_eq!(
        document.label(Harness::OpenCode, "2.6.7"),
        Label::NotVerifiedYet
    );
    let default = document.eligible_default(Harness::OpenCode, "linux-x64", now);
    assert_eq!(default.unwrap().version, "2.6.6");
    assert!(document
        .eligible_default(Harness::ClaudeCode, "linux-x64", now)
        .is_ok());
}

#[test]
fn a_list_with_wrong_sign_ins_is_refused() {
    fn refused(change: impl FnOnce(&mut Value), why: &str) {
        let mut value = opencode_list(&["2.6.7"]);
        change(&mut value["harnesses"]["opencode"]["versions"][0]);
        let error = parse_changed(&value).expect_err(why);
        assert!(error.contains(why), "expected {why:?}, got {error}");
    }
    assert!(parse_changed(&opencode_list(&["2.6.7"])).is_ok());
    refused(|entry| entry["min_level"] = json!(1), "below min_level 2");
    refused(|entry| entry["sign_ins"] = Value::Null, "sign_ins");
    for revision in ["", "a+b", "../a", "a/b", "a.", &"9".repeat(64)] {
        let set = |entry: &mut Value| entry["sign_ins"]["revision"] = json!(revision);
        refused(set, "unsafe revision");
    }

    let all = "must name each of anthropic-auth, openai-auth, antigravity-auth, claustrum-auth";
    let plugins = |entry: &mut Value, change: fn(&mut Vec<Value>)| {
        change(entry["sign_ins"]["plugins"].as_array_mut().unwrap());
    };
    refused(|entry| plugins(entry, |all| drop(all.pop())), all);
    refused(|entry| plugins(entry, |all| all.push(all[0].clone())), all);
    refused(|entry| plugins(entry, |all| all[3] = all[0].clone()), all);
    refused(
        |entry| plugins(entry, |all| all[0]["plugin"] = json!("google-auth")),
        all,
    );

    // The folder is one of the packages, and of this plugin.
    for folder in [
        "node_modules/@cortexkit/opencode-openai-auth",
        "node_modules/jsonc-parser",
        "../x",
    ] {
        let set = |entry: &mut Value| entry["sign_ins"]["plugins"][0]["folder"] = json!(folder);
        refused(set, "not the plugin's own package");
    }
    refused(
        |entry| {
            drop(
                entry["sign_ins"]["plugins"][0]["packages"]
                    .as_array_mut()
                    .unwrap()
                    .remove(0),
            )
        },
        "not the plugin's own package",
    );

    let package = |entry: &mut Value, index: usize, field: &str, new: Value| {
        entry["sign_ins"]["plugins"][2]["packages"][index][field] = new;
    };
    for path in [
        "",
        "zod",
        "node_modules",
        "node_modules/",
        "node_modules/zod/",
        "node_modules/zod/dist",
        "/node_modules/zod",
        "node_modules//zod",
        "node_modules/../zod",
        "node_modules/..",
        "node_modules/.bin",
        "node_modules/Zod",
        "node_modules/con",
        "node_modules/zod.",
        "node_modules/a\\b",
        "node_modules/a:b",
        "node_modules/@cortexkit",
        "node_modules/@/zod",
        "node_modules/@cortexkit/../zod",
        "node_modules/node_modules",
        // The module decides by a plugin's id in its path which logins it may see, so a
        // package with such a name would pass for that plugin.
        "node_modules/openai-auth",
        "node_modules/@cortexkit/openai-auth",
    ] {
        refused(
            |entry| package(entry, 3, "path", json!(path)),
            "not a package's path",
        );
    }
    refused(
        |entry| package(entry, 3, "path", json!("node_modules/jsonc-parser")),
        "two packages at",
    );
    refused(
        |entry| package(entry, 4, "path", json!("node_modules/@cortexkit/store")),
        "is inside no package",
    );
    for bytes in [json!(0), json!(null), json!("7"), json!(1.5)] {
        refused(|entry| package(entry, 0, "bytes", bytes), "bytes");
    }
    refused(
        |entry| {
            drop(
                entry["sign_ins"]["plugins"][0]["packages"][0]
                    .as_object_mut()
                    .unwrap()
                    .remove("bytes"),
            )
        },
        "bytes",
    );

    let mut value = opencode_list(&["2.6.7"]);
    let mut entry = value["harnesses"]["opencode"]["versions"][0].clone();
    entry["version"] = json!("2.1.10");
    value["harnesses"]["claude-code"] = json!({"default": "2.1.10", "versions": [entry]});
    assert!(parse_changed(&value)
        .unwrap_err()
        .contains("only opencode has"));
}

/// A list whose `pi` names `sets` of sign-in plugins.
fn pi_list(sets: Value) -> Value {
    let mut value = json_fixture();
    value["harnesses"]["pi"]["sign_ins"] = sets;
    value
}

fn pi_set(revision: &str, level: u64) -> Value {
    let mut set = list_tests::pi_sign_ins(revision, |name, version| {
        json!({"url": format!("https://registry.npmjs.org/{name}/-/{version}.tgz"),
            "sha256": "5".repeat(64), "bytes": 7})
    });
    set["min_level"] = json!(level);
    set
}

#[test]
fn pi_names_its_sign_in_plugins_beside_its_versions() {
    let now = stamp(ISSUED);
    let later = json!({"min_level": HARNESS_LIST_LEVEL + 1, "another": "form"});
    let value = pi_list(json!([later, pi_set("2", 3), pi_set("1", 3)]));
    let document = parse_changed(&value).unwrap();
    let sets = document.pi_sign_ins(now).unwrap().sets();
    // In the list's order, without the one that needs a newer build.
    let revisions: Vec<_> = sets.iter().map(|set| set.revision()).collect();
    assert_eq!(revisions, ["2", "1"]);
    assert_eq!(sets[0].plugins().len(), 4);
    assert_eq!(document.label(Harness::Pi, "1.10.0"), Label::Verified);
    let without = parse_changed(&json_fixture()).unwrap();
    assert!(without.pi_sign_ins(now).unwrap().sets().is_empty());
}

#[test]
fn a_list_with_wrong_sign_ins_of_pi_is_refused() {
    let refused = |sets: Value, why: &str| {
        let error = parse_changed(&pi_list(sets)).unwrap_err();
        assert!(error.contains("pi ") && error.contains(why), "{error}");
    };
    refused(Value::Null, "sign_ins");
    refused(json!([pi_set("1", 2)]), "below min_level 3");
    refused(json!([pi_set("1", 3), pi_set("1", 3)]), "twice");
    refused(json!([pi_set("../1", 3)]), "unsafe revision");
    let mut opencodes = list_tests::sign_ins(
        "1",
        |_, _| json!({"url": "https://registry.npmjs.org/a", "sha256": "5".repeat(64), "bytes": 7}),
    );
    opencodes["min_level"] = json!(3);
    refused(json!([opencodes]), "not the plugin's own package");
}

/// The readers of the two earlier list levels, as those builds had them: level 1 from the
/// first signed list on, level 2 since OpenCode's sign-in plugins. Both take a list that names
/// Pi's plugins and still tell Pi's versions by it. Without that, publishing such a list would
/// take every update from the builds people have.
mod earlier_readers {
    use std::collections::HashMap;

    use serde::{Deserialize, Deserializer};

    #[derive(Deserialize)]
    pub struct Envelope {
        pub document: String,
    }

    #[derive(Deserialize)]
    #[allow(dead_code)]
    pub struct WireDocument<L> {
        format: String,
        seq: u64,
        issued_at: String,
        valid_until: String,
        pub harnesses: Harnesses<L>,
    }

    #[derive(Deserialize)]
    #[serde(rename_all = "kebab-case", bound = "L: Deserialize<'de>")]
    #[allow(dead_code)]
    pub struct Harnesses<L> {
        #[serde(default, deserialize_with = "deserialize_listed")]
        claude_code: Option<L>,
        #[serde(default, deserialize_with = "deserialize_listed")]
        antigravity: Option<L>,
        #[serde(default, deserialize_with = "deserialize_listed")]
        opencode: Option<L>,
        #[serde(default, deserialize_with = "deserialize_listed")]
        pub pi: Option<L>,
    }

    fn deserialize_listed<'de, L: Deserialize<'de>, D: Deserializer<'de>>(
        reader: D,
    ) -> Result<Option<L>, D::Error> {
        L::deserialize(reader).map(Some)
    }

    #[derive(Deserialize)]
    #[allow(dead_code)]
    pub struct HarnessList<E> {
        pub default: String,
        pub versions: Vec<E>,
    }

    #[derive(Deserialize)]
    #[allow(dead_code)]
    pub struct Level1 {
        pub version: String,
        #[serde(flatten)]
        label: EntryLabel,
        #[serde(default = "first_level")]
        pub min_level: u64,
        #[serde(default)]
        artifacts: HashMap<String, Artifact>,
    }

    #[derive(Deserialize)]
    #[allow(dead_code)]
    pub struct Level2 {
        pub version: String,
        #[serde(flatten)]
        label: EntryLabel,
        #[serde(default = "first_level")]
        pub min_level: u64,
        #[serde(default)]
        artifacts: HashMap<String, Artifact>,
        /// Refused in an entry of Pi up to level 2.
        #[serde(default)]
        pub sign_ins: Option<serde_json::Value>,
    }

    fn first_level() -> u64 {
        1
    }

    #[derive(Deserialize)]
    #[serde(tag = "label", rename_all = "snake_case")]
    #[allow(dead_code)]
    enum EntryLabel {
        Verified,
        KnownBroken { reason: String },
    }

    #[derive(Deserialize)]
    #[allow(dead_code)]
    struct Artifact {
        url: String,
        kind: String,
        sha256: String,
        entry: String,
        bytes: Option<u64>,
    }
}

#[test]
fn earlier_builds_accept_a_signed_list_that_names_pis_sign_ins() {
    use earlier_readers::{Envelope, HarnessList, Level1, Level2, WireDocument};
    let mut value = pi_list(json!([pi_set("1", 3)]));
    value["seq"] = json!(2);
    // The way a fetched list takes: signed, checked and stored.
    let signed = list_tests::envelope(&value.to_string());
    let (dir, trust) = (list_tests::data_dir(), list_tests::active());
    let mut list = list_tests::boot(dir.path(), &trust);
    list.accept(&signed, Some(&trust), list_tests::now())
        .unwrap();

    // The signature covers the document's bytes, whatever they say, so only the reading of
    // them can differ between builds.
    let document = serde_json::from_slice::<Envelope>(&signed)
        .unwrap()
        .document;
    let level_1: WireDocument<HarnessList<Level1>> = serde_json::from_str(&document).unwrap();
    let pi = level_1.harnesses.pi.unwrap();
    assert_eq!(
        (&*pi.default, &*pi.versions[0].version),
        ("1.10.0", "1.10.0")
    );
    assert_eq!(pi.versions[0].min_level, 1);
    let level_2: WireDocument<HarnessList<Level2>> = serde_json::from_str(&document).unwrap();
    let pi = level_2.harnesses.pi.unwrap();
    assert_eq!(
        (&*pi.default, &*pi.versions[0].version),
        ("1.10.0", "1.10.0")
    );
    assert_eq!(pi.versions[0].min_level, 1);
    assert!(pi.versions.iter().all(|entry| entry.sign_ins.is_none()));
}

/// Run before a new list is signed: this build must offer everything it names. The file is the
/// document alone, as `harness-versions-publish.py publish --dry-run` prints it.
#[test]
#[ignore = "needs THALAMUS_TEST_HARNESS_LIST, the document of the list about to be published"]
fn the_next_list_is_offered_whole() {
    let file = std::env::var_os("THALAMUS_TEST_HARNESS_LIST").unwrap();
    let now = jiff::Timestamp::now();
    let list = Document::parse(&std::fs::read_to_string(file).unwrap()).unwrap();
    let platforms = [
        "darwin-arm64",
        "darwin-x64",
        "linux-x64",
        "linux-arm64",
        "win32-x64",
        "win32-arm64",
    ];
    for harness in [Harness::ClaudeCode, Harness::Antigravity, Harness::OpenCode] {
        for platform in platforms {
            let offered = list.eligible_default(harness, platform, now);
            let offered = offered.unwrap_or_else(|why| panic!("{harness:?} {platform}: {why:?}"));
            println!("{harness:?} {platform}: {}", offered.version);
            if harness == Harness::OpenCode {
                assert!(offered.sign_ins.is_some());
                assert!(list.sign_ins_for(offered.version, now).is_ok());
            }
        }
    }
    assert_eq!(list.pi_sign_ins(now).unwrap().sets().len(), 1);
}
