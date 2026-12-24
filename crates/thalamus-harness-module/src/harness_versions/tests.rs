use std::cmp::Ordering::{Equal, Greater, Less};

use serde_json::{json, Value};

use super::{
    compare_versions, parse_claude_code_version_output, parse_opencode_version_output,
    parse_pi_version_output, valid_version_token, DefaultRefusal, Document, Harness, Label,
    ProbeVersionError,
};

const FIXTURE: &str = include_str!("../../tests/fixtures/harness-versions/document.json");
const ISSUED: &str = "2040-01-01T00:00:00Z";
const EXPIRES: &str = "2040-01-02T00:00:00Z";

fn stamp(input: &str) -> jiff::Timestamp {
    input.parse().unwrap()
}

fn json_fixture() -> Value {
    serde_json::from_str(FIXTURE).unwrap()
}

fn parse_changed(value: &Value) -> Result<Document, String> {
    Document::parse(&value.to_string(), stamp(ISSUED))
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

    assert!(matches!(
        parse_opencode_version_output("2.6.7"),
        Err(ProbeVersionError::WrongWrapper { .. })
    ));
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
    let issued = stamp(ISSUED);
    let expires = stamp(EXPIRES);
    let document = Document::parse(FIXTURE, issued).unwrap();
    assert_eq!(document.seq(), 1);
    assert!(document
        .check_current(stamp("2040-01-01T23:59:59.999999999Z"))
        .is_ok());
    assert!(
        Document::parse(FIXTURE, stamp("2039-12-31T23:59:59.999999999Z"))
            .unwrap_err()
            .contains("issued_at")
    );
    assert!(Document::parse(FIXTURE, expires)
        .unwrap_err()
        .contains("valid_until"));
    assert!(document.check_current(expires).is_err());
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
    let now = stamp(ISSUED);
    let document = Document::parse(FIXTURE, now).unwrap();
    for (harness, version) in [
        (ClaudeCode, "2.1"),
        (Antigravity, "1.5.29"),
        (OpenCode, "2.5.1"),
        (Pi, "1.10.0"),
    ] {
        assert_eq!(document.label(harness, version, now), Label::Verified);
    }
    assert_eq!(
        document.label(ClaudeCode, "2.1.9", now),
        Label::KnownBroken {
            reason: "Stalls before the first reply"
        }
    );
    for version in ["2.1.0", "2.1.8", "2.1.7", "2.1.11"] {
        assert_eq!(
            document.label(ClaudeCode, version, now),
            Label::NotVerifiedYet,
            "{version}"
        );
    }
    assert_eq!(
        document.label(ClaudeCode, "2.1.9", stamp(EXPIRES)),
        Label::NotVerifiedYet
    );
    assert_eq!(
        document.label(OpenCode, "2.6.7", now),
        Label::NotVerifiedYet
    );
    let mut value = json_fixture();
    value["harnesses"]
        .as_object_mut()
        .unwrap()
        .remove("antigravity");
    assert_eq!(
        parse_changed(&value)
            .unwrap()
            .label(Antigravity, "1.5.29", now),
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
    let document = Document::parse(FIXTURE, now).unwrap();
    for (platform, claude_entry, agy_kind, agy_entry) in [
        ("darwin-arm64", "package/claude", "tar.gz", "antigravity"),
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
    for harness in [OpenCode, Pi] {
        assert_eq!(
            document
                .eligible_default(harness, "linux-x64", now)
                .unwrap_err(),
            DefaultRefusal::UnsupportedHarness
        );
    }
    for platform in ["darwin-x64", "freebsd-x64"] {
        assert_eq!(
            document
                .eligible_default(ClaudeCode, platform, now)
                .unwrap_err(),
            DefaultRefusal::UnsupportedPlatform
        );
    }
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
        let cc = &mut value["harnesses"]["claude-code"]["versions"][0];
        match omit {
            "level" => cc["min_level"] = json!(9_007_199_254_740_991_u64),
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
            assert_eq!(
                document.label(ClaudeCode, "2.1.10", now),
                Label::NotVerifiedYet
            );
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
    let document = Document::parse(FIXTURE, now).unwrap();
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
        None
    );
    assert_eq!(
        document.update_available(ClaudeCode, "linux-x64", Some("2.1.9"), stamp(EXPIRES)),
        None
    );
    assert_eq!(
        document
            .eligible_default(ClaudeCode, "linux-x64", stamp(EXPIRES))
            .unwrap_err(),
        DefaultRefusal::NoList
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
