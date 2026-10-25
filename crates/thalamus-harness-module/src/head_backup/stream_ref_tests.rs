//! Head backup stream names must never change: existing Engram streams are
//! stored under them. These tests hold `stream_ref` to the llm-runner
//! contract's original folder-based reference (`session_ref_v1` since 0.7.0)
//! and to names written out below.
use crate::head_backup::stream_ref;

/// Inputs shaped like real heads: OpenCode and Pi harnesses, macOS roots with
/// spaces and non-ASCII (composed and decomposed), trailing slashes, and
/// characters JSON must escape.
const REALISTIC: &[(&str, &str, &str)] = &[
    (
        "opencode",
        "/Users/sampleuser/Work/Projects/CortexKit/thalamus",
        "ses_2f1c9a7b3ffeK8nQd1xYv0aZ",
    ),
    (
        "opencode",
        "/Users/sampleuser/Work/Projects/CortexKit/thalamus/",
        "ses_2f1c9a7b3ffeK8nQd1xYv0aZ",
    ),
    (
        "opencode",
        "/Users/jane/Library/Mobile Documents/com~apple~CloudDocs/My Project",
        "ses_0a9b8c7d6e5fAbCdEfGhIjKl",
    ),
    (
        "pi",
        "/Users/jane/Library/Mobile Documents/com~apple~CloudDocs/Projekte/Café Ünïcode",
        "0198c4f2-7d3e-7a10-9b6f-2e4c8d1a5f30",
    ),
    (
        "pi",
        "/Users/jane/Projekte/Cafe\u{301} U\u{308}ni\u{308}code",
        "0198c4f2-7d3e-7a10-9b6f-2e4c8d1a5f30",
    ),
    (
        "pi",
        "/Volumes/外部ディスク/プロジェクト 🚀",
        "ses_7Hq2LmN4pR6sT8vX0zB1cD3fG5",
    ),
    (
        "opencode",
        "/Users/sampleuser/Projects/\"quoted\" back\\slash\ttab\u{1}",
        "ses_1f2e3d4c5b6aZyXwVuTsRqPo",
    ),
    ("opencode", "", ""),
    (
        "opencode",
        "/tmp/all controls \u{0}\u{1}\u{2}\u{3}\u{4}\u{5}\u{6}\u{7}\u{8}\u{9}\u{a}\u{b}\u{c}\u{d}\u{e}\u{f}\u{10}\u{11}\u{12}\u{13}\u{14}\u{15}\u{16}\u{17}\u{18}\u{19}\u{1a}\u{1b}\u{1c}\u{1d}\u{1e}\u{1f} del \u{7f} slash /",
        "ses_\u{2028}\u{2029}\u{feff}",
    ),
];

#[test]
#[allow(deprecated)] // `session_ref_v1` is kept by llm-runner only for stored references.
fn stream_ref_matches_the_contract_session_ref() {
    #[derive(serde::Deserialize)]
    struct Vectors {
        cases: Vec<Case>,
    }
    #[derive(serde::Deserialize)]
    struct Case {
        name: String,
        bind: Bind,
        session_ref: String,
    }
    #[derive(serde::Deserialize)]
    struct Bind {
        harness: String,
        project_root: String,
        session: String,
    }
    // llm-runner 0.7.0 names sessions without the project folder; its original
    // folder-based reference survives as `session_ref_v1` with its own published
    // vectors. The stream names follow that original, never the new reference.
    let vectors: Vectors = serde_json::from_str(
        cortexkit_role_llm_runner::vectors::file("session-ref-v1.json")
            .expect("session-ref-v1 vectors"),
    )
    .unwrap();
    assert!(vectors.cases.len() >= 4, "the published vectors shrank");
    for case in &vectors.cases {
        let bind = &case.bind;
        assert_eq!(
            stream_ref(&bind.harness, &bind.project_root, &bind.session),
            case.session_ref,
            "published vector {}",
            case.name
        );
    }
    for (harness, root, session) in REALISTIC {
        assert_eq!(
            stream_ref(harness, root, session),
            cortexkit_role_llm_runner::session_ref_v1(harness, root, session),
            "{harness} {root:?} {session:?}"
        );
    }
}

#[test]
fn stream_ref_matches_pinned_names() {
    // Written out by hand so the names stay fixed after the contract's
    // original function is gone. The first row was also a published
    // llm-runner vector (`session-ref.json` before 0.7.0).
    let pinned = [
        (
            (
                "alfonso",
                "/Users/sampleuser/Work/Projects/CortexKit/broca",
                "bg_0123456789abcdef",
            ),
            "0ed3e544820e70a2988faa4522cb7717",
        ),
        (
            (
                "opencode",
                "/Users/sampleuser/Work/Projects/CortexKit/thalamus",
                "ses_2f1c9a7b3ffeK8nQd1xYv0aZ",
            ),
            "d67c38a46dbe0f35203f5e34f2ec163b",
        ),
        (
            (
                "pi",
                "/Users/jane/Library/Mobile Documents/com~apple~CloudDocs/Projekte/Café Ünïcode",
                "0198c4f2-7d3e-7a10-9b6f-2e4c8d1a5f30",
            ),
            "7c406cbbf89d75ab3d374ac4bdbb2741",
        ),
        (
            (
                "opencode",
                "/Users/sampleuser/Projects/\"quoted\" back\\slash\ttab\u{1}",
                "ses_1f2e3d4c5b6aZyXwVuTsRqPo",
            ),
            "a7aa4007469c5e61c94d5a3e00841de3",
        ),
    ];
    for ((harness, root, session), expected) in pinned {
        assert_eq!(
            stream_ref(harness, root, session),
            expected,
            "{harness} {root:?} {session:?}"
        );
    }
}
