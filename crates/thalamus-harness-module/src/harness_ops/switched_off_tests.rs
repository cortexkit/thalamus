//! The rows of a program that the person switched off in the settings.

use super::{samples::Capture, *};
use crate::harness_versions::Harness;

const VECTORS: &str = "test-vectors/thalamus-harness-switched-off-v1";
const OUTPUT: &str = "THALAMUS_HARNESS_SWITCHED_OFF_VECTOR_OUTPUT";

async fn record(wire: &mut DuplexStream, rig: &Rig, capture: &mut Capture, case: &str, op: &str) {
    let params = if op == "harness.status" {
        json!({})
    } else {
        claude()
    };
    call(wire, CALL, op, params.clone()).await;
    if op != "harness.status" {
        let corr = question(wire, op).await;
        approve(wire, corr).await;
    }
    let mut reply = answer(wire, CALL, FrameType::Response).await;
    let root = rig.path("");
    samples::remap_paths(&mut reply, root.to_str().unwrap().trim_end_matches('/'));
    let off = |row: &Value| row.get("switched_off").cloned();
    match reply["result"]["harnesses"].as_array() {
        Some(rows) => {
            let rows: Vec<_> = rows.iter().map(off).collect();
            assert_eq!(rows, [Some(json!(true)), None, None, None], "{case}");
        }
        None => assert_eq!(off(&reply["result"]), Some(json!(true)), "{case}"),
    }
    capture.body(case, "params", &params);
    capture.body(case, "reply", &reply);
}

/// The switch changes nothing else: the row still says what is on the computer, and an install
/// still installs.
#[tokio::test]
async fn the_row_of_a_switched_off_program_says_so_in_every_answer() {
    crate::runner::causes::without_causes_for_test(record_legacy_switched_off_rows()).await;
}

async fn record_legacy_switched_off_rows() {
    let daemon = Daemon::new();
    let mut capture = Capture::default();
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/claude.tgz", server.local_addr().unwrap());
    for (present, cases) in [
        (
            false,
            [
                ("remove", "harness.remove"),
                ("install", "harness.install"),
                ("installing", "harness.status"),
            ],
        ),
        (
            true,
            [
                ("ready", "harness.status"),
                ("install-ready", "harness.install"),
                ("remove-ready", "harness.remove"),
            ],
        ),
    ] {
        let rig = Rig::for_wire_with_list(samples::list(&url));
        if present {
            rig.script("bin/claude.exe", "echo '2.1.10 (Claude Code)'");
        }
        rig.reader.set_switched_off(vec![Harness::ClaudeCode]);
        let (_control, mut wire) = running(&daemon, &rig);
        bind(&mut wire, Principal::Direct).await;
        for (case, op) in cases {
            record(&mut wire, &rig, &mut capture, case, op).await;
        }
    }
    capture.finish(VECTORS, OUTPUT);
}
