//! The notices' text, pinned against AFT's own templates: `RENDERED` is what AFT's
//! OpenCode plugin code printed for `SAMPLES` (bun importing
//! `packages/opencode-plugin/src/bg-notifications.ts` at AFT 276f6b3 and calling
//! `formatSystemReminder`, `formatLongRunningReminder` and `formatPatternMatchReminder`
//! on each group).
use super::*;
use serde_json::json;

/// Pushes as AFT sends them, chosen to reach every branch of its templates: colour
/// codes, trailing and only-blank output, truncation, each status and duration member,
/// descendants and changed files, commands longer than the cut in UTF-16 units but not
/// in characters, and every watch-batch line kind.
const SAMPLES: &str = r##"{
  "completed": [
    {"type":"bash_completed","task_id":"bgb-1","session_id":"ses_bound","status":"completed","exit_code":0,"command":"cargo build","output_preview":"\u001b[32m   Compiling\u001b[0m thalamus\nFinished `dev` profile\n\n\n","output_truncated":false,"tokens_skipped":false,"live_descendants":null},
    {"type":"bash_completed","task_id":"bgb-2","session_id":"ses_bound","status":"failed","exit_code":2,"command":"make test","output_preview":"line one\nline two \"quoted\"","output_truncated":true,"tokens_skipped":false,"status_reason":"exit status 2","live_descendants":null,"live_descendants_summary":"2 child processes are still running: sleep (pid 41), tail (pid 42)","_bash_changed_files":{"text":"Changed files: src/a.rs, src/b.rs"}},
    {"type":"bash_completed","task_id":"bgb-3","session_id":"ses_bound","status":"timed_out","exit_code":null,"command":"sleep 999","output_preview":"   \n\t","output_truncated":false,"tokens_skipped":true,"output_incomplete":true,"live_descendants":null,"duration_ms":125400},
    {"type":"bash_completed","task_id":"bgb-4","session_id":"ses_bound","status":"killed","exit_code":137,"command":"yes","output_preview":"y\ny","output_truncated":false,"tokens_skipped":false,"live_descendants":null,"runtime_ms":999.5},
    {"type":"bash_completed","task_id":"bgb-5","session_id":"ses_bound","status":"running","exit_code":null,"command":"odd","output_preview":"","output_truncated":false,"tokens_skipped":false,"live_descendants":null,"status_reason":"","runtime":4500},
    {"type":"bash_completed","task_id":"bgb-6","session_id":"ses_bound","status":"failed","exit_code":null,"command":"pty","output_preview":"\u001b[1;31mERR\u001b[m \u001b(Bdone\u001b[","output_truncated":false,"tokens_skipped":false,"live_descendants":null,"duration_ms":61500}
  ],
  "completed_short": [
    {"type":"bash_completed","task_id":"bgb-7","session_id":"ses_bound","status":"completed","exit_code":0,"command":"true","output_preview":"ok","output_truncated":false,"tokens_skipped":false,"live_descendants":null}
  ],
  "long_running": [
    {"type":"bash_long_running","task_id":"bgb-8","session_id":"ses_bound","command":"npm run dev","elapsed_ms":300000},
    {"type":"bash_long_running","task_id":"bgb-9","session_id":"ses_bound","command":"python3 -c 'print(\"ünïcödé ✓ 🚀 x\")'; echo aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","elapsed_ms":999},
    {"type":"bash_long_running","task_id":"bgb-10","session_id":"ses_bound","command":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa🚀🚀","elapsed_ms":61000}
  ],
  "pattern_match": [
    {"type":"bash_pattern_match","task_id":"bgb-11","session_id":"ses_bound","watch_id":"w1","match_text":"ERROR \"db\"\tdown","match_offset":120,"context":"before\nERROR \"db\"\tdown\nafter","once":true,"reason":"pattern_match"},
    {"type":"bash_pattern_match","task_id":"bgb-12","session_id":"ses_bound","watch_id":"w2","match_text":"ready","match_offset":7,"context":"","once":false,"reason":"pattern_match"},
    {"type":"bash_pattern_match","task_id":"bgb-13","session_id":"ses_bound","watch_id":"w3","match_text":"","match_offset":0,"context":"exit code 1\nstderr tail","once":true,"reason":"task_exit"},
    {"type":"bash_pattern_match","task_id":"bgb-14","session_id":"ses_bound","watch_id":"w4","match_text":"warn","match_offset":40,"context":"warn","once":false,"reason":"pattern_match","batch":{"lines":[{"stream":"output","offset":40,"end_offset":45,"count":1,"text":"warn: a"},{"stream":"stderr","offset":80,"end_offset":90,"count":3,"text":"warn: b\nx"},{"stream":"output","offset":200,"end_offset":9000,"count":1,"text":"","unavailable":true},{"stream":"output","offset":9000,"end_offset":20000,"count":2,"text":"","unavailable":true}],"dropped_lines":5,"skipped_long_lines":0,"first_dropped_offset":300,"first_dropped_stream":"stderr","masking_limit_bytes":10000}},
    {"type":"bash_pattern_match","task_id":"bgb-15","session_id":"ses_bound","watch_id":"w5","match_text":"x","match_offset":1,"context":"x","once":false,"reason":"pattern_match","batch":{"lines":[{"stream":"output","offset":1,"end_offset":3,"count":1,"text":"x1","unavailable":true}],"dropped_lines":0,"skipped_long_lines":2,"first_dropped_offset":null,"first_dropped_stream":null,"retry_gap":{"reason":"retry_overflow","dropped_notifications":4,"known_missing_occurrences":0,"stream":"stderr","first_offset":77}}},
    {"type":"bash_pattern_match","task_id":"bgb-16","session_id":"ses_bound","watch_id":"w6","match_text":"y","match_offset":2,"context":"y","once":false,"reason":"task_exit","batch":{"lines":[],"dropped_lines":0,"skipped_long_lines":0,"first_dropped_offset":null,"first_dropped_stream":null,"retry_gap":{"reason":"retry_overflow","dropped_notifications":1,"known_missing_occurrences":1}}},
    {"type":"bash_pattern_match","task_id":"bgb-17","session_id":"ses_bound","watch_id":"w7","match_text":"z","match_offset":3,"context":"z","once":false,"reason":"pattern_match","batch":{"lines":[{"stream":"output","offset":5,"end_offset":6,"count":1,"text":"z"}],"dropped_lines":0,"skipped_long_lines":0,"first_dropped_offset":null,"first_dropped_stream":null,"retry_gap":{"reason":"retry_overflow","dropped_notifications":2,"known_missing_occurrences":3,"first_offset":9}}}
  ]
}"##;

/// AFT's templates' output for each group of `SAMPLES`.
const RENDERED: &str = r##"{
  "completed": "<system-reminder>\n[BACKGROUND BASH COMPLETED]\n- task bgb-1 (exit 0)\n       Compiling thalamus\n    Finished `dev` profile\n- task bgb-2 (exit 2)\n    [exit status 2]\n    …\n    line one\n    line two \"quoted\"\n    2 child processes are still running: sleep (pid 41), tail (pid 42)\nChanged files: src/a.rs, src/b.rs\n- task bgb-3 (timed out, 2m 5s)\n    [PTY output may be incomplete]\n- task bgb-4 (killed, 1000ms)\n    y\n    y\n- task bgb-5 (running, 5s)\n- task bgb-6 (failed, 1m 2s)\n    ERR \u001b(Bdone\u001b[\n\nFor truncated tasks, use bash_status({ taskId: \"...\" }) to retrieve full output.\n</system-reminder>",
  "completed_short": "<system-reminder>\n[BACKGROUND BASH COMPLETED]\n- task bgb-7 (exit 0)\n    ok\n</system-reminder>",
  "long_running": "<system-reminder>\n[BACKGROUND BASH STILL RUNNING]\n- bgb-8 still running after 5m 0s: npm run dev\n- bgb-9 still running after 999ms: python3 -c 'print(\"ünïcödé ✓ 🚀 x\")'; echo aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa…\n- bgb-10 still running after 1m 1s: aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa🚀🚀\nUse bash_status({ taskId: \"...\" }) to inspect output or bash_kill({ taskId: \"...\" }) to terminate.\n</system-reminder>",
  "pattern_match": "<system-reminder>\n[BG BASH NOTIFY]\n- task bgb-11 matched \"ERROR \\\"db\\\"\\tdown\" (offset 120):\n      > before\n      > ERROR \"db\"\tdown\n      > after\n- task bgb-12 matched \"ready\" (offset 7):\n      > ready\n- task bgb-13 exited:\n      > exit code 1\n      > stderr tail\n- task bgb-14 matching lines:\n      > output byte 40: warn: a\n      > stderr byte 80 ×3: warn: b\n      > x\n      > output byte 200: 1 matching line over 10 KiB was not shown; AFT can check lines only up to 10 KiB for secrets.\n      > output byte 9000 ×2: 2 matching lines over 10 KiB were not shown; AFT can check lines only up to 10 KiB for secrets.\n      > 5 matching lines dropped. Read them with bash_status({ taskId: \"bgb-14\", stderrOffset: 300 }).\n- task bgb-15 matching lines:\n      > output byte 1: 1 matching line over 8 KiB was not shown; AFT can check lines only up to 8 KiB for secrets.\n      > 0 matching lines dropped. 2 lines longer than 64 KiB were skipped, so the scan is incomplete. Read them with bash_status({ taskId: \"bgb-15\", outputOffset: 0 }).\n      > Some watch notices were lost: a stalled connection dropped 4 of them, and they cannot be recovered. Some matches may be missing. Read the task output with bash_status({ taskId: \"bgb-15\", stderrOffset: 77 }).\n- task bgb-16 matching lines:\n      > Some watch notices were lost: a stalled connection dropped 1 of them, and they cannot be recovered. At least 1 match is missing. Read the task output with bash_status({ taskId: \"bgb-16\", outputOffset: 0 }).\n- task bgb-17 matching lines:\n      > output byte 5: z\n      > Some watch notices were lost: a stalled connection dropped 2 of them, and they cannot be recovered. At least 3 matches are missing. Read the task output with bash_status({ taskId: \"bgb-17\", outputOffset: 9 }).\n</system-reminder>"
}"##;

fn group<'a>(samples: &'a Value, name: &str) -> Vec<&'a Value> {
    samples[name].as_array().unwrap().iter().collect()
}

#[test]
fn each_kind_renders_exactly_what_afts_plugin_showed() {
    let samples: Value = serde_json::from_str(SAMPLES).unwrap();
    let rendered: Value = serde_json::from_str(RENDERED).unwrap();
    for (name, kind) in [
        ("completed", Kind::Completed),
        ("completed_short", Kind::Completed),
        ("long_running", Kind::LongRunning),
        ("pattern_match", Kind::PatternMatch),
    ] {
        assert_eq!(
            kind.render(&group(&samples, name)),
            rendered[name].as_str().unwrap(),
            "{name}"
        );
    }
}

/// One batch makes one notice per kind, in AFT's order, each listing its kind's pushes
/// in the order they came under a key built from their sorted identities. Only a finished
/// command may start a run; a command still running and a watched line may not.
#[test]
fn a_batch_makes_one_notice_per_kind() {
    let samples: Value = serde_json::from_str(SAMPLES).unwrap();
    let mut pushes = vec![
        samples["pattern_match"][1].clone(),
        samples["completed"][1].clone(),
        samples["long_running"][0].clone(),
        samples["completed"][0].clone(),
    ];
    pushes.push(samples["completed"][1].clone());
    let made = notices("ses_bound", &pushes, |_| false);
    let completed = [&samples["completed"][1], &samples["completed"][0]];
    assert_eq!(
        made,
        vec![
            ProviderNotice {
                pushes: completed.iter().map(|push| (*push).clone()).collect(),
                send_id: "bash_completed:bgb-1,bgb-2".into(),
                text: Kind::Completed.render(&completed),
                wakes: true,
                keys: vec!["bash_completed:bgb-2".into(), "bash_completed:bgb-1".into()],
            },
            ProviderNotice {
                send_id: "bash_long_running:bgb-8@300000".into(),
                pushes: vec![samples["long_running"][0].clone()],
                text: Kind::LongRunning.render(&[&samples["long_running"][0]]),
                wakes: false,
                keys: vec!["bash_long_running:bgb-8@300000".into()],
            },
            ProviderNotice {
                send_id: "bash_pattern_match:bgb-12/w2@7".into(),
                pushes: vec![samples["pattern_match"][1].clone()],
                text: Kind::PatternMatch.render(&[&samples["pattern_match"][1]]),
                wakes: false,
                keys: vec!["bash_pattern_match:bgb-12/w2@7".into()],
            },
        ]
    );
}

/// A push for another session, of another kind, missing a member AFT's plugin required,
/// or already reported makes no notice.
#[test]
fn pushes_not_for_the_session_or_already_sent_make_none() {
    let completion = |task: &str, session: &str| {
        json!({"type": "bash_completed", "task_id": task, "session_id": session,
            "status": "completed", "exit_code": 0, "command": "true", "output_preview": ""})
    };
    let mut no_exit = completion("bgb-4", "ses_bound");
    no_exit.as_object_mut().unwrap().remove("exit_code");
    let pushes = vec![
        completion("bgb-1", "ses_native"),
        completion("bgb-2", "ses_bound"),
        completion("bgb-3", "ses_bound"),
        no_exit,
        json!({"type": "configure_warnings", "session_id": "ses_bound", "warnings": []}),
        json!({"type": "bash_long_running", "task_id": "bgb-5", "session_id": "ses_bound",
            "command": "x"}),
    ];
    let made = notices("ses_bound", &pushes, |key| key == "bash_completed:bgb-2");
    assert_eq!(made.len(), 1, "{made:?}");
    assert_eq!(made[0].send_id, "bash_completed:bgb-3");
    assert_eq!(made[0].keys, vec!["bash_completed:bgb-3".to_owned()]);
    assert!(notices("ses_other", &pushes, |_| false).is_empty());
}

#[test]
fn numbers_print_as_javascript_prints_them() {
    for (value, printed) in [
        (0.0, "0"),
        (-0.0, "0"),
        (300000.0, "300000"),
        (1234.5, "1234.5"),
        (0.5, "0.5"),
        (0.000001, "0.000001"),
        (1.5e-7, "1.5e-7"),
        (1e21, "1e+21"),
        (123456789012345680000.0, "123456789012345680000"),
        (-2.25, "-2.25"),
        (f64::NAN, "NaN"),
    ] {
        assert_eq!(js_number(value), printed, "{value}");
    }
}
