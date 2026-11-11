use super::*;
use crate::logging::tests::Lines;
use std::time::Duration;

#[test]
fn long_writer_calls_report_the_call_site_but_fast_writes_do_not() {
    let rig = stand_in::fixture();
    let (lines, _guard) = Lines::of(&["long writer call"]);
    rig.runner
        .store
        .write("slow", |_| {
            std::thread::sleep(Duration::from_millis(300));
            Ok(())
        })
        .unwrap();
    let logged = lines.taken();
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert_eq!(logged[0].target, "store");
    assert_eq!(logged[0].fields["session"], "slow");
    assert!(logged[0].fields["caller"].starts_with(&format!("{}:", file!())));
    assert!(logged[0].fields["held_ms"].parse::<u64>().unwrap() >= 300);
    rig.runner
        .store
        .write("fast", |_| {
            std::thread::sleep(Duration::from_millis(1));
            Ok(())
        })
        .unwrap();
    assert!(lines.taken().is_empty());
}
