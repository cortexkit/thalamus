use super::*;
use crate::native_tools::{All, Allow, Selection};

fn selection(allow: Allow) -> Selection {
    Selection {
        preset: Some("head".into()),
        params: None,
        allow,
        module_id: "core".into(),
    }
}

/// The same launch keeps its id across retries; narrowing its tools gives a new one.
#[test]
fn a_relaunch_with_other_tools_gets_another_open_id() {
    let all = [selection(Allow::All(All::All))];
    let named = [selection(Allow::Names(vec!["ask".into()]))];
    assert_eq!(
        relaunch_open_id("s", 1, 2, &all),
        relaunch_open_id("s", 1, 2, &all)
    );
    assert_ne!(
        relaunch_open_id("s", 1, 2, &all),
        relaunch_open_id("s", 1, 2, &named)
    );
}
