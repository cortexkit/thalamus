//! What goes on for a chat whose Claude Code was stopped because the chat stood idle.
use super::uploads::Chat;
use super::*;
use crate::claude_code::gateway::GatewaySessions as _;

/// The gateway keeps the provider's cache warm by what the host answers here, and goes on
/// while the chat has no process.
#[tokio::test]
async fn the_cache_of_a_chat_stopped_while_idle_is_still_kept_warm() {
    let rig = Chat::answered("claude-idle-stop-warm").await.rig;
    let reference = rig.reference();
    let asked = json!({"ttl": "long", "keep_warm": "always"});
    let mut session = rig.runner.session(&reference).unwrap().unwrap();
    session.head = true;
    session.frozen.make_mut().insert("cache".into(), asked);
    rig.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    let answers = || {
        (
            rig.host.warmable(&reference),
            rig.host.warm_policy(&reference),
            rig.host.warm_dir(&reference),
        )
    };
    let before = answers();
    assert!(
        before.0 == Ok(true) && matches!(before.1, Ok(Some(_))) && before.2.is_some(),
        "{before:?}"
    );
    let watcher = rig.runner.spawn_watcher();
    rig.runner.idle_for_long(&reference).await;
    watcher.abort();
    assert_eq!(answers(), before);
}
