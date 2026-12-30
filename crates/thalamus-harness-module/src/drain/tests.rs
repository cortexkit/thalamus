use super::*;

#[tokio::test]
async fn personal_and_managed_runners_both_stop_admitting_calls_during_the_drain() {
    let managed = crate::runner::stand_in::fixture();
    let personal = crate::runner::stand_in::fixture();
    let drain = Drain::default();
    drain.set_runner(&managed.runner);
    drain.set_personal_runner(&personal.runner);
    let settlement = drain
        .on_draining(Notice {
            reason: RouteCloseReason::DaemonShutdown,
            deadline: SystemTime::now() + STOP_BOUND,
            accepting: true,
        })
        .unwrap();
    assert!(settlement.managed.is_some());
    assert!(settlement.personal.is_some());
    assert!(managed.runner.begin_daemon_shutdown(true).is_none());
    assert!(personal.runner.begin_daemon_shutdown(true).is_none());
}
use subc_protocol::session::ModuleControlCommand;
use subc_protocol::RouteCloseReason as ProtocolReason;

/// Every reason known to this protocol release. The SDK's enum is non-exhaustive;
/// unfamiliar wire reasons are covered separately and must stop hosts, not keep them.
fn every_protocol_reason() -> Vec<ProtocolReason> {
    use ProtocolReason::*;
    let all = vec![
        Reload,
        Restart,
        DaemonShutdown,
        Disable,
        Crash,
        CapabilityDenied,
        ScopeEnded,
        ScopeCarrierRemoved,
        ScopeDelegationChanged,
        ScopeParentEnded,
    ];
    for reason in &all {
        match reason {
            Reload
            | Restart
            | DaemonShutdown
            | Disable
            | Crash
            | CapabilityDenied
            | ScopeEnded
            | ScopeCarrierRemoved
            | ScopeDelegationChanged
            | ScopeParentEnded => {}
            _ => panic!("add the new known protocol reason to the drain cases"),
        }
    }
    all
}

/// The protocol's wire spelling of `reason`, as the daemon sends it.
fn wire_name(reason: ProtocolReason) -> String {
    match serde_json::to_value(reason).unwrap() {
        serde_json::Value::String(name) => name,
        other => panic!("{reason:?} is not a string on the wire: {other}"),
    }
}

/// The body of the drain notice the daemon sends, encoded with the protocol's own type.
fn notice_body(reason: ProtocolReason, deadline_ms: u64) -> Vec<u8> {
    serde_json::to_vec(&ModuleControlCommand::Draining {
        reason,
        deadline_ms,
    })
    .unwrap()
}

/// Bound the module's own stop after the control connection ends.
#[test]
fn the_stop_bound_is_20_seconds() {
    assert_eq!(STOP_BOUND, Duration::from_secs(20));
}

/// Each reason the daemon can send decodes to the SDK reason of the same wire name,
/// which is what `ModuleHandler::on_draining` would receive, and none of them is left
/// unnamed. The deadline is the absolute Unix time the notice carries.
#[test]
fn every_protocol_reason_decodes_as_the_sdk_names_it() {
    let deadline_ms = 1_800_000_000_123;
    for reason in every_protocol_reason() {
        let name = wire_name(reason);
        let notice = decode(&notice_body(reason, deadline_ms))
            .unwrap_or_else(|| panic!("the {name} notice did not decode"));
        assert_eq!(notice.reason, RouteCloseReason::from_wire(&name), "{name}");
        assert!(
            !matches!(notice.reason, RouteCloseReason::Unknown(_)),
            "the SDK has no name for the protocol's {name}"
        );
        assert_eq!(
            notice.deadline,
            UNIX_EPOCH + Duration::from_millis(deadline_ms),
            "{name}"
        );
    }
}

/// Only `restart` with the carried-containment setting on keeps the hosts. The same
/// `restart` with the setting off, every other reason the protocol defines, a reason this
/// build doesn't know, and no notice at all each end the hosts.
#[test]
fn only_a_restart_with_carried_containment_keeps_the_hosts() {
    let mut reasons: Vec<Option<RouteCloseReason>> = every_protocol_reason()
        .into_iter()
        .map(|reason| Some(RouteCloseReason::from_wire(&wire_name(reason))))
        .collect();
    reasons.push(Some(RouteCloseReason::Unknown("a_later_reason".into())));
    reasons.push(None);
    for reason in &reasons {
        for carry_containment in [false, true] {
            let expected = if carry_containment && reason == &Some(RouteCloseReason::Restart) {
                Row::KeepHosts
            } else {
                Row::StopHosts
            };
            assert_eq!(
                row(reason.as_ref(), carry_containment),
                expected,
                "{reason:?} with carry_containment {carry_containment}"
            );
        }
    }
}

#[test]
fn daemon_shutdown_notice_decodes_and_stops_even_carried_hosts() {
    let notice = decode(
        br#"{"op":"module.draining","reason":"daemon_shutdown","deadline_ms":1800000000123}"#,
    )
    .expect("a daemon shutdown arrives as a drain notice");
    assert!(
        !matches!(notice.reason, RouteCloseReason::Unknown(_)),
        "{notice:?}"
    );
    assert_eq!(notice.reason, RouteCloseReason::DaemonShutdown);
    assert_eq!(
        notice.deadline,
        UNIX_EPOCH + Duration::from_millis(1_800_000_000_123)
    );
    assert!(!notice.accepting_shutdown());
    assert_eq!(row(Some(&notice.reason), true), Row::StopHosts);
}

/// A reason this build has no name for still arrives, with its deadline, and ends the
/// hosts even with the carried-containment setting on.
#[test]
fn an_unknown_reason_is_terminal_and_keeps_its_deadline() {
    let body = serde_json::json!({
        "op": "module.draining",
        "reason": "a_later_reason",
        "deadline_ms": 1_800_000_007_000_u64,
    });
    let notice = decode(body.to_string().as_bytes()).expect("an unknown reason is still a notice");
    assert_eq!(
        notice.reason,
        RouteCloseReason::Unknown("a_later_reason".into())
    );
    assert_eq!(
        notice.deadline,
        UNIX_EPOCH + Duration::from_millis(1_800_000_007_000)
    );
    assert_eq!(row(Some(&notice.reason), true), Row::StopHosts);
}

/// Route lifecycle pushes also carry a `reason`, and are not drain notices. Neither is a
/// drain notice that lacks its reason or its deadline, nor a body that isn't JSON.
#[test]
fn other_pushes_are_not_drain_notices() {
    for body in [
        serde_json::json!({"op": "route.closing", "channels": [3], "reason": "restart"})
            .to_string(),
        serde_json::json!({"op": "route.closed", "channels": [3], "reason": "disable"}).to_string(),
        serde_json::json!({"op": "module.draining", "reason": "restart"}).to_string(),
        serde_json::json!({"op": "module.draining", "deadline_ms": 5}).to_string(),
        serde_json::json!({"op": "module.draining", "reason": 1, "deadline_ms": 5}).to_string(),
        "not json".to_owned(),
    ] {
        assert_eq!(decode(body.as_bytes()), None, "{body}");
    }
}

/// A stop uses [`STOP_BOUND`] from the end of the control connection, regardless of
/// when the daemon's drain notice said it would finish waiting.
#[test]
fn a_stop_has_the_stop_bound_from_the_end_of_the_connection() {
    let now = Instant::now();
    assert_eq!(stop_deadline(now), now + STOP_BOUND);
}

#[tokio::test]
async fn a_later_notice_replaces_an_earlier_one() {
    let drain = Drain::default();
    assert_eq!(drain.notice(), None);
    let first = UNIX_EPOCH + Duration::from_secs(10);
    let second = UNIX_EPOCH + Duration::from_secs(20);
    let first = Notice {
        reason: RouteCloseReason::Restart,
        deadline: first,
        accepting: false,
    };
    let second = Notice {
        reason: RouteCloseReason::Disable,
        deadline: second,
        accepting: false,
    };
    drain.on_draining(first);
    drain.on_draining(second.clone());
    assert_eq!(drain.notice(), Some(second));
}

/// The control loop hands a drain notice to [`Drain::on_draining`] and keeps serving:
/// a route lifecycle push after it doesn't replace it, and the connection still ends on
/// the daemon's GOODBYE.
#[tokio::test]
async fn the_control_loop_records_the_drain_notice_and_serves_on_to_goodbye() {
    use subc_protocol::{Flags, Frame, FrameType, Priority};
    let push = |ty: FrameType, body: Vec<u8>| {
        Frame::build(
            ty,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            0,
            body,
        )
        .unwrap()
    };
    let (mut module, mut daemon) = tokio::io::duplex(16_384);
    let (tx, _rx) = tokio::sync::mpsc::channel(8);
    let drain = Drain::default();
    let deadline_ms = 1_800_000_030_000;
    for frame in [
        push(
            FrameType::Push,
            notice_body(ProtocolReason::Restart, deadline_ms),
        ),
        push(
            FrameType::Push,
            serde_json::to_vec(&serde_json::json!({
                "op": "route.closing", "channels": [3], "reason": "disable",
            }))
            .unwrap(),
        ),
        push(FrameType::Goodbye, Vec::new()),
    ] {
        subc_transport::write_frame(&mut daemon, &frame)
            .await
            .unwrap();
    }
    let served = tokio::time::timeout(
        Duration::from_secs(5),
        crate::wire::serve_with_drain(
            &mut module,
            &tx,
            std::sync::Arc::new(crate::health::Health::default()),
            None,
            None,
            &drain,
        ),
    )
    .await
    .expect("the control loop did not end on GOODBYE");
    assert!(served.is_ok(), "{served:?}");
    assert_eq!(
        drain.notice(),
        Some(Notice {
            reason: RouteCloseReason::Restart,
            deadline: UNIX_EPOCH + Duration::from_millis(deadline_ms),
            accepting: false,
        })
    );
}

/// A restart that would keep the hosts is made terminal when a held host's digests differ
/// from what the configuration on disk now gives it; the digests are compared only for
/// that row, and a stop that is terminal anyway stays so.
#[test]
fn a_restart_whose_held_digests_differ_is_terminal() {
    let restart = RouteCloseReason::Restart;
    assert_eq!(row_checked(Some(&restart), true, Vec::new), Row::KeepHosts);
    assert_eq!(
        row_checked(Some(&restart), true, || vec!["opencode2: held as …".into()]),
        Row::StopHosts
    );
    assert_eq!(
        row_checked(Some(&restart), false, || panic!(
            "compared for a terminal stop"
        )),
        Row::StopHosts
    );
    assert_eq!(
        row_checked(None, true, || panic!("compared for a terminal stop")),
        Row::StopHosts
    );
}
