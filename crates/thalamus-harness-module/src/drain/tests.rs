use super::*;
use subc_protocol::session::ModuleControlCommand;
use subc_protocol::RouteCloseReason as ProtocolReason;

/// Every reason the protocol defines. A reason added to the protocol stops this test
/// module compiling until it is listed here, so the decode tests below always cover the
/// whole set.
fn every_protocol_reason() -> Vec<ProtocolReason> {
    use ProtocolReason::*;
    let all = vec![
        Reload,
        Restart,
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
            | Disable
            | Crash
            | CapabilityDenied
            | ScopeEnded
            | ScopeCarrierRemoved
            | ScopeDelegationChanged
            | ScopeParentEnded => {}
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

#[test]
fn the_stop_bound_is_25_seconds() {
    assert_eq!(STOP_BOUND, Duration::from_secs(25));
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
    let now = Instant::now();
    let wall_now = UNIX_EPOCH + Duration::from_millis(1_800_000_000_000);
    assert_eq!(
        stop_deadline(Some(&notice), now, wall_now),
        now + Duration::from_secs(7)
    );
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

/// A stop ends by the notice's deadline when one came, at once when that deadline has
/// passed, and [`STOP_BOUND`] after the connection ended when there was no notice.
#[test]
fn the_stop_deadline_is_the_notices_or_the_stop_bound() {
    let now = Instant::now();
    let wall_now = UNIX_EPOCH + Duration::from_secs(1_800_000_000);
    let notice = |deadline: SystemTime| Notice {
        reason: RouteCloseReason::Disable,
        deadline,
    };
    assert_eq!(
        stop_deadline(
            Some(&notice(wall_now + Duration::from_secs(40))),
            now,
            wall_now
        ),
        now + Duration::from_secs(40)
    );
    assert_eq!(
        stop_deadline(
            Some(&notice(wall_now - Duration::from_secs(1))),
            now,
            wall_now
        ),
        now
    );
    assert_eq!(stop_deadline(None, now, wall_now), now + STOP_BOUND);
}

#[tokio::test]
async fn a_later_notice_replaces_an_earlier_one() {
    let drain = Drain::default();
    assert_eq!(drain.notice(), None);
    let first = UNIX_EPOCH + Duration::from_secs(10);
    let second = UNIX_EPOCH + Duration::from_secs(20);
    drain.on_draining(RouteCloseReason::Restart, first).await;
    drain.on_draining(RouteCloseReason::Disable, second).await;
    assert_eq!(
        drain.notice(),
        Some(Notice {
            reason: RouteCloseReason::Disable,
            deadline: second,
        })
    );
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
