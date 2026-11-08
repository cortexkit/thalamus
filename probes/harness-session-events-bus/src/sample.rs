use thalamus_harness::{
    contract::{AdapterEvent, AdapterEventKind, FactSource, HarnessIdentity, Quality, SessionId},
    session_events::{Observation, Scope, SessionBinding},
};

pub fn sample() -> (SessionBinding, AdapterEvent, Observation) {
    (
        SessionBinding::new(
            // A Pi head's session is hosted by the `thalamus-harness` runner.
            "thalamus-harness",
            HarnessIdentity::Pi,
            "pi-session",
            Some(Scope::new("reserved:prefrontal-core", "carrier", 1).unwrap()),
        )
        .expect("pi has a v1 wire value"),
        AdapterEvent {
            session: SessionId("module-session".into()),
            sequence: 1,
            quality: Quality::Strong,
            source: FactSource::Protocol,
            kind: AdapterEventKind::Idle,
        },
        Observation {
            at_ms: 42,
            ..Observation::default()
        },
    )
}
