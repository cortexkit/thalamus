use super::*;
use cortexkit_role_llm_runner::fork_answer::ForkEffort;

fn listed() -> Forks {
    let forks = Forks::default();
    forks.set_effort_models(vec![effort::RecordedModel {
        host: crate::opencode2::HARNESS,
        provider: "anthropic",
        model: "claude-probe",
        requires_adaptive: true,
    }]);
    forks
}

fn model() -> Value {
    json!({"providerID":"anthropic", "id":"claude-probe", "variant":"high"})
}
fn variants() -> Vec<Value> {
    vec![
        json!({"providerID":"anthropic", "id":"claude-probe", "variants":[{"id":"low"}, {"id":"medium"}, {"id":"high"}]}),
    ]
}
fn hint() -> effort::Hint {
    effort::Hint {
        effort: ForkEffort::Low,
        requires_adaptive: true,
    }
}

#[test]
fn fork_effort_opencode_uses_frozen_assistant_variant_and_an_explicitly_listed_target() {
    let user = json!({"type":"assistant", "model":model()});
    let mut live_model = model();
    live_model["variant"] = json!("low");
    let changed = choose_effort(&listed(), &live_model, &user, &variants(), hint()).unwrap();
    assert_eq!(
        changed.previous, "high",
        "live session variant is not the head request effort"
    );
    assert_eq!(changed.effort, ForkEffort::Low);
    assert_eq!(changed.model["variant"], "low");
    assert_eq!(changed.marker(), json!({"effort":"low", "previous":"high"}));
    assert_eq!(user["model"]["variant"], "high", "the base is unchanged");
    assert!(choose_effort(&listed(), &model(), &user, &[], hint()).is_none());
    let mut missing = variants();
    missing[0]["variants"] = json!([{"id":"high"}]);
    assert!(choose_effort(&listed(), &model(), &user, &missing, hint()).is_none());
    let mut wrong_model = variants();
    wrong_model[0]["id"] = json!("other");
    assert!(choose_effort(&listed(), &model(), &user, &wrong_model, hint()).is_none());
}

#[test]
fn fork_effort_opencode_keeps_unlisted_unknown_equal_and_lower_heads() {
    for previous in ["low", "none", "default", "fast"] {
        let mut user = json!({"type":"assistant", "model":model()});
        user["model"]["variant"] = json!(previous);
        assert!(choose_effort(&listed(), &model(), &user, &variants(), hint()).is_none());
    }
    let user = json!({"type":"assistant", "model":model()});
    assert!(choose_effort(&Forks::default(), &model(), &user, &variants(), hint()).is_none());
    let mut other_provider = user.clone();
    other_provider["model"]["providerID"] = json!("another");
    assert!(choose_effort(&listed(), &model(), &other_provider, &variants(), hint()).is_none());
    let high = effort::Hint {
        effort: ForkEffort::High,
        requires_adaptive: true,
    };
    assert!(choose_effort(&listed(), &model(), &user, &variants(), high).is_none());
    let mut medium = user.clone();
    medium["model"]["variant"] = json!("medium");
    assert!(choose_effort(&listed(), &model(), &medium, &variants(), high).is_none());
    for previous in ["xhigh", "max"] {
        let mut user = user.clone();
        user["model"]["variant"] = json!(previous);
        let change = choose_effort(&listed(), &model(), &user, &variants(), high).unwrap();
        assert_eq!(change.effort, ForkEffort::High);
        assert_eq!(change.previous, previous);
    }
}

#[test]
fn fork_effort_opencode_reports_only_after_the_plugin_member_is_sent() {
    let change = choose_effort(
        &listed(),
        &model(),
        &json!({"type":"assistant", "model":model()}),
        &variants(),
        hint(),
    )
    .unwrap();
    let flight = Flight::new(
        "f".into(),
        "a".into(),
        1,
        "r".into(),
        "s".into(),
        "c".into(),
        json!({}),
        None,
        json!({}),
    )
    .with_effort(Some(change));
    assert_eq!(flight.effort_applied(), None);
    flight.effort_sent();
    assert_eq!(flight.effort_applied(), None);
    flight.effort_prompt_sent();
    assert_eq!(flight.effort_applied(), Some(ForkEffort::Low));
    let unchanged = Flight::new(
        "f".into(),
        "a".into(),
        1,
        "r".into(),
        "s".into(),
        "c".into(),
        json!({}),
        None,
        json!({}),
    );
    unchanged.effort_sent();
    unchanged.effort_prompt_sent();
    assert_eq!(unchanged.effort_applied(), None);
}
