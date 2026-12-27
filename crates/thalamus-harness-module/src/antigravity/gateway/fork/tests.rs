use super::*;

/// The answer's place in a base is decided when the base is taken. One that ends in the
/// same millisecond, but after that, stays out of it, in memory and in the saved file.
#[test]
fn an_answer_that_ends_in_the_millisecond_of_the_preparation_does_not_join_later() {
    let session = Session {
        session_ref: "chat".into(),
        run: RunBinding {
            run_id: "run".into(),
            turn_id: "turn".into(),
            model: "model".into(),
            route_id: "route".into(),
            input_token_limit: 1,
            output_token_limit: 1,
            spend_admission_id: None,
        },
    };
    let account = Account {
        account_id: "a".into(),
        credential_id: "c".into(),
        paid_credits: false,
    };
    let answered = || {
        let mut reply = Reply::default();
        reply.event(
            &json!({"candidates": [{"content": {"parts": [{"text": "Done."}]},
            "finishReason": "STOP"}]}),
        );
        reply
    };
    let kept = || {
        Arc::new(KeptRequest::new(
            &session,
            &json!({"contents": []}),
            None,
            &account,
            None,
            false,
            100,
        ))
    };
    let take = |request: &Arc<KeptRequest>| KeptBase {
        request: request.clone(),
        answer: request.answer_by(100),
    };
    let dir = tempfile::tempdir().unwrap();
    let saved = |base: &KeptBase, name: &str| {
        let path = dir.path().join(name);
        base.save(&path, "head", name, || {}).unwrap();
        ForkBase::load(&path, "head", name).unwrap().answer_joins()
    };
    let late = kept();
    let base = take(&late);
    late.finished(answered(), 100);
    assert!(!saved(&base, "late"));

    let early = kept();
    early.finished(answered(), 100);
    assert!(saved(&take(&early), "early"));
}
