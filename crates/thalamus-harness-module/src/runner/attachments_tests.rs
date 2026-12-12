use crate::runner::attachments::check_model;
use crate::runner::Refusal;
use cortexkit_role_llm_runner::errors;
use cortexkit_role_llm_runner::read::HeadInput;

/// The input an OpenCode 2 session's model of input kinds `kinds` has, as the OpenCode
/// 2 host describes it.
fn opencode2_input(kinds: &[&str]) -> HeadInput {
    let kinds: Vec<String> = kinds.iter().map(|kind| (*kind).to_owned()).collect();
    serde_json::from_value(crate::opencode2::head_input(Some(&kinds))).unwrap()
}

/// OpenCode 2 sends a `text/plain` file to the model as text, so the file goes to any
/// model, a text-only one included, while every other type still needs the model to
/// take it. Only OpenCode 2 sessions take a text file whatever their model lists.
#[test]
fn an_opencode2_model_takes_a_text_file_whatever_input_kinds_it_lists() {
    let opencode2 = crate::runner::host::OPENCODE2;
    let text_only = opencode2_input(&["text"]);
    let images = opencode2_input(&["text", "image"]);
    for input in [&text_only, &images, &HeadInput::new("no")] {
        assert!(check_model(input, "text/plain", opencode2).is_ok());
    }
    let code = |result: Result<(), Refusal>| result.err().map(|refusal| refusal.code);
    let unsupported = Some(errors::MEDIA_UNSUPPORTED.to_owned());
    assert_eq!(
        code(check_model(&text_only, "image/png", opencode2)),
        unsupported
    );
    assert_eq!(code(check_model(&images, "image/png", opencode2)), None);
    for other in ["text/markdown", "text/html", "application/json"] {
        assert_eq!(
            code(check_model(&images, other, opencode2)),
            unsupported,
            "{other}"
        );
    }
    assert_eq!(
        code(check_model(
            &text_only,
            "text/plain",
            crate::runner::host::PI
        )),
        unsupported
    );
}
