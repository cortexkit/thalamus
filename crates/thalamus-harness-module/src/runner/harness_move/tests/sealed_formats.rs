//! Which formats a chat's sealed messages need, said before anything stops: a coordinator offers a
//! runner only when that runner reads them all.
use super::*;
use cortexkit_role_llm_runner::sealed::{check_formats, missing_format, Formats, SealedHistory};

async fn head(rig: &Rig) -> Value {
    let owner = owner_of(rig);
    let head = dispatch(&rig.runner, &owner, "session.head", json!({}));
    head.await.unwrap()
}

#[tokio::test]
async fn a_chat_says_which_formats_it_needs_before_and_after_a_move() {
    for shape in [Shape::Opencode2, Shape::ClaudeCode] {
        let (mut world, mut rig) = usual(shape).await;
        let owner = owner_of(&rig);
        let describe = dispatch(&rig.runner, &owner, "role.describe", json!({}));
        let described = describe.await.unwrap()["sealed_history"].take();
        let reads: SealedHistory = serde_json::from_value(described).unwrap();

        let before = head(&rig).await;
        let needed: Formats = serde_json::from_value(before["sealed_formats"].clone()).unwrap();
        check_formats(&needed).unwrap();
        assert_eq!(
            missing_format(Some(&needed), reads.formats.as_ref()),
            Ok(())
        );
        let (to, there) = match shape {
            Shape::Opencode2 => (CLAUDE_CODE, Shape::ClaudeCode),
            _ => (OPENCODE2, Shape::Opencode2),
        };
        let moved = move_chat(&mut world, &mut rig, "one", to).await;
        let sealed = &moved.frozen["sealed"];
        assert_eq!(sealed["formats"], before["sealed_formats"], "{shape:?}");
        for part in sealed["parts"].as_array().unwrap() {
            assert!(needed.contains_key(part["store"].as_str().unwrap()));
        }
        let there = chat_at(&mut world, &rig, there, &moved.intent, &moved.view);
        assert_eq!(head(&there).await["sealed_formats"], sealed["formats"]);
    }
}
