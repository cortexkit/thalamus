use super::*;

fn plant(dir: &Path, label: &str) {
    let skill = format!("seal-skill-{label}");
    let skill_dir = dir.join(".pi/skills").join(&skill);
    let prompts = dir.join(".pi/prompts");
    std::fs::create_dir_all(&skill_dir).unwrap();
    std::fs::create_dir_all(&prompts).unwrap();
    std::fs::write(dir.join("AGENTS.md"), format!("seal-context-{label}\n")).unwrap();
    std::fs::write(
        skill_dir.join("SKILL.md"),
        format!("---\nname: {skill}\ndescription: {skill}\n---\n{skill}\n"),
    )
    .unwrap();
    std::fs::write(
        prompts.join(format!("seal-template-{label}.md")),
        format!("seal-template-{label}\n"),
    )
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_seals_project_resources_and_uses_no_default_system_text() {
    let rig = rig_with_commit("012345678".into()).await;
    let header = thalamus_harness_pi::session_file::read_header(&rig.session_file).unwrap();
    let project = Path::new(header["cwd"].as_str().unwrap());
    plant(project, "project");
    plant(project.parent().unwrap(), "parent");
    let settings = agent_folder(&rig.data, "demo").join("settings.json");
    let mut config: Value = serde_json::from_slice(&std::fs::read(&settings).unwrap()).unwrap();
    config["defaultProjectTrust"] = json!("always");
    std::fs::write(settings, config.to_string()).unwrap();

    // Inspect discovery at startup too: an empty replacement system prompt could
    // hide loaded context files from the model without stopping Pi from loading them.
    let auth = rig
        .home
        .join("auth/node_modules/@cortexkit/pi-anthropic-auth/index.js");
    std::fs::write(
        auth,
        r#"
import { writeFileSync } from 'node:fs';
export default function probe(pi) {
  pi.on('session_start', (_event, ctx) => writeFileSync(process.env.HOSTED_TEST_PROBE,
    JSON.stringify({ system: ctx.getSystemPrompt(), commands: pi.getCommands() })));
}
"#,
    )
    .unwrap();

    let mut plan = open_tests::head_plan(false, false, false);
    plan["system_text_items"] = json!([]);
    open_tests::set_attach_plan(&rig.f, plan.clone());
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt_plan(&runner, plan).await;
    let prompt = "HOSTED_SEAL_PROBE";
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id":"seal", "prompt":prompt,
        "model":{"provider":"probe","model":"probe"}}),
    )
    .await;
    let status = open_tests::run_end(&runner, &core, &turn["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    let captures = open_tests::captures(rig.mock.1);
    let request = captures
        .iter()
        .find(|capture| capture["body"].to_string().contains(prompt))
        .expect("the stand-in model received the prompt");
    let discovery: Value = serde_json::from_slice(&std::fs::read(&rig.probe).unwrap()).unwrap();
    for label in ["project", "parent"] {
        for resource in ["context", "skill", "template"] {
            let canary = format!("seal-{resource}-{label}");
            assert!(!request.to_string().contains(&canary), "model saw {canary}");
            assert!(
                !discovery.to_string().contains(&canary),
                "Pi loaded {canary}"
            );
        }
    }
    let messages = request["body"]["messages"].as_array().unwrap();
    assert!(
        messages
            .iter()
            .filter(|message| message["role"] == "system")
            .all(|message| message["content"] == ""),
        "Pi sent its own system text: {messages:?}"
    );
    hosted.shutdown().await;
}
