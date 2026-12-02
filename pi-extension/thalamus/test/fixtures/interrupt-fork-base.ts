import { join } from "node:path";
import { createKeptRequests, registerForks } from "../../head/forks.ts";
import type { HeadConnection } from "../../head/connect.ts";
import { FakeSessionManager, fakePi, message } from "../fake-pi.ts";
import { fake } from "../fakes.ts";

const pi = fakePi();
const runId = "fork_run_abcdabcdabcdabcdabcdabcdabcdabcd";
const model = { provider: "anthropic", id: "claude-x", api: "anthropic-messages", baseUrl: "https://example.test" };
const sessionManager = new FakeSessionManager([message("u1")], "ses");
sessionManager.getSessionFile = () => join(process.argv[2]!, "session.jsonl");
Object.assign(pi, { getThinkingLevel: () => "high", getSettings: () => ({}) });
const connection = fake<HeadConnection>({
  forkTake: async () => ({
    fork_id: "fork_1", attempt: 1, run_id: runId, session: "pi-fork-1", head: "ses", based_at_ms: 150, at: "u1",
    model: { provider: model.provider, id: model.id }, question: "what now?", branch: [],
  }),
  forkAnswer: async () => ({}),
});
const forks = registerForks(pi, {
  connection: () => connection,
  systemText: () => "unpublished system text",
  turnNotes: () => [],
  kept: createKeptRequests(),
  convertToLlm: async () => (messages) => messages,
  beforeBasePublish: async () => process.exit(71),
  now: () => 100,
});
const ctx = { sessionManager, model, modelRegistry: {
  find: () => model,
  streamSimple: () => { throw new Error("model send before publication"); },
} };
await pi.emit("context_with_system", { type: "context_with_system", messages: [] }, ctx);
await pi.commands.get("thalamus-fork")!.handler(`fork_1 1 ${runId}`, ctx);
await forks.settled();
