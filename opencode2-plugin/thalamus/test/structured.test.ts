import assert from "node:assert/strict";
import { test } from "node:test";
import type { HostContext, SessionContext, SessionPrompt } from "../host.ts";
import { createThalamus, DELIVERY_KEY, registryKey } from "../index.ts";
import type { ModuleCall } from "../wire.ts";
import { fake, offeredEvent } from "./fakes.ts";

type Executable = { execute(input: unknown, context: unknown): Promise<unknown> };

// A folder's plugin context that keeps every tool the plugin registers.
function hostContext(registered: Map<string, Executable>) {
  return fake<HostContext>({
    session: { async context() { return []; } },
    tool: {
      async transform(callback: (editor: unknown) => void) {
        callback({ get: () => undefined, remove: () => {}, add: (tool: Executable & { name: string }) => registered.set(tool.name, tool) });
        return { dispose: async () => {} };
      },
      async reload() {},
    },
  });
}

const plan = {
  managed: true, generation: 1, system_text: "The plan's agent.",
  tools: [
    { name: "submit_result", description: "Submit.", input_schema: { type: "object" } },
    { name: "board", description: "The board.", input_schema: { type: "object" } },
  ],
};

// A call the model emitted after `submit_result` reaches the module only once that
// answer is back, so the module can answer it skipped; the session's next model request
// is then refused with no provider call and no refusal report, since the module ended
// the run itself. A new prompt starts a run that asks again.
test("a structured run's later calls wait for submit_result, and the next request is refused", async () => {
  const seen: string[] = [];
  let answerSubmit!: () => void;
  const submitHeld = new Promise<void>((resolve) => { answerSubmit = resolve; });
  const call = fake<ModuleCall>(async (path: string, body: { tool?: string }) => {
    seen.push(body?.tool ? `${path} ${body.tool}` : path);
    if (path === "/oc2/surface") return plan;
    if (path === "/oc2/tools/execute" && body.tool === "submit_result") {
      await submitHeld;
      return { result: { outcome: "completed", result: { verdict: "pass" } }, run_over: true };
    }
    if (path === "/oc2/tools/execute") return { accepted: false, reason: "skipped_after_submit", run_over: true };
    return { accepted: true };
  });
  const registered = new Map<string, Executable>();
  const ctx = hostContext(registered);
  const thalamus = createThalamus({ call, onError: () => {} });
  const prompt = () => fake<SessionPrompt>({ sessionID: "ses_1", prompt: { text: "x" }, metadata: { [DELIVERY_KEY]: { mode: "idle_start" } } });
  await thalamus.prompt(ctx, prompt());
  const submit = registered.get(registryKey("submit_result"))!.execute({ verdict: "pass" }, { sessionID: "ses_1", id: "c1", messageID: "m1" });
  const later = registered.get(registryKey("board"))!.execute({}, { sessionID: "ses_1", id: "c2", messageID: "m1" });
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.ok(!seen.includes("/oc2/tools/execute board"), "the later call went to the module before submit_result's answer");
  answerSubmit();
  assert.deepEqual(await submit, { content: JSON.stringify({ verdict: "pass" }) });
  await assert.rejects(later, { code: "skipped_after_submit" });
  const executes = seen.filter((entry) => entry.startsWith("/oc2/tools/execute"));
  assert.deepEqual(executes, ["/oc2/tools/execute submit_result", "/oc2/tools/execute board"]);

  const request = () => fake<SessionContext>(offeredEvent({ sessionID: "ses_1", tools: { submit_result: {}, board: {} }, messages: [] }));
  const before = seen.length;
  await assert.rejects(thalamus.context(ctx, request()), { code: "thalamus_submit_done" });
  assert.deepEqual(seen.slice(before), [], "the refused request asked the module nothing and reported nothing");

  await thalamus.prompt(ctx, prompt());
  await thalamus.context(ctx, request());
  assert.ok(seen.slice(before).includes("/oc2/surface"), "the next run's request was rendered");
});
