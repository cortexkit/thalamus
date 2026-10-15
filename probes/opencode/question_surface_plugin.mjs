// Measures plugin permissions, denial reasons, drafts and history-free toasts.
// The launcher connects this observer only to a fake local provider with a dummy key.
// It intentionally has no post-answer abort guard so late resumption is observable;
// a production authorization tool must not copy that cancellation behavior.
import { appendFileSync } from "node:fs";

const record = (kind, value) => appendFileSync(process.env.PROBE_PLUGIN_LOG,
  JSON.stringify({ time: Date.now(), kind, value }) + "\n");

export default async function surface(input) {
  const inputClient = input.client;
  const { tool } = await import(process.env.PROBE_PLUGIN_MODULE);
  record("loaded", { keys: Object.keys(input), client: Object.keys(input.client),
    question: typeof input.client.question, ask: typeof input.ask });
  return {
    config: async config => {
      config.permission.bash["printf PROBE_CONFIG_FORCE"] = "ask";
      record("config.rule", "printf PROBE_CONFIG_FORCE=ask");
    },
    tool: {
      surface: tool({
        description: "Offline question-surface observer; no real operations.",
        args: { mode: tool.schema.string() },
        async execute({ mode }, context) {
          record("start", { mode, keys: Object.keys(context), sessionID: context.sessionID });
          context.abort.addEventListener("abort", () => record("abort", { mode }), { once: true });
          try {
            if (mode === "permission" || mode === "generic" || mode === "allow") {
              const value = await context.ask({
                permission: mode === "generic" ? "probe_question" : "edit",
                patterns: ["fixture.txt"], always: ["fixture.txt"],
                metadata: { filepath: context.directory + "/fixture.txt",
                  diff: "--- fixture.txt\n+++ fixture.txt\n@@ -1 +1 @@\n-old\n+PROBE_PERMISSION_DIFF\n" },
              });
              record("answer", { mode, type: typeof value, value: value ?? null });
            }
            if (mode === "toast") {
              record("toast", await input.client.tui.showToast({ body: {
                title: "Offline fixture", message: "PROBE_EPHEMERAL_TOAST",
                variant: "info", duration: 6000,
              } }));
            }
            if (mode === "draft") {
              record("draft", await input.client.tui.appendPrompt({ body: { text: "PROBE_DRAFT_TEXT" } }));
            }
            if (mode.startsWith("dialog-")) {
              record("dialog", await input.client.tui.showToast({ body: {
                message: "PROBE_DIALOG:" + mode.slice(7), variant: "info", duration: 100,
              } }));
            }
            record("executed", { mode });
            return "PROBE_HISTORY_CONTROL:" + mode;
          } catch (error) {
            record("rejected", { mode, name: error.name, message: error.message });
            throw error;
          }
        },
      }),
    },
    "tool.execute.before": async (input, output) => {
      record("before", { input, args: output.args });
      if (input.tool === "bash" && output.args.command.includes("PROBE_BLOCK")) {
        throw new Error("PROBE_PLUGIN_DENY_REASON: this fixture call is blocked");
      }
      if (input.tool === "surface" && output.args.mode === "block-surface") {
        throw new Error("PROBE_PLUGIN_DENY_REASON: this fixture call is blocked");
      }
      if (input.tool === "surface" && output.args.mode === "block-notice") {
        await inputClient.tui.showToast({ body: { message: "PROBE_PLUGIN_DENY_REASON: this fixture call is blocked", variant: "error" } });
        throw new Error("PROBE_PLUGIN_DENY_REASON: this fixture call is blocked");
      }
    },
    "permission.ask": async (input, output) => {
      record("permission.hook", { input, output });
      output.status = "ask";
    },
    event: async ({ event }) => {
      if (/permission|question|session.deleted|session.idle|session.error/.test(event.type)) record("event", event);
    },
  };
}
