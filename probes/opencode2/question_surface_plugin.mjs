// Offline observer fixture for OpenCode 2.0.26. Markers select one UI experiment
// at a time; no tool touches a real account or the CortexKit daemon.
import { appendFileSync } from "node:fs";
import { OpenCode } from "@opencode/client";
import { Service } from "@opencode/client/service";

const record = (kind, value) => appendFileSync(process.env.PROBE_PLUGIN_LOG,
  JSON.stringify({ time: Date.now(), kind, value }) + "\n");

export default {
  id: "question-surface",
  async setup(ctx) {
    record("loaded", { keys: Object.keys(ctx), session: Object.keys(ctx.session), permission: Object.keys(ctx.permission) });
    await ctx.session.hook("context", (event) => {
      record("context", { sessionID: event.sessionID, messages: event.messages });
      if (JSON.stringify(event.messages).includes("CONTEXT_REFUSE")) throw new Error("PROBE_CONTEXT_REFUSAL_REASON");
    });
    await ctx.tool.hook("execute.before", (event) => {
      record("before", event);
      if (JSON.stringify(event.input).includes("TOOL_REFUSE")) throw new Error("PROBE_TOOL_REFUSAL_REASON");
    });
    await ctx.tool.transform((tools) => {
      record("tools", tools.list().map(t => ({ name: t.name, id: t.id, options: t.options })));
      tools.add({ name: "probe_echo", description: "Record a fixture marker", options: { codemode: false },
        input: { type: "object", properties: { text: { type: "string" } }, required: ["text"] },
        async execute(input, context) {
          record("executed", { input, sessionID: context.sessionID, id: context.id });
          if (input.text.startsWith("PLUGIN_PERMISSION")) {
            const endpoint = await Service.discover({ version: "2.0.26" });
            if (!endpoint || !/^http:\/\/127\.0\.0\.1:\d+$/.test(endpoint.url) || new URL(endpoint.url).port === "9999")
              throw new Error("Refusing a non-private discovery endpoint");
            record("discovered", { url: endpoint.url });
            const client = OpenCode.make({ baseUrl: endpoint.url, headers: Service.headers(endpoint) });
            record("permission.start", { sessionID: context.sessionID });
            try {
              const id = "per_fixture_" + Date.now();
              const controller = new AbortController();
              let connected;
              const ready = new Promise(resolve => { connected = resolve; });
              // Subscribe before creating the request: a quick human reply must
              // not be lost between permission.create and starting the listener.
              const reply = (async () => {
                for await (const event of client.event.subscribe({ signal: controller.signal })) {
                  if (event.type === "server.connected") connected();
                  if (event.type === "permission.replied" && event.data.requestID === id) {
                    record("permission.reply", event.data);
                    return event.data;
                  }
                }
                throw new Error("Permission event stream ended without an answer");
              })();
              reply.catch(error => record("permission.stream.error", String(error)));
              await ready;
              const answer = await client.permission.create({ sessionID: context.sessionID,
                id,
                action: "fixture_permission", resources: ["PROBE_PERMISSION_RESOURCE"],
                metadata: { description: "May the fixture proceed? PROBE_PERMISSION_REASON" } });
              record("permission.answer", answer);
              if (input.text === "PLUGIN_PERMISSION_WAIT" && answer.effect === "ask") {
                // The fixture holds tool execution until a reply or turn abort.
                // Do not cancel the native request on abort: leaving it alone
                // reveals whether the server removes it automatically.
                const aborted = new Promise((_, reject) => {
                  const fail = () => {
                    record("permission.abort", { id });
                    reject(new Error("PROBE_PERMISSION_WAITER_ABORTED"));
                  };
                  if (context.signal.aborted) fail();
                  else context.signal.addEventListener("abort", fail, { once: true });
                });
                const decision = await Promise.race([reply, aborted]);
                controller.abort();
                return { content: "PROBE_PERMISSION_REPLY:" + JSON.stringify(decision) };
              }
              return { content: "PROBE_PERMISSION_ANSWER:" + JSON.stringify(answer) };
            } catch (error) {
              record("permission.error", String(error));
              throw error;
            }
          }
          if (input.text === "PLUGIN_FORM") {
            const endpoint = await Service.discover({ version: "2.0.26" });
            if (!endpoint || !/^http:\/\/127\.0\.0\.1:\d+$/.test(endpoint.url) || new URL(endpoint.url).port === "9999")
              throw new Error("Refusing a non-private discovery endpoint");
            const client = OpenCode.make({ baseUrl: endpoint.url, headers: Service.headers(endpoint) });
            const controller = new AbortController();
            let connected, identify;
            const ready = new Promise(resolve => { connected = resolve; });
            const idReady = new Promise(resolve => { identify = resolve; });
            // Listen before creation so even an immediate human answer is kept.
            const reply = (async () => {
              for await (const event of client.event.subscribe({ signal: controller.signal })) {
                if (event.type === "server.connected") connected();
                if ((event.type === "form.replied" || event.type === "form.cancelled") &&
                    event.data.sessionID === context.sessionID && event.data.id === await idReady) {
                  record("form.reply", { type: event.type, ...event.data });
                  return event.data;
                }
              }
              throw new Error("Form stream ended without an answer");
            })();
            reply.catch(error => record("form.stream.error", String(error)));
            try {
              await ready;
              const form = await client.session.form.create({ sessionID: context.sessionID,
                title: "Module form fixture", fields: [{ key: "answer", type: "string",
                  title: "What should the module record?", custom: true,
                  options: [{ value: "A", label: "Alpha" }, { value: "B", label: "Beta" }] }] });
              identify(form.id);
              record("form.created", form);
              // As with the permission probe, abort only the fixture's wait.
              // The API-created form is left untouched to test server cleanup.
              const aborted = new Promise((_, reject) => {
                const fail = () => reject(new Error("PROBE_FORM_WAITER_ABORTED"));
                if (context.signal.aborted) fail();
                else context.signal.addEventListener("abort", fail, { once: true });
              });
              const answer = await Promise.race([reply, aborted]);
              record("form.answer", answer);
              return { content: "PROBE_FORM_ANSWER:" + JSON.stringify(answer) };
            } catch (error) {
              record("form.error", String(error));
              throw error;
            } finally {
              controller.abort();
            }
          }
          if (input.text === "PLUGIN_QUESTION") {
            const question = (await ctx.tool.list()).find(t => t.name === "question");
            record("question.start", { available: !!question, sessionID: context.sessionID });
            try {
              const answer = await question.execute({ questions: [{ header: "Module fixture",
                question: "What should the module record?", options: [
                  { label: "Alpha", description: "First fixture choice" },
                  { label: "Beta", description: "Second fixture choice" }] }] }, context);
              record("question.answer", answer);
              return answer;
            } catch (error) {
              record("question.error", String(error));
              throw error;
            }
          }
          return { content: "PROBE_HISTORY_CONTROL:" + input.text };
        } });
    });
  },
};
