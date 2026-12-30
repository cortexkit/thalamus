import { readFileSync } from "node:fs";
import { pathToFileURL } from "node:url";

const config = JSON.parse(readFileSync(new URL("./withdrawal.json", import.meta.url), "utf8"));
const { createAssistantMessageEventStream } = await import(pathToFileURL(`${config.ai}/dist/index.js`).href);
const { streamSimple: streamOpenAi } = await import(pathToFileURL(`${config.ai}/dist/api/openai-completions.js`).href);
const routing = Symbol.for("cortexkit.routing");

export default function withdrawalAuthStandIn(pi) {
  pi.registerProvider("conformance", {
    baseUrl: config.baseUrl, api: "openai-completions", apiKey: "fixture-only", models: config.models,
    streamSimple(model, context, options) {
      const out = createAssistantMessageEventStream();
      void (async () => {
        // A provider can refuse before it opens a stream. Pi treats exceptions
        // from before_provider_request as hook errors, not a veto on the request.
        const handle = globalThis[routing]?.(options.sessionId);
        const choice = await handle?.accountFor({
          provider: model.provider, modelId: model.id, refusals: true, step: "main",
        }, { signal: options.signal });
        if (choice?.credential_id !== "kit-credential") {
          throw new Error("routing did not admit the scripted model request");
        }
        for await (const event of streamOpenAi(model, context, { ...options, apiKey: "fixture-only" })) out.push(event);
        out.end();
      })().catch(error => {
        const message = { role: "assistant", content: [], api: model.api, provider: model.provider, model: model.id,
          usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0,
            cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } },
          stopReason: "error", errorMessage: String(error), timestamp: Date.now() };
        out.push({ type: "error", reason: "error", error: message });
        out.end();
      });
      return out;
    },
  });
}
