import { readFileSync } from "node:fs";
import { pathToFileURL } from "node:url";
import { zstdDecompressSync } from "node:zlib";

const config = JSON.parse(readFileSync(new URL("./speed.json", import.meta.url), "utf8"));
const { createAssistantMessageEventStream } = await import(pathToFileURL(`${config.ai}/dist/index.js`).href);
const { streamSimpleOpenAICodexResponses } = await import(pathToFileURL(`${config.ai}/dist/api/openai-codex-responses.js`).href);
const routing = Symbol.for("cortexkit.routing");
const claim = Buffer.from(JSON.stringify({"https://api.openai.com/auth":{"chatgpt_account_id":"kit-account"}})).toString("base64url");

// Sign-in asks for an account before Pi's provider payload hook. The test stream
// delegates to the pinned Codex SDK, leaving the hook and request serialization intact.
export default function speedAuthStandIn(pi) {
  pi.registerProvider("kit-codex", {
    baseUrl: config.baseUrl, api: "openai-codex-responses", apiKey: "fixture-only",
    models: config.models.map(id => ({ id, name: id, reasoning: false, input: ["text"],
      cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 }, contextWindow: 1048576, maxTokens: 32768 })),
    streamSimple(model, context, options) {
      const out = createAssistantMessageEventStream();
      void (async () => {
        const handle = globalThis[routing]?.(options.sessionId);
        const choice = await handle?.accountFor({ provider: "openai", modelId: model.id, refusals: true });
        if (choice?.credential_id !== "kit-credential") throw new Error("routing did not admit the loopback account");
        const stream = streamSimpleOpenAICodexResponses(model, context, {
          ...options, apiKey: `e30.${claim}.Zml4dHVyZQ`, transport: "sse",
          // The kit's Rust loopback server reads JSON. Decode Pi's zstd transport
          // envelope here without changing any of the uncompressed request bytes.
          fetch(input, init) {
            const headers = new Headers(init.headers);
            if (headers.get("content-encoding") !== "zstd") return fetch(input, init);
            headers.delete("content-encoding");
            return fetch(input, { ...init, headers, body: zstdDecompressSync(init.body) });
          },
        });
        for await (const event of stream) out.push(event);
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
