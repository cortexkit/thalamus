import { appendFileSync } from "node:fs";

export class ReverseRequestRegistry {
  onRequest() {}
}

export class SubcClient {
  static async connect() {
    return {
      routeOpen: async () => ({}),
      close() {},
      async request(_route, { method, params }) {
        appendFileSync(process.env.OWN_WINDOW_LOG, JSON.stringify({ method, params }) + "\n");
        if (method === "personal.attach") return { result: { profile_id: "probe", guidance: false } };
        if (method === "personal.open") return { result: {} };
        if (method === "personal.status") return { result: {
          status: {
            as_of_ms: Date.now(), manages: "context",
            usage: { tokens: 118400, window: 200000, threshold: 130000 },
            summaries: { count: 84, running: false, waiting: null, wrap_up: null },
            memories: { in_prompt: 71, stored: 312 }, notes: { open: 4 }, queue: { parts: 6, tokens: 8200 },
            parts: [{ item: "system_prompt", tokens: 9200 }, { item: "tool_definitions", tokens: 14100 },
              { item: "project_docs", tokens: 6100 }, { item: "user_profile", tokens: 900 }, { item: "memories", tokens: 3900 },
              { item: "summaries", tokens: 11800 }, { item: "conversation", tokens: 31400 }, { item: "tool_calls", tokens: 41000 }],
            nightly: { on: true, last_run_ms: Date.now() - 3_600_000, next_run_ms: Date.now() + 3_600_000, running: null },
          }, notices: [],
        } };
        if (method === "personal.command_preview") return { result: {
          available: true, version: "fixture-version", effect: "Lands queued drops in one rebuild",
          facts: [{ label: "Queued drops", unit: "count", value: 6, noun: "parts" }],
        } };
        if (method === "personal.command_run") return { result: { outcome: "scheduled" } };
        if (params.path === "/own/tools") return { result: { tools: [] } };
        throw Object.assign(new Error("No stored view in this probe"), { code: "probe_unavailable" });
      },
    };
  }
}
