import { readFileSync } from "node:fs";

const turns = JSON.parse(readFileSync(new URL("./replay.json", import.meta.url), "utf8"));

export default {
  id: "payer-refusal-reporter",
  async setup(ctx) {
    let turn = 0;
    await ctx.session.hook("http.response", async (event) => {
      if (event.kind !== "primary" || event.response.status !== 200) return;
      const handle = globalThis[Symbol.for("cortexkit.routing")]?.(event.sessionID);
      if (!handle) return;
      for (const report of turns[turn++].reports) handle.report(report);
    }, { providerID: "claude" });
  },
};
