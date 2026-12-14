import { existsSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { createClient, linkFromEnv, outboxDirOf, setupWith } from "__THALAMUS_PLUGIN__";

const directory = "__OBSERVATION_DIR__";

async function observe(url, options) {
  const ack = url.endsWith("/oc2/step/rendered") && JSON.parse(options.body).ack_view === true;
  const ackStarted = ack ? performance.now() : 0;
  if (url.endsWith("/oc2/tools/execute") && JSON.parse(options.body).call_id === "call_mid_run_after") {
    writeFileSync(join(directory, "removed-call-reached-bridge"), "");
  }
  const reply = await fetch(url, options);
  if (!reply.ok) return reply;
  if (ack && (await reply.clone().json()).view_recorded === true) {
    writeFileSync(join(directory, "rendered-view-ack-us"), String(Math.round((performance.now() - ackStarted) * 1000)));
  }
  if (url.endsWith("/oc2/surface") && existsSync(join(directory, "cut-armed"))) {
    const answer = await reply.clone().json();
    if (answer.accepted === false && answer.reason === "shim_unavailable") {
      // The write seam returns without rendering. Lose that reply like a stopped
      // process would, and let the shipping client retry after the module reopens.
      await reply.body?.cancel();
      writeFileSync(join(directory, "cut-reached"), "");
      while (!options.signal?.aborted && !existsSync(join(directory, "cut-release"))) {
        await new Promise(resolve => setTimeout(resolve, 25));
      }
      return new Response('{"error":"recovering"}', { status: 503 });
    }
  }
  return reply;
}

export default {
  id: "thalamus",
  async setup(context) {
    await Promise.all(setupWith(context, () => createClient(linkFromEnv(process.env), observe, {
      outboxDir: outboxDirOf(process.env),
    })));
  },
};
