// This peer is test control-plane only. The production plugin constructs no second
// client: its provider traffic uses the public adapter's injected module relay.
import { pathToFileURL } from "node:url";
import { dirname, join } from "node:path";
import { readFileSync } from "node:fs";

const [hostRunner, connectionFile, action, projectRoot, content] = process.argv.slice(2);
if (!hostRunner || !connectionFile) throw Error("MC export and scratch connection file are required");
if (action === "seed") {
  const fixtures = join(dirname(hostRunner), "fixture-helpers");
  const { resolveProjectIdentity } = await import(pathToFileURL(join(fixtures, "project-identity.js")).href);
  const { computeNormalizedHash } = await import(pathToFileURL(join(fixtures, "normalize-hash.js")).href);
  console.log(JSON.stringify({ projectIdentity: resolveProjectIdentity(projectRoot), normalizedHash: computeNormalizedHash(content) }));
  process.exit(0);
}
const { SubcClient } = await import(import.meta.resolve("@cortexkit/subc-client", pathToFileURL(hostRunner).href));
const client = await SubcClient.connect({ connectionFile, handshakeTimeoutMs: 1_000 });
try {
  if (action === "catalog") {
    const entries = await client.catalogList();
    console.log(JSON.stringify({ registered: entries.filter((entry) => entry.module_id === "magic-context").length }));
  } else if (action === "management") {
    const input = JSON.parse(readFileSync(0, "utf8"));
    const owner = JSON.parse(readFileSync(input.scopeFile, "utf8"));
    let route;
    try {
      route = await client.routeOpen({ kind: "management_surface", module_id: "thalamus-harness" },
        { project_root: projectRoot, harness: "harness-e2e", session: "mc-relay-e2e" },
        { consumerIdentity: owner.consumer_identity });
    } catch (error) {
      // Only route-open failures may be retried; the management operation must run once.
      console.log(JSON.stringify({ route_open_error: { code: error.code, message: error.message } }));
      process.exitCode = 1;
    }
    if (route) console.log(JSON.stringify(await client.request(route, input.request, { timeoutMs: 60_000 })));
  } else throw Error("Unknown test control action");
} finally {
  client.close();
}
