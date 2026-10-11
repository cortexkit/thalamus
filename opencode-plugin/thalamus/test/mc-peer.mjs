// This peer is test control-plane only. The production plugin constructs no second
// client: its provider traffic stays inside Magic Context's public adapter.
import { pathToFileURL } from "node:url";
import { dirname, join } from "node:path";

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
  } else throw Error("Unknown test control action");
} finally {
  client.close();
}
