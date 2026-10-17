import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";

const files = [
  "index.mjs", "bridge.mjs", "launch.mjs", "transport.mjs", "check.mjs",
  "magic-context.mjs", "mc-relay.mjs", "journal.mjs", "mc-material.mjs", "mc-host-facts.mjs", "mc-marker.mjs",
  "test/helpers.mjs", "test/unit.test.mjs", "test/token-child.mjs", "test/fixtures/sabotage.mjs",
  "test/magic-context.test.mjs",
];
console.log(`Node ${process.version}`);
for (const file of files) {
  const result = spawnSync(process.execPath, ["--check", fileURLToPath(new URL(file, import.meta.url))], { stdio: "inherit" });
  if (result.error || result.status !== 0) {
    console.error(`Syntax check failed: ${file}`, result.error?.message ?? "");
    process.exit(1);
  }
}
console.log(`${files.length} JavaScript syntax checks passed`);
