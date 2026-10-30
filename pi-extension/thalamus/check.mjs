import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";

const files = [
  "index.mjs", "bridge.mjs", "launch.mjs", "lifecycle.mjs", "transport.mjs", "check.mjs",
  "head/bootstrap.mjs", "head/connect.mjs", "test/head-bootstrap.test.mjs", "test/head-connect.test.mjs",
  "head/events.mjs", "test/head-events.test.mjs",
  "head/deliver.mjs", "test/head-deliver.test.mjs", "test/fake-pi.mjs",
  "test/lifecycle.test.mjs",
  "test/helpers.mjs", "test/unit.test.mjs", "test/token-child.mjs", "test/fixtures/sabotage.mjs",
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
