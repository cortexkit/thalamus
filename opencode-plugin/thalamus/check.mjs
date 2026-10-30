import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";

const files = [
  "index.mjs", "bridge.mjs", "transport.mjs", "routing.mjs", "native-tools.mjs", "opencode-title.mjs", "check.mjs",
  "server.mjs", "bridge-v2.mjs", "native-tools-v2.mjs",
  "test/helpers.mjs", "test/unit.test.mjs", "test/native-tools.test.mjs", "test/transport.test.mjs",
  "test/helpers-v2.mjs", "test/bridge-v2.test.mjs", "test/native-tools-v2.test.mjs",
  "mc-ui/controller.mjs", "mc-ui/transport.mjs", "mc-ui/ipc.mjs", "mc-ui/server.mjs", "mc-ui/tui.mjs",
  "mc-ui/grammar.mjs", "mc-ui/grammar.test.mjs", "test/mc-ui.test.mjs",
  "shim/index.mjs", "shim/cost.mjs", "shim/digest.mjs", "shim/view.mjs", "shim/transport.mjs", "shim/window.mjs", "shim/persist.mjs", "test/shim.test.mjs", "test/cost.test.mjs",
  "shim/tags.mjs", "test/tags.test.mjs", "shim/host-config.mjs", "shim/queue.mjs", "test/queue.test.mjs",
  "shim/rides.mjs", "test/rides.test.mjs",
  "shim/events.mjs", "test/events.test.mjs",
  "shim/tool-gate.mjs", "test/tool-gate.test.mjs",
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
