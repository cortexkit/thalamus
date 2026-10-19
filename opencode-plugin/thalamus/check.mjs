import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";

const files = [
  "index.mjs", "bridge.mjs", "transport.mjs", "magic-context.mjs", "mc-marker.mjs", "mc-material.mjs", "mc-title.mjs", "mc-host-facts.mjs", "mc-relay.mjs", "native-tools.mjs", "check.mjs",
  "historian.mjs", "test/historian.test.mjs", "dreamer.mjs", "test/dreamer.test.mjs",
  "server.mjs", "bridge-v2.mjs", "native-tools-v2.mjs", "user.mjs", "user-bridge.mjs", "test/user-bridge.test.mjs",
  "test/helpers.mjs", "test/unit.test.mjs", "test/magic-context.test.mjs", "test/native-tools.test.mjs", "test/mc-peer.mjs",
  "test/helpers-v2.mjs", "test/bridge-v2.test.mjs", "test/native-tools-v2.test.mjs",
  "mc-ui/controller.mjs", "mc-ui/transport.mjs", "mc-ui/ipc.mjs", "mc-ui/server.mjs", "mc-ui/tui.mjs",
  "mc-ui/grammar.mjs", "mc-ui/grammar.test.mjs", "test/mc-ui.test.mjs",
  "shim/index.mjs", "shim/digest.mjs", "shim/view.mjs", "shim/transport.mjs", "test/shim.test.mjs",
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
