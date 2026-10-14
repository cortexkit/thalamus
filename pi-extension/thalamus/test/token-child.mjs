// Child process for the token test: it loads the launch settings as the extension does at load,
// then starts a shell the way Pi's tools do (inheriting this process's environment) and reports
// what that shell could see. Run by unit.test.mjs with the token on descriptor 5.
import { spawnSync } from "node:child_process";
import { takeLaunchSettings } from "../launch.mjs";

const { settings } = takeLaunchSettings(process.env);
const shell = spawnSync("/bin/sh", ["-c", "echo SHELL_RAN; env; (cat <&5) 2>/dev/null || echo NO_TOKEN_FD"], {
  encoding: "utf8",
  stdio: ["ignore", "pipe", "pipe"],
});
process.stdout.write(JSON.stringify({ token: settings?.token ?? null, shell: shell.stdout + shell.stderr }));
