// Child process for the holder-token test: it takes the holder link as the extension does at
// load, then starts a shell the way Pi's tools do (inheriting this process's environment) and
// reports what that shell could see. Run by head-connect.test.ts with the token on descriptor 5.
import { spawnSync } from "node:child_process";
import { takeHolderLink } from "../head/connect.ts";

const taken = takeHolderLink(process.env, { shared: {} });
const shell = spawnSync("/bin/sh", ["-c", "echo SHELL_RAN; env; (cat <&5) 2>/dev/null || echo NO_TOKEN_FD"], {
  encoding: "utf8",
  stdio: ["ignore", "pipe", "pipe"],
});
process.stdout.write(JSON.stringify({ link: taken?.link ?? null, failure: taken?.failure ?? null, shell: shell.stdout + shell.stderr }));
