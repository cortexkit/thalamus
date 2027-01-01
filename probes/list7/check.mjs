// Lays out each sign-in plugin of the version list as an installation does, from nothing but the
// list's own packages, and loads its entry. Run natively on each system.
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, dirname } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
const here = dirname(fileURLToPath(import.meta.url));
const root = mkdtempSync(join(tmpdir(), "l6-"));
process.env.HOME = process.env.USERPROFILE = join(root, "home"); mkdirSync(process.env.HOME);
let bad = 0, n = 0;
for (const plugin of JSON.parse(readFileSync(join(here, "plan.json"), "utf8"))) {
  const dir = join(root, String(n++));
  for (const { path, url, sha256, bytes } of plugin.packages) {
    const file = url.split("/").slice(3).join("_");
    const body = Buffer.from(await (await fetch(url)).arrayBuffer());
    if (body.length !== bytes || createHash("sha256").update(body).digest("hex") !== sha256) throw new Error(`other bytes: ${url}`);
    mkdirSync(join(here, "tgz"), { recursive: true }); writeFileSync(join(here, "tgz", file), body);
    const to = join(dir, ...path.split("/")); mkdirSync(to, { recursive: true });
    execFileSync("tar", ["-xzf", join("tgz", file), "-C", to.replaceAll("\\", "/"), "--strip-components=1", ...(process.platform === "win32" ? ["--force-local"] : [])], { cwd: here });
  }
  const pkg = join(dir, ...plugin.folder.split("/")), manifest = JSON.parse(readFileSync(join(pkg, "package.json"), "utf8"));
  const server = manifest.exports?.["./server"];
  const entry = plugin.app === "pi" ? manifest.pi.extensions[0] : typeof server === "string" ? server : server.import ?? server.default;
  let said;
  try {
    const { default: loaded } = await import(pathToFileURL(join(pkg, entry)).href);
    const good = plugin.app === "pi" ? typeof loaded === "function" : typeof loaded?.setup === "function" || typeof loaded === "function" || typeof loaded?.server === "function";
    said = good ? "loads" : `UNEXPECTED ${typeof loaded} ${Object.keys(loaded ?? {})}`; if (!good) bad = 1;
  } catch (error) {
    // Pi hands these to its extensions itself.
    const own = /Cannot find (?:package|module) '(@earendil-works\/[^']+|typebox[^']*)'/.exec(error.message);
    said = plugin.app === "pi" && own ? `loads up to Pi's own ${own[1]}` : `FAILED ${error.message.split("\n")[0]}`; if (said.startsWith("FAILED")) bad = 1;
  }
  console.log(process.platform, process.arch, plugin.app, plugin.plugin, manifest.version, said);
}
try { rmSync(root, { recursive: true, force: true }); } catch {}
process.exit(bad);
