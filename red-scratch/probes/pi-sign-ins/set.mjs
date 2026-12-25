// One set of Pi's sign-in plugins as the signed version list names it, from npm:
//
//   node probes/pi-sign-ins/set.mjs <revision> <folder> <plugin>@<version>...
//
// with the plugins anthropic-auth, openai-auth, claustrum-auth and antigravity-auth. Writes
// `<folder>/set.json`, an element of `harnesses.pi.sign_ins`, and every package's tarball
// beside it, by its name in the package's address. Pi's own packages, which the plugins name
// as peers, are left out: the Pi that loads a plugin brings them.
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";

// The list level from which on a build reads this member.
const MIN_LEVEL = 3;
const [revision, folder, ...wanted] = process.argv.slice(2);
if (!revision || !folder || wanted.length === 0) {
  console.error("usage: set.mjs <revision> <folder> <plugin>@<version>...");
  process.exit(2);
}
mkdirSync(folder, { recursive: true });
const fetched = new Map();

async function packageAt(path, { resolved, integrity }) {
  let known = fetched.get(resolved);
  if (!known) {
    const reply = await fetch(resolved);
    if (!reply.ok) throw new Error(`${resolved}: ${reply.status}`);
    const bytes = Buffer.from(await reply.arrayBuffer());
    const [algorithm, expected] = integrity.split("-", 2);
    if (createHash(algorithm).update(bytes).digest("base64") !== expected) throw new Error(`${resolved}: not what npm signed`);
    writeFileSync(join(folder, basename(new URL(resolved).pathname)), bytes);
    known = { url: resolved, sha256: createHash("sha256").update(bytes).digest("hex"), bytes: bytes.length };
    fetched.set(resolved, known);
  }
  return { path, ...known };
}

const plugins = [];
for (const spec of wanted) {
  const [plugin, version] = spec.split("@");
  const name = `@cortexkit/pi-${plugin}`;
  const work = mkdtempSync(join(tmpdir(), "pi-sign-in-"));
  try {
    writeFileSync(join(work, "package.json"), JSON.stringify({ private: true, dependencies: { [name]: version } }));
    execFileSync("npm", ["install", "--package-lock-only", "--ignore-scripts", "--omit=peer", "--legacy-peer-deps", "--no-audit", "--no-fund",
      "--cache", "cache"], { cwd: work, stdio: ["ignore", "ignore", "inherit"],
      // On Windows npm is a script for the command prompt.
      shell: process.platform === "win32" });
    const { packages } = JSON.parse(readFileSync(join(work, "package-lock.json"), "utf8"));
    const listed = [];
    for (const [path, entry] of Object.entries(packages)) {
      if (path !== "" && !entry.peer && !entry.dev) listed.push(await packageAt(path, entry));
    }
    plugins.push({ plugin, folder: `node_modules/${name}`, packages: listed });
  } finally {
    rmSync(work, { recursive: true, force: true });
  }
}
const set = { min_level: MIN_LEVEL, revision, plugins };
writeFileSync(join(folder, "set.json"), `${JSON.stringify(set, null, 2)}\n`);
console.log(`${plugins.length} plugins, ${fetched.size} packages, ${[...fetched.values()].reduce((sum, one) => sum + one.bytes, 0)} bytes`);
