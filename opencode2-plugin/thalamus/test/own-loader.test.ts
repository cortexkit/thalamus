import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { copyFile, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { test } from "node:test";
import type { TestContext } from "node:test";

const harness = import.meta.url.includes("/opencode2-plugin/") ? "opencode2" : "pi";
const choose = new URL("../own-loader/choose.ts", import.meta.url);
const entry = new URL("../own-loader/entry.ts", import.meta.url);

async function fixture(t: TestContext) {
  const root = await mkdtemp(join(tmpdir(), "own-loader-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const app = join(root, harness);
  await mkdir(app);
  await writeFile(join(root, "package.json"), '{"type":"module"}');
  const main = join(app, "index.ts");
  const wrapper = (await readFile(entry, "utf8")).replace(/^import .*\n/, "");
  await writeFile(main, `${await readFile(choose, "utf8")}${wrapper}`);
  const pin = (key: string) => ({ format: 1, folder: `versions/${harness}-${key.repeat(64)}`, version: `0.1.${key}` });
  async function version(key: string, setup: string, imported = "") {
    const folder = join(root, pin(key).folder, "own");
    await mkdir(folder, { recursive: true });
    const plugin = harness === "pi" ? `async () => { ${setup} }` : `{ setup: async () => { ${setup} } }`;
    await writeFile(join(folder, "index.ts"), `${imported}\nexport default ${plugin};\n`);
  }
  const tell = (file: string, key: string) => writeFile(join(app, file), JSON.stringify(pin(key)));
  const written = async (file: string) => JSON.parse(await readFile(join(app, file), "utf8"));
  const start = (more = "") => {
    const code = `import plugin from ${JSON.stringify(pathToFileURL(main).href)};
      import { writeFile } from 'node:fs/promises';
      const start = () => ${harness === "pi" ? "plugin({})" : "plugin.setup({})"};
      await start(); ${more}`;
    const result = spawnSync(process.execPath, ["--input-type=module", "-e", code], { encoding: "utf8" });
    assert.equal(result.status, 0, result.stderr);
    return { log: result.stdout.trim(), warnings: result.stderr.trim().split("\n").filter(Boolean) };
  };
  const publish = (key: string) => `await writeFile(${JSON.stringify(join(app, "current.json"))}, ${JSON.stringify(JSON.stringify(pin(key)))});`;
  return { pin, version, tell, written, start, publish };
}

test("the personal loader remembers a first start even without the service and pins that process", async (t) => {
  const rig = await fixture(t);
  // The chosen plugin can keep working without the service. No daemon is started by this test.
  await rig.version("1", "try { await Promise.reject(new Error('service stopped')); } catch {} console.log('first');");
  await rig.version("2", "console.log('second');");
  await rig.tell("current.json", "1");
  assert.deepEqual(rig.start(`${rig.publish("2")} await start();`), { log: "first\nfirst", warnings: [] });
  assert.deepEqual(await rig.written("worked.json"), rig.pin("1"));
  assert.deepEqual(rig.start(), { log: "second", warnings: [] });
  assert.deepEqual(await rig.written("worked.json"), rig.pin("2"));
});

test("the personal loader falls back after import failure but never after setup fails in that process", async (t) => {
  const rig = await fixture(t);
  await rig.version("1", "console.log('worked');");
  await rig.version("2", "console.log('not used');", "throw new Error('import failed');");
  await rig.version("3", "console.log('partial setup'); throw new Error('setup failed');");
  await rig.version("4", "console.log('newest');");
  await rig.tell("worked.json", "1");
  await rig.tell("current.json", "2");
  assert.deepEqual(rig.start(), { log: "worked", warnings: [] });
  assert.deepEqual(await rig.written("failed.json"), { format: 1, folders: [rig.pin("2").folder] });
  await rig.tell("current.json", "3");
  const partial = rig.start("await start();");
  assert.equal(partial.log, "partial setup");
  assert.equal(partial.warnings.length, 1);
  assert.deepEqual(await rig.written("worked.json"), rig.pin("1"));
  assert.deepEqual(await rig.written("failed.json"), { format: 1, folders: [rig.pin("2").folder, rig.pin("3").folder] });
  assert.deepEqual(rig.start(), { log: "worked", warnings: [] });
  await rig.tell("current.json", "4");
  assert.deepEqual(rig.start(), { log: "newest", warnings: [] });
});

test("the personal loader leaves the app alone and emits one line when no version can load", async (t) => {
  const rig = await fixture(t);
  await rig.tell("current.json", "1");
  const result = rig.start("await start();");
  assert.equal(result.log, "");
  assert.equal(result.warnings.length, 1);
  assert.match(result.warnings[0], /continue without CortexKit/);
});

test("a candidate without a window entry falls back only in the window loader", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "own-window-loader-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const fixed = join(root, "fixed");
  await mkdir(fixed);
  await writeFile(join(root, "package.json"), '{"type":"module"}');
  for (const file of ["choose.ts", "entry.ts", "window.ts"]) {
    await copyFile(new URL(`../own-loader/${file}`, import.meta.url), join(fixed, file));
  }
  const old = { format: 1, version: "old", folder: `versions/opencode2-${"1".repeat(64)}` };
  const current = { format: 1, version: "new", folder: `versions/opencode2-${"2".repeat(64)}` };
  await mkdir(join(root, old.folder, "own/window"), { recursive: true });
  await mkdir(join(root, current.folder, "own"), { recursive: true });
  await writeFile(join(root, old.folder, "own/window/index.ts"), 'export default { setup: () => "old window" };');
  await writeFile(join(root, current.folder, "own/index.ts"), 'export default { setup: () => "new server" };');
  await writeFile(join(fixed, "current.json"), JSON.stringify(current));
  await writeFile(join(fixed, "worked-window.json"), JSON.stringify(old));

  const code = `import window from ${JSON.stringify(pathToFileURL(join(fixed, "window.ts")).href)};
    import server from ${JSON.stringify(pathToFileURL(join(fixed, "entry.ts")).href)};
    console.log(await window.setup({})); console.log(await server.setup({}));`;
  const result = spawnSync(process.execPath, ["--input-type=module", "-e", code], { encoding: "utf8" });
  assert.equal(result.status, 0, result.stderr);
  assert.equal(result.stdout.trim(), "old window\nnew server");
  assert.deepEqual(JSON.parse(await readFile(join(fixed, "failed-window.json"), "utf8")), { format: 1, folders: [current.folder] });
  assert.deepEqual(JSON.parse(await readFile(join(fixed, "worked.json"), "utf8")), current);
  await assert.rejects(readFile(join(fixed, "failed.json")), { code: "ENOENT" });
});
