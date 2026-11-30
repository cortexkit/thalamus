import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";

type Requirements = Partial<Record<
  "dependencies" | "devDependencies" | "optionalDependencies" | "peerDependencies",
  Record<string, string>
>>;
type NpmEntry = Requirements & { name?: string; version: string };
type LockedPackage = { id: string; requirements: Requirements };

const read = (file: string) => readFileSync(new URL(`../${file}`, import.meta.url), "utf8");
const nesting = "/node_modules/";
const rooted = (location: string, name: string) => location ? `${location}${nesting}${name}` : name;

function resolve(packages: Map<string, LockedPackage>, location: string, name: string): string {
  for (;;) {
    const dependency = packages.get(rooted(location, name));
    if (dependency) return dependency.id;
    if (!location) return "(not installed)";
    const parent = location.lastIndexOf(nesting);
    location = parent < 0 ? "" : location.slice(0, parent);
  }
}

function facts(packages: Map<string, LockedPackage>): string[] {
  const resolved = new Set<string>();
  for (const [location, { id, requirements }] of packages) {
    resolved.add(id);
    for (const name of Object.keys({
      ...requirements.dependencies,
      ...requirements.devDependencies,
      ...requirements.optionalDependencies,
      ...requirements.peerDependencies,
    })) {
      resolved.add(`${id} requires ${name}: ${resolve(packages, location, name)}`);
    }
  }
  return [...resolved].sort();
}

test("the npm and Bun lockfiles resolve the same package versions", () => {
  const npm = JSON.parse(read("package-lock.json")) as { packages: Record<string, NpmEntry> };
  // Bun's generated lock uses trailing commas. Match strings whole so their contents
  // are not mistaken for punctuation outside a string.
  const bun = JSON.parse(read("bun.lock").replace(/"(?:\\.|[^"\\])*"|,(?=\s*[}\]])/g,
    (token) => token === "," ? "" : token)) as {
    workspaces: Record<string, Requirements>;
    packages: Record<string, [string, string, Requirements, string]>;
  };
  const npmPackages = new Map<string, LockedPackage>();
  for (const [path, entry] of Object.entries(npm.packages)) {
    const location = path.replace(/^node_modules\//, "");
    const name = entry.name ?? location.split(nesting).at(-1);
    npmPackages.set(location, { id: path ? `${name}@${entry.version}` : "root", requirements: entry });
  }
  const bunPackages = new Map<string, LockedPackage>([["", { id: "root", requirements: bun.workspaces[""] }]]);
  for (const [key, [id, , requirements]] of Object.entries(bun.packages)) {
    const location = key.match(/@[^/]+\/[^/]+|[^/]+/g)!.join(nesting);
    bunPackages.set(location, { id, requirements });
  }
  // Bun and npm can hoist the same versions into different physical directories.
  assert.deepEqual(facts(bunPackages), facts(npmPackages), "Refresh bun.lock with `bun pm migrate` from package-lock.json");
});
