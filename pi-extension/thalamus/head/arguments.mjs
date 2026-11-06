import { readFile, realpath } from "node:fs/promises";
import { basename, dirname, join } from "node:path";
import { pathToFileURL } from "node:url";
import { readPiPackage } from "./bootstrap.mjs";

// A plan tool runs on the arguments the model wrote, or not at all.
//
// Pi 1.5.0 checks a tool call against a coerced copy of its arguments and hands that copy
// to the tool (pi-ai's `validateToolArguments` compiles the tool's schema with pi-schema's
// `coerce: true`): a null in a required string arrives as "null", a null in a required
// number array as [0], a bare "3" as [3], a number where a string is required as its
// text. The module serving the tool would run it on a value the model never sent and
// couldn't tell. OpenCode 2 refuses such a call instead, and so do Pi heads.
//
// Pi runs a tool's `prepareArguments` on the raw arguments before it validates them, so
// each plan tool checks them there against its own schema, with Pi's own validator and
// options minus coercion. Valid arguments are returned as the very same object: pi-schema
// copies only what its coercion changes, and a valid value has nothing to change, so the
// tool's `execute` gets exactly what the model wrote. Invalid ones fail the call before it
// runs, worded as Pi words its own validation failures, which is what the model reads.

const PI_AI = "@earendil-works/pi-ai";
const PI_SCHEMA = "@earendil-works/pi-schema";

// The folder and manifest of package `name` as Node finds it for a module in folder
// `from`: the first `node_modules/<name>` in `from` or a folder above it, skipping
// folders that are themselves named `node_modules`, as Node's lookup does.
async function findPackage(name, from) {
  for (let dir = from; ; dir = dirname(dir)) {
    if (basename(dir) !== "node_modules") {
      const candidate = join(dir, "node_modules", name);
      const manifest = await readFile(join(candidate, "package.json"), "utf8").then(JSON.parse, () => undefined);
      if (manifest?.name === name) return { root: await realpath(candidate), manifest };
    }
    if (dirname(dir) === dir) throw new Error(`${name} not found from ${from}`);
  }
}

// The file an `exports` entry names for an `import` in Node: the first of its conditions
// Node applies (`node`, `import`, `default`), in the entry's own order.
function exportTarget(entry) {
  if (typeof entry === "string") return entry;
  if (!entry || typeof entry !== "object" || Array.isArray(entry)) return undefined;
  for (const [condition, value] of Object.entries(entry)) {
    if (condition !== "node" && condition !== "import" && condition !== "default") continue;
    const target = exportTarget(value);
    if (target !== undefined) return target;
  }
  return undefined;
}

async function importExport(pkg, subpath) {
  const target = exportTarget(pkg.manifest.exports?.[subpath]);
  if (typeof target !== "string" || !target.startsWith("./")) throw new Error(`${pkg.manifest.name} exports no ${subpath}`);
  return import(pathToFileURL(join(pkg.root, target)).href);
}

// pi-schema exactly as the running Pi validates tool calls with it: Pi's pi-ai is found
// from Pi's own package, and pi-schema from pi-ai's, as Node resolves pi-ai's own import
// of it. A copy of the extension's own (a development dependency) could be a different
// release from the Pi that runs. Rejects with code `pi_schema_unavailable` when it can't
// be loaded.
export async function loadPiSchema({ entry } = {}) {
  try {
    const host = await readPiPackage({ entry });
    const ai = await findPackage(PI_AI, host.root);
    const schema = await findPackage(PI_SCHEMA, ai.root);
    const [{ compile }, { formats }] = await Promise.all([importExport(schema, "."), importExport(schema, "./formats")]);
    if (typeof compile !== "function" || !formats || typeof formats !== "object") throw new Error(`${PI_SCHEMA} is incomplete`);
    return { compile, formats };
  } catch (error) {
    const detail = typeof error?.message === "string" ? `: ${error.message.slice(0, 300)}` : "";
    throw Object.assign(new Error(`pi_schema_unavailable${detail}`), { code: "pi_schema_unavailable" });
  }
}

// A pi-schema error's path (a JSON Pointer) as Pi shows it to the model: `/edits/0/oldText`
// is `edits.0.oldText`, and the arguments themselves are `root` (pi-ai's
// `formatValidationPath`).
function shownPath(pointer) {
  if (pointer === "") return "root";
  return pointer.slice(1).split("/").map((segment) => segment.replace(/~1/g, "/").replace(/~0/g, "~")).join(".");
}

const isEmptyObject = (value) => value !== null && typeof value === "object" && !Array.isArray(value)
  && Object.keys(value).length === 0;

// The `prepareArguments` of plan tool `name` with JSON Schema `schema`. `validator()`
// answers pi-schema's `{compile, formats}` from the running Pi, or throws when it couldn't
// be loaded: the call then fails, since Pi would otherwise run the tool on its coerced copy.
export function argumentCheck(name, schema, validator) {
  let strict;
  let coercing;
  return function prepareArguments(raw) {
    const { compile, formats } = validator();
    // Compiled on the first call, then kept: one plan tool's schema never changes, and a
    // changed tool is registered again with a check of its own.
    strict ??= compile(schema, { formats, coerce: false, unresolvedRefs: "reject" });
    if (strict.check(raw)) return raw;
    // Pi gives a tool `{}` for arguments that aren't a JSON object, and its own validation
    // then reports the model's malformed text. Pi's own coercing check is run on `{}` here:
    // when it refuses too, Pi refuses the call next, with that report, so it is left to Pi.
    if (isEmptyObject(raw)) {
      coercing ??= compile(schema, { formats, coerce: true, unresolvedRefs: "reject" });
      if (!coercing.parse(raw).ok) return raw;
    }
    const errors = strict.errors(raw).map((error) => `  - ${shownPath(error.path)}: ${error.message}`).join("\n");
    throw new Error(`Validation failed for tool "${name}":\n${errors}\n\nReceived arguments:\n${JSON.stringify(raw, null, 2)}`);
  };
}
