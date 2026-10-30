import { createHash } from "node:crypto";

// JSON with sorted object keys and no whitespace. Unsupported values follow
// JSON.stringify: object properties disappear and array entries become null.
export function canonical(value) {
  if (value !== null && typeof value === "object" && typeof value.toJSON === "function") {
    return canonical(value.toJSON());
  }
  if (value === null || typeof value !== "object") return JSON.stringify(value);
  if (Array.isArray(value)) {
    return `[${value.map((item) => canonical(item) ?? "null").join(",")}]`;
  }
  const fields = [];
  for (const key of Object.keys(value).sort()) {
    const text = canonical(value[key]);
    if (text !== undefined) fields.push(`${JSON.stringify(key)}:${text}`);
  }
  return `{${fields.join(",")}}`;
}

// The host supplies the model-visible projection, not its bookkeeping fields.
export function digest(message, project = (value) => value) {
  return createHash("sha256").update(canonical(project(message)), "utf8").digest("hex");
}

// A host may add transient parts only for a step. Its accessors and predicate
// select the stored parts before applying the same model-visible projection.
export function frozenDigest(message, { project, parts, withParts, includePart }) {
  const value = parts(message);
  return digest(withParts(message, Array.isArray(value) ? value.filter(includePart) : value), project);
}
