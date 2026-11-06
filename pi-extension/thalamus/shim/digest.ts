import { createHash } from "node:crypto";

// JSON with sorted object keys and no whitespace. Unsupported values follow
// JSON.stringify: object properties disappear and array entries become null.
// Answers undefined for a value JSON.stringify leaves out, such as undefined itself.
export function canonical(value: unknown): string | undefined {
  if (value !== null && typeof value === "object" && typeof (value as { toJSON?: unknown }).toJSON === "function") {
    return canonical((value as { toJSON(): unknown }).toJSON());
  }
  if (value === null || typeof value !== "object") return JSON.stringify(value);
  if (Array.isArray(value)) {
    return `[${value.map((item) => canonical(item) ?? "null").join(",")}]`;
  }
  const fields: string[] = [];
  for (const key of Object.keys(value).sort()) {
    const text = canonical((value as Record<string, unknown>)[key]);
    if (text !== undefined) fields.push(`${JSON.stringify(key)}:${text}`);
  }
  return `{${fields.join(",")}}`;
}

// The host supplies the model-visible projection, not its bookkeeping fields.
export function digest(message: unknown, project: (value: unknown) => unknown = (value) => value) {
  return createHash("sha256").update(canonical(project(message))!, "utf8").digest("hex");
}
