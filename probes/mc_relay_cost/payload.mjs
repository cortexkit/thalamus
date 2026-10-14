// Synthetic rendered messages keep serialization work proportional to real step payloads.
export const SIZES = [
  { label: "183 KiB (gateway median)", bytes: 183 * 1024 },
  { label: "300 KiB (gateway p99)", bytes: 300 * 1024 },
  { label: "1.9 MiB (gateway maximum)", bytes: Math.round(1.9 * 1024 * 1024) },
  { label: "3 MiB (cap)", bytes: 3 * 1024 * 1024 },
];

const prose = 'Review the next source file and its tests.\nThe reader said "keep the API stable"; explain the behavior, edge cases, and validation results.\n';
const text = prose.repeat(Math.ceil(4096 / prose.length)).slice(0, 4096);

export function makePayload(targetBytes) {
  const payload = { protocol_version: 2, request_id: "benchmark", sessionID: "synthetic-session", step: 42, messages: [] };
  for (let index = 0; ; index++) {
    const message = {
      id: `message-${index}`,
      role: index % 2 === 0 ? "user" : "assistant",
      parts: [
        { id: `part-${index}-text`, type: "text", text },
        {
          id: `part-${index}-tool`, type: "tool", tool: "read",
          state: {
            status: "completed", input: { filePath: `src/component-${index}.ts`, offset: 1, limit: 100 },
            output: text,
          },
        },
      ],
    };
    payload.messages.push(message);
    // Reserve a final short text part, rather than filling the payload with one huge string.
    const padding = { id: "padding", role: "user", parts: [{ type: "text", text: "" }] };
    payload.messages.push(padding);
    const bytes = Buffer.byteLength(JSON.stringify(payload));
    payload.messages.pop();
    if (bytes > targetBytes) {
      payload.messages.pop();
      payload.messages.push(padding);
      const missing = targetBytes - Buffer.byteLength(JSON.stringify(payload));
      if (missing < 0) throw new Error("Payload target too small for the envelope");
      const phrase = "Continue the review. ";
      // ASCII padding has exactly one wire byte per character.
      padding.parts[0].text = phrase.repeat(Math.ceil(missing / phrase.length)).slice(0, missing);
      return payload;
    }
  }
}

export function percentile(values, fraction) {
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.max(0, Math.ceil(sorted.length * fraction) - 1)];
}
