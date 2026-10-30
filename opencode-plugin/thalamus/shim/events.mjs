import { createEvents as createNeutralEvents } from "./neutral/events.mjs";

const display = (event) => event.type === "message.part.delta";
const weight = (event) => display(event) ? Buffer.byteLength(event.properties?.delta ?? "", "utf8") + 256 : 512;

// OpenCode and the window tracker may later mutate a part's text in place.
// Keep large tool input/output objects by reference until the scheduled drain.
function capture(event) {
  if (event.type !== "message.part.updated") return event;
  return { ...event, properties: { ...event.properties,
    part: { ...event.properties.part, state: event.properties.part.state && { ...event.properties.part.state } } } };
}

function prepare(event) {
  if (event.type === "message.part.updated" && event.properties.part.type === "tool") {
    const part = event.properties.part, state = part.state;
    const output = state?.status === "completed" ? state.output : state?.error;
    let error = typeof state?.error === "string" ? state.error.slice(0, 1024) : undefined;
    // A UTF-16 cut must not leave a lone surrogate that the Rust JSON decoder rejects.
    const last = error?.charCodeAt(error.length - 1);
    if (last >= 0xd800 && last <= 0xdbff) error = error.slice(0, -1);
    return { ...event, properties: { part: { ...part, state: { ...state,
      output_bytes: typeof output === "string" ? Buffer.byteLength(output, "utf8") : 0,
      output: undefined, attachments: undefined, error } } } };
  }
  return display(event) ? { ...event, properties: { ...event.properties } } : event;
}

function merge(previous, event) {
  const p = event.properties;
  if (previous.properties.messageID !== p.messageID || previous.properties.partID !== p.partID || previous.properties.field !== p.field) return false;
  previous.properties.delta += p.delta;
  return true;
}

export function createEvents(options = {}) {
  return createNeutralEvents({ ...options, display, weight, capture, prepare, merge,
    replaceable: (event) => display(event) || (event.type === "message.part.updated" && ["text", "reasoning"].includes(event.properties.part.type)) });
}
