// Rebuilding model messages from stored OpenCode 2 rows.
//
// Once a compaction marker is written, OpenCode builds a request only from the rows at
// and after its newest marker. The messages a view keeps below that marker are rebuilt
// here from the rows the module reads back from OpenCode, in the same representation
// OpenCode's own conversion (`to-llm-message.ts`, 2.2.3) gives them, so a request is the
// same bytes whether a row was built by OpenCode or restored here. The conversion follows
// Magic Context's standalone OpenCode 2 plugin (`fold/restore.ts`), which pins it against
// requests the host rendered for the same rows.
//
// A row is the message as OpenCode's HTTP API serves it: `{ id, type, ...fields }`.
import { fileURLToPath } from "node:url";
import { hostMediaAsset } from "./host-media.mjs";

/** The text that stands in for an attachment no host media object could be built for. */
export function unavailableAttachmentNote(name, mediaType) {
  return `[Attachment ${name ? `"${name}" ` : ""}(${mediaType}) is not available in this restored history]`;
}

const IMAGE_MIMES = new Set(["image/png", "image/jpeg", "image/gif", "image/webp"]);

// From OpenCode 2.0.15 a media part carries the host's own `Media.Asset` (host-media.mjs).
// When none can be built, the attachment becomes a fixed note, so the row's text still
// reaches the model and the host doesn't reject the request.
const hostMedia = {
  asset: (data, mediaType) => hostMediaAsset(data, mediaType),
  unavailable: () => {},
};

function attachmentParts(files, media) {
  const seen = new Map();
  return files.flatMap((file) => {
    // OpenCode sends an inline image repeated under the same mention once.
    if (IMAGE_MIMES.has(file.mime) && file.source?.type === "inline" && file.mention?.text) {
      const key = JSON.stringify([file.mime, file.name ?? null, file.description ?? null, file.mention.text]);
      const payloads = seen.get(key) ?? new Set();
      if (payloads.has(file.data)) return [];
      payloads.add(file.data);
      seen.set(key, payloads);
    }
    const uri = file.source?.type === "uri" ? file.source.uri : undefined;
    const location = uri?.startsWith("file:") ? fileURLToPath(uri) : undefined;
    if (file.mime === "text/plain" || file.mime === "application/x-directory") {
      const directory = file.mime === "application/x-directory";
      const lines = [
        directory
          ? `Attached directory: ${location ?? file.name ?? uri ?? "directory"}`
          : `Attached file: ${file.name ?? uri ?? "inline attachment"}`,
        file.description === undefined ? undefined : `Description: ${file.description}`,
        directory && !file.data.length ? undefined : "",
        directory && !file.data.length ? undefined : Buffer.from(file.data, "base64").toString("utf8"),
      ].filter((line) => line !== undefined);
      return [{
        type: "text",
        text: `\n\n${lines.join("\n")}`,
        metadata: { attachment: { source: file.source, name: file.name, description: file.description } },
      }];
    }
    if (!IMAGE_MIMES.has(file.mime) && file.mime !== "application/pdf") return [];
    const metadata = file.description === undefined ? undefined : { description: file.description };
    const located = location ? [{ type: "text", text: `Attached file: ${location}` }] : [];
    const asset = media.asset(file.data, file.mime);
    if (typeof asset === "string") {
      media.unavailable({ name: file.name, mediaType: file.mime, reason: asset });
      return [...located, { type: "text", text: unavailableAttachmentNote(file.name, file.mime) }];
    }
    // The same keys, in the same order, as OpenCode's own rendering of a stored attachment.
    return [...located, { type: "media", media: asset, filename: file.name, metadata }];
  });
}

/**
 * The model messages OpenCode would build for stored `row` in a request to `model`
 * (`{ providerID, id }`). Depends only on the row and the model, so the same row always
 * gives the same messages.
 */
export function restoreRow(row, model, media = hostMedia) {
  const make = (role, content, metadata = row.metadata) => ({
    id: row.id,
    role,
    content,
    ...(metadata === undefined ? {} : { metadata }),
  });
  if (row.type === "user") {
    const content = [
      ...(row.skills ?? []).flatMap((skill) => (skill.text === undefined ? [] : [{ type: "text", text: skill.text }])),
      ...(row.text ? [{ type: "text", text: row.text }] : []),
      ...attachmentParts(row.files ?? [], media),
    ];
    return content.length
      ? [make("user", content, { ...(row.metadata ?? {}), ...(row.agents?.length ? { agents: row.agents } : {}) })]
      : [];
  }
  // OpenCode renders an instruction-update row as a bare system message, without the
  // row's id or metadata.
  if (row.type === "system") return [{ role: "system", content: [{ type: "text", text: row.text ?? "" }] }];
  if (row.type === "synthetic" || row.type === "skill") return [make("user", [{ type: "text", text: row.text ?? "" }])];
  if (row.type === "location-switched") {
    return [make("user", [{ type: "text", text: `The working directory has been changed to ${row.location.directory}.` }])];
  }
  if (row.type === "shell") {
    return row.metadata?.background === true
      ? []
      : [make("user", [{
          type: "text",
          text: `The following shell command was executed by the user:\n\nCommand:\n${row.command}\n\nOutput:\n${row.output?.output ?? ""}`,
        }])];
  }
  if (row.type !== "assistant") return [];
  // Provider state (signatures, item ids) is sent back only to the model that wrote it.
  const sameProvider = row.model?.providerID === model.providerID;
  const sameModel = sameProvider && row.model?.id === model.id;
  const reuse = sameModel && row.error === undefined;
  const providerMetadata = (state) => (state === undefined ? undefined : { [model.providerID]: state });
  const reasoningInterrupted = (row.content ?? []).some(
    (part) => part.type === "reasoning" && part.time !== undefined && part.time.completed === undefined,
  );
  const content = [];
  const results = [];
  for (const part of row.content ?? []) {
    const native = part.native;
    if (part.type === "text") {
      if (part.text !== "") {
        content.push({ type: "text", text: part.text, providerMetadata: reuse ? providerMetadata(native) : undefined });
      }
      continue;
    }
    if (part.type === "reasoning") {
      if (part.text !== "" || (reuse && !reasoningInterrupted && native !== undefined)) {
        content.push({
          type: row.error === undefined && !reasoningInterrupted ? "reasoning" : "text",
          text: part.text,
          providerMetadata: reuse && !reasoningInterrupted ? providerMetadata(native) : undefined,
        });
      }
      continue;
    }
    if (part.type !== "tool") continue;
    const state = part.state ?? {};
    const completed = state.status === "completed" || state.status === "error";
    const toolReuse = reuse || (sameModel && part.executed === true && completed);
    let input = state.input;
    if (state.status === "streaming" && typeof input === "string") {
      try {
        input = JSON.parse(input);
      } catch {
        // An unfinished tool input stays text, as OpenCode keeps it.
      }
    }
    content.push({
      type: "tool-call",
      id: part.id,
      name: part.name,
      input,
      providerExecuted: part.executed,
      providerMetadata: toolReuse ? providerMetadata(native) : undefined,
    });
    if (!completed) continue;
    const toolContent = state.content ?? [];
    const single = toolContent.length === 1 ? toolContent[0] : undefined;
    const result = {
      type: "tool-result",
      id: part.id,
      name: part.name,
      providerExecuted: part.executed,
      providerMetadata: (part.executed === true ? sameProvider : reuse) ? providerMetadata(native) : undefined,
      result:
        state.status === "error"
          ? { error: state.error, content: toolContent }
          : single?.type === "text"
            ? { type: "text", value: single.text }
            : { type: "content", value: toolContent },
      ...(state.status === "error" ? { resultType: "error" } : {}),
    };
    // A provider-executed result stays in the assistant message; any other goes in its
    // own `tool` message after it.
    if (part.executed === true) content.push(result);
    else results.push({ role: "tool", content: [result] });
  }
  return [...(content.length ? [make("assistant", content)] : []), ...results];
}
