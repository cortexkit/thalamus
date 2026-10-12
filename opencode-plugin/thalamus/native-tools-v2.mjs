import { nativeTools } from "./native-tools.mjs";
import { failure } from "./transport.mjs";

// OpenCode 2 wraps plugin tools into its code-mode `execute` tool by default, so
// they never appear top-level on the wire. Native tools replace built-ins the
// model calls directly, so every definition opts out.
const OPTIONS = Object.freeze({ codemode: false });

// The 1.x factory renders a result for OpenCode 1's slots: a string, or
// {output, attachments, metadata}. OpenCode 2 takes {content, metadata}; its
// `output` field means structured output and fails a tool that declares no
// output schema, so the text goes into `content` instead.
export function toolResultV2(value) {
  if (typeof value === "string") return { content: value };
  if (value && typeof value === "object" && typeof value.output === "string") {
    const files = Array.isArray(value.attachments)
      ? value.attachments
        .filter((file) => typeof file?.url === "string" && typeof file?.mime === "string")
        .map((file) => ({ type: "file", uri: file.url, mime: file.mime }))
      : [];
    const content = [{ type: "text", text: value.output }, ...files];
    return value.metadata && typeof value.metadata === "object" && !Array.isArray(value.metadata)
      ? { content, metadata: value.metadata }
      : { content };
  }
  throw failure("invalid_reply");
}

// Reuses the 1.x catalog discovery and module-forwarded execution unchanged and
// adapts only the registration shape: OpenCode 2 registers tools through
// `ctx.tool.transform`, takes JSON Schema as `input`, and passes
// {sessionID, id, signal} where OpenCode 1 passed {sessionID, callID, abort}.
export async function nativeToolsV2({ settings, env, admit, now }) {
  const lane = await nativeTools({ settings, env, admit, now });
  if (!lane) return null;
  const tools = Object.entries(lane.tool).map(([name, definition]) => {
    const schema = {};
    lane["tool.definition"]({ toolID: name }, schema);
    return Object.freeze({
      name,
      description: definition.description,
      input: schema.jsonSchema,
      async execute(input, context) {
        const result = await definition.execute(input, {
          sessionID: context?.sessionID, callID: context?.id, abort: context?.signal,
        });
        return toolResultV2(result);
      },
    });
  });
  return {
    tools,
    // The host may run the transform again (reload); each run registers the
    // same definitions discovered once at startup.
    transform(editor) {
      for (const tool of tools) {
        // Same-name replacement of a built-in, as measured on 2.0.26: remove, then add.
        if (editor.get(tool.name)) editor.remove(tool.name);
        editor.add({ ...tool, input: structuredClone(tool.input), options: { ...OPTIONS } });
      }
    },
  };
}
