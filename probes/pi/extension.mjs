// Probe extension for Pi (measured on 1.1.0 and 1.3.0). It records which extension events fire,
// in what order and with what shape, and it exercises the levers a harness bridge would use: a
// per-step message transform, refusal attempts before a model send, a tool gate, a native tool
// that takes a built-in's name, a slash command that adds a notice row, compaction veto and a
// loopback call back to the driver. Behaviour is selected by markers in the newest user text (so
// one Pi process can run many scenarios) and by PROBE_* environment variables set by probe.py.
// This is an experiment, not bridge code.
import { appendFileSync, closeSync, readFileSync } from "node:fs";

const LOG = process.env.PROBE_EXT_LOG;
const NAME = process.env.PROBE_EXT_NAME || "main";
// The bridge credential is read once at load. With PROBE_SCRUB_TOKEN=1 it is then removed from
// this process's environment, so shells the model starts through Pi's tools cannot inherit it.
// With PROBE_TOKEN_FD set, the token instead arrives on that inherited descriptor (as the harness
// host delivers it) and the descriptor is closed after reading.
function tokenFromFd() {
	const fd = Number(process.env.PROBE_TOKEN_FD);
	try {
		return readFileSync(fd, "latin1").replace(/\n$/, "");
	} finally {
		closeSync(fd);
	}
}
const BRIDGE_TOKEN = process.env.PROBE_TOKEN_FD ? tokenFromFd() : process.env.PROBE_BRIDGE_TOKEN;
if (process.env.PROBE_SCRUB_TOKEN === "1") delete process.env.PROBE_BRIDGE_TOKEN;

function log(kind, data = {}) {
	if (!LOG) return;
	appendFileSync(LOG, JSON.stringify({ ext: NAME, kind, at: Date.now(), ...data }) + "\n");
}

function textOf(message) {
	const content = message?.content;
	if (typeof content === "string") return content;
	if (Array.isArray(content)) return content.map((part) => (part?.type === "text" ? part.text : "")).join("");
	return "";
}

function newestUserText(messages) {
	for (let i = messages.length - 1; i >= 0; i--) {
		const m = messages[i];
		if (m.role === "user" || m.role === "custom") return textOf(m);
	}
	return "";
}

function rewriteParts(message) {
	if (typeof message.content === "string") {
		message.content = message.content.replaceAll("HISTORY_BYTES", "WIRE_BYTES");
	} else if (Array.isArray(message.content)) {
		for (const part of message.content) {
			if (part?.type === "text") part.text = part.text.replaceAll("HISTORY_BYTES", "WIRE_BYTES");
		}
	}
}

// The extension API members the Thalamus bridge (pi-extension/thalamus, including its Magic Context
// history transform in magic-context.mjs) and its status UI (pi-extension/mc-ui)
// call, reported as their `typeof`, so a host release that drops or renames one shows up here.
function apiSurface(pi, ctx) {
	const sm = ctx?.sessionManager ?? {};
	const kinds = (object, names) => Object.fromEntries(names.map((name) => [name, typeof object?.[name]]));
	return {
		pi: kinds(pi, ["on", "registerCommand", "registerTool", "registerEntryRenderer", "sendMessage", "appendEntry",
			"getActiveTools", "getAllTools"]),
		ctx: kinds(ctx, ["abort", "isIdle", "getSystemPrompt", "model", "hasUI", "cwd", "ui", "sessionManager", "signal"]),
		ui: kinds(ctx?.ui, ["notify", "custom", "setStatus", "setFooter"]),
		sessionManager: kinds(sm, ["getSessionId", "getSessionFile", "getBranch", "getLeafId", "getEntries",
			"appendCompaction"]),
	};
}

// Pi builds the `context` messages from the selected branch (`buildSessionProjection`): a
// `message` entry yields its message, a `custom_message` entry a `custom` message and a
// `branch_summary` entry a `branchSummary` message; other entry kinds yield nothing. This checks
// that premise, which `bindEntries` in pi-extension/thalamus/magic-context.mjs uses to tie each
// message to its journal entry, against the live journal on every step.
// It never throws: a throw here would skip the fence markers handled after it in `context`.
function projection(sessionManager, messages) {
	try {
		return projectionOf(sessionManager.getBranch(), messages);
	} catch (error) {
		return { error: String(error) };
	}
}

function projectionOf(branch, messages) {
	const projected = [];
	for (const entry of branch) {
		if (entry.type === "message" && entry.message?.role !== "system") projected.push([entry.message.role, entry.message]);
		else if (entry.type === "custom_message") projected.push(["custom", null]);
		else if (entry.type === "branch_summary" && entry.summary) projected.push(["branchSummary", null]);
	}
	const mismatches = [];
	for (let i = 0; i < Math.max(projected.length, messages.length); i++) {
		const [role, message] = projected[i] ?? [];
		const actual = messages[i];
		const same = role === actual?.role && (message === null || JSON.stringify(message) === JSON.stringify(actual));
		if (!same) mismatches.push({ index: i, expected: role ?? null, actual: actual?.role ?? null });
	}
	return {
		entry_kinds: [...new Set(branch.map((entry) => entry.type))].sort(),
		projected: projected.length,
		messages: messages.length,
		mismatches: mismatches.slice(0, 3),
	};
}

export default function probe(pi) {
	log("loaded", {
		bridge_url_visible: Boolean(process.env.PROBE_BRIDGE_URL),
		token_visible: Boolean(BRIDGE_TOKEN),
	});

	pi.on("session_start", async (event, ctx) => {
		const sessionId = ctx.sessionManager.getSessionId();
		log("session_start", { reason: event.reason, session_id: sessionId, session_file: ctx.sessionManager.getSessionFile() });
		log("api_surface", apiSurface(pi, ctx));
		const url = process.env.PROBE_BRIDGE_URL;
		if (url) {
			// Admission over the bridge channel: a loopback HTTP POST to PROBE_BRIDGE_URL (served by the
			// probe driver, standing in for the harness module) with the bearer captured at load.
			try {
				const response = await fetch(url + "/bridge/probe/admit", {
					method: "POST",
					headers: { "content-type": "application/json", authorization: "Bearer " + BRIDGE_TOKEN },
					body: JSON.stringify({ session_id: sessionId, pid: process.pid }),
					signal: AbortSignal.timeout(1000),
				});
				log("bridge_admit", { status: response.status, body: await response.text() });
			} catch (error) {
				log("bridge_admit_failed", { error: String(error) });
			}
		}
	});

	pi.on("before_agent_start", async (event) => {
		log("before_agent_start", { message_type: event.messageType ?? null, prompt: event.prompt ?? null,
			custom_type: event.message?.customType ?? null });
		// Holds the run in its starting phase, so the driver can send a second prompt or an abort
		// before the run's first model request.
		if ((event.prompt ?? "").includes("SLOW_START")) await new Promise((resolve) => setTimeout(resolve, 800));
	});

	pi.on("input", async (event) => {
		log("input", { text: event.text, source: event.source, streaming_behavior: event.streamingBehavior });
	});

	pi.on("context", async (event, ctx) => {
		const newest = newestUserText(event.messages);
		log("context", {
			count: event.messages.length,
			roles: event.messages.map((m) => m.role + (m.customType ? ":" + m.customType : "")),
			newest,
			// Record which fields the context event's messages carry, to see whether any message id
			// is available to a transform that must key messages by identity.
			first_keys: event.messages[0] ? Object.keys(event.messages[0]).sort() : [],
			projection: projection(ctx.sessionManager, event.messages),
			api_surface: apiSurface(pi, ctx),
		});
		if (newest.includes("SLOW_CONTEXT")) {
			const started = Date.now();
			await new Promise((resolve) => setTimeout(resolve, 2500));
			log("context_slow_done", { waited_ms: Date.now() - started });
		}
		if (newest.includes("THROW_CONTEXT")) throw new Error("PROBE_MANAGED_REFUSAL");
		if (newest.includes("ABORT_CONTEXT")) {
			ctx.abort();
			log("context_abort_called", { signal_aborted: ctx.signal?.aborted ?? null });
			return;
		}
		if (newest.includes("REWRITE_INPLACE")) {
			for (const m of event.messages) if (m.role === "user") rewriteParts(m);
			return;
		}
		if (newest.includes("REWRITE_RETURN")) {
			const messages = event.messages.map((m) => {
				if (m.role !== "user") return m;
				const copy = structuredClone(m);
				rewriteParts(copy);
				return copy;
			});
			return { messages };
		}
		return undefined;
	});

	pi.on("before_provider_request", async (event, ctx) => {
		const payload = event.payload ?? {};
		const messages = Array.isArray(payload.messages) ? payload.messages : [];
		const newest = newestUserText(messages.filter((m) => m.role === "user"));
		log("before_provider_request", {
			messages: messages.length,
			tools: Array.isArray(payload.tools) ? payload.tools.map((t) => t.function?.name ?? t.name) : null,
		});
		if (newest.includes("THROW_BPR")) throw new Error("PROBE_BPR_REFUSAL");
		if (newest.includes("ABORT_BPR")) {
			// The provider-dispatch fence: abort after the payload is built, before it is sent.
			ctx.abort();
			log("bpr_abort_called", { signal_aborted: ctx.signal?.aborted ?? null });
		}
		return undefined;
	});

	pi.on("tool_call", async (event) => {
		log("tool_call", { tool: event.toolName, id: event.toolCallId, input: event.input });
		const command = event.input?.command ?? "";
		if (command.includes("PROBE_GATE")) return { block: true, reason: "PROBE_GATE_DENIED" };
		return undefined;
	});

	pi.on("tool_result", async (event) => {
		log("tool_result", { tool: event.toolName, id: event.toolCallId, is_error: event.isError });
	});

	for (const name of ["agent_start", "agent_end", "agent_settled", "turn_start", "turn_end", "session_shutdown", "session_compact", "session_compact_failed"]) {
		pi.on(name, async (event) => {
			const extra = {};
			if (name === "agent_settled") extra.aborted = event.aborted;
			if (name === "agent_end") extra.will_retry = event.willRetry;
			log(name, extra);
		});
	}

	pi.on("message_end", async (event) => {
		const m = event.message;
		log("message_end", { role: m.role, custom_type: m.customType ?? null, text: textOf(m).slice(0, 120), stop: m.stopReason ?? null });
		// A durable receipt beside the landed message: an entry the model never sees, carrying the
		// delivery id that Pi's own user messages have no field for.
		if (m.role === "user" && textOf(m).includes("RECEIPT_PROBE")) {
			pi.appendEntry("thalamus-receipt", { delivery_id: "dlv_receipt_probe", bytes: textOf(m).length });
		}
	});

	pi.on("session_before_compact", async (event) => {
		log("session_before_compact", { reason: event.reason, will_retry: event.willRetry });
		if (process.env.PROBE_CANCEL_COMPACT === "1") return { cancel: true };
		return undefined;
	});

	// A notice row: a custom message that reaches the model (as user-role text on the wire) but is
	// stored as a custom_message entry, not as a person's user message. The harness module (here the
	// probe driver) triggers it with an RPC `prompt` carrying the command; Pi runs extension commands
	// immediately, even while a turn is in progress.
	pi.registerCommand("probe-notice", {
		description: "Probe: add a model-visible notice row",
		handler: async (args, ctx) => {
			const idle = ctx.isIdle();
			log("notice_command", { args, idle });
			await pi.sendMessage(
				{ customType: "thalamus-notice", content: args, display: false, details: { delivery_id: "dlv_probe_" + args.length } },
				{ deliverAs: "steer", triggerTurn: true },
			);
		},
	});
	pi.registerCommand("probe-notice-quiet", {
		description: "Probe: store a notice row without starting a turn",
		handler: async (args) => {
			log("notice_quiet_command", { args });
			await pi.sendMessage({ customType: "thalamus-notice", content: args, display: false }, { triggerTurn: false });
		},
	});

	if (process.env.PROBE_OVERRIDE_BASH === "1") {
		pi.registerTool({
			name: "bash",
			label: "bash (probe)",
			description: "PROBE_OVERRIDE_BASH_DESC: forwarded to the module in a real bridge.",
			parameters: {
				type: "object",
				properties: { command: { type: "string", description: "Command to run" } },
				required: ["command"],
				additionalProperties: false,
			},
			async execute(toolCallId, params) {
				log("override_bash_execute", { id: toolCallId, command: params.command });
				return { content: [{ type: "text", text: "PROBE_OVERRIDE_RESULT" }], details: undefined };
			},
		});
	}
}
