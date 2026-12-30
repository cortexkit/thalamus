/**
 * What a module does in chats: the manifest's optional `hooks` list, declared
 * by a provider and read from the catalog. The rules and the reasons are those
 * of `subc_protocol::hooks`, and both sides' tests read the same samples.
 */
const MAX_ENTRIES = 32;
const MAX_TOOLS = 256;
const MAX_NAME_BYTES = 128;
const MAX_REASON_BYTES = 256;
/** Why a list can't be read. It names the place and the rule, never the declared value. */
class HooksShapeError extends Error {
}
function fail(place, rule) {
    throw new HooksShapeError(`${place} ${rule}`);
}
function checkName(name, place) {
    if (name.length === 0)
        fail(place, "has an empty name");
    const bytes = new TextEncoder().encode(name).length;
    if (bytes > MAX_NAME_BYTES)
        fail(place, `has a name of ${bytes} bytes, more than ${MAX_NAME_BYTES}`);
}
function stringMember(entry, member, place) {
    const value = entry[member];
    if (value === undefined || typeof value === "string")
        return value;
    return fail(`${place}.${member}`, "must be a string");
}
function booleanMember(entry, member, place) {
    const value = entry[member];
    if (value === undefined || typeof value === "boolean")
        return value;
    return fail(`${place}.${member}`, "must be true or false");
}
function namesMember(entry, member, place) {
    const value = entry[member];
    if (value === undefined)
        return undefined;
    if (!Array.isArray(value) || !Array.from(value).every((name) => typeof name === "string")) {
        return fail(`${place}.${member}`, "must be a list of names");
    }
    return value;
}
function checkEntry(value, place) {
    if (value === null || typeof value !== "object" || Array.isArray(value))
        return fail(place, "must be an object");
    const entry = value;
    const hook = stringMember(entry, "hook", place) ?? fail(`${place}.hook`, "is required");
    const phase = stringMember(entry, "phase", place);
    const ops = namesMember(entry, "ops", place);
    const tools = namesMember(entry, "tools", place);
    const readsStructured = booleanMember(entry, "reads_structured", place);
    const onUnavailable = stringMember(entry, "on_unavailable", place);
    checkName(hook, `${place}.hook`);
    if (phase !== undefined)
        checkName(phase, `${place}.phase`);
    if (onUnavailable !== undefined)
        checkName(onUnavailable, `${place}.on_unavailable`);
    for (const name of ops ?? [])
        checkName(name, `${place}.ops`);
    for (const name of tools ?? [])
        checkName(name, `${place}.tools`);
    if (tools !== undefined && tools.length === 0)
        fail(`${place}.tools`, "must not be empty; leave it out for every tool");
    if (tools !== undefined && tools.length > MAX_TOOLS)
        fail(`${place}.tools`, `has ${tools.length} names, more than ${MAX_TOOLS}`);
    // Only a hook's own contract says which members belong to it, so nothing
    // more is checked for a hook that this version doesn't know.
    if (["pre_user", "post_assistant", "pre_tool", "post_tool"].includes(hook)) {
        const preTool = hook === "pre_tool";
        const postTool = hook === "post_tool";
        if (preTool && phase === undefined)
            fail(`${place}.phase`, "is required on pre_tool");
        if (!preTool && phase !== undefined)
            fail(`${place}.phase`, "belongs only on pre_tool");
        if (preTool && ops !== undefined)
            fail(`${place}.ops`, "doesn't belong on pre_tool");
        if (!preTool && ops === undefined)
            fail(`${place}.ops`, "is required; an empty list means that it only reads");
        if (!preTool && !postTool && tools !== undefined) {
            fail(`${place}.tools`, "belongs only on pre_tool and post_tool");
        }
        if (!postTool && readsStructured !== undefined)
            fail(`${place}.reads_structured`, "belongs only on post_tool");
        if (ops?.includes("replace_structured") && readsStructured !== true) {
            fail(`${place}.ops`, postTool
                ? "has replace_structured, which needs reads_structured: true"
                : "has replace_structured, which belongs only on post_tool");
        }
        if (hook === "post_assistant" && onUnavailable === "refuse") {
            fail(`${place}.on_unavailable`, "can't be refuse on post_assistant");
        }
    }
    return entry;
}
/** Equal text for equal JSON, whatever the order of an object's members. */
function canonicalText(value) {
    return JSON.stringify(value, (_key, member) => member !== null && typeof member === "object" && !Array.isArray(member)
        ? Object.fromEntries(Object.entries(member).sort(([left], [right]) => (left < right ? -1 : left > right ? 1 : 0)))
        : member);
}
function checkHooks(value) {
    if (!Array.isArray(value))
        return fail("hooks", "must be a list");
    if (value.length > MAX_ENTRIES)
        fail("hooks", `has ${value.length} entries, more than ${MAX_ENTRIES}`);
    const entries = Array.from(value, (entry, index) => checkEntry(entry, `hooks[${index}]`));
    const first = new Map();
    entries.forEach((entry, index) => {
        const text = canonicalText(entry);
        const same = first.get(text);
        if (same !== undefined)
            fail(`hooks[${index}]`, `is the same as hooks[${same}]`);
        first.set(text, index);
    });
    return entries;
}
/** The reason why `value` isn't a list that a module may declare, or `undefined`. */
export function hooksProblem(value) {
    try {
        checkHooks(value);
        return undefined;
    }
    catch (error) {
        if (error instanceof HooksShapeError)
            return error.message;
        throw error;
    }
}
/**
 * What a catalog entry's module declares that it does in chats. The list is a
 * promise of the module and grants nothing. A service that predates the member
 * leaves it out, which reads as `undeclared`.
 */
export function readCatalogHooks(entry) {
    const { hooks } = entry;
    if (hooks === undefined)
        return { status: "undeclared" };
    if (hooks !== null && typeof hooks === "object" && !Array.isArray(hooks)) {
        const reason = hooks.malformed;
        if (typeof reason === "string" && reason.length <= MAX_REASON_BYTES && /^[ -~]+$/.test(reason)) {
            return { status: "malformed", reason };
        }
    }
    const problem = hooksProblem(hooks);
    return problem === undefined
        ? { status: "declared", hooks: hooks }
        : { status: "malformed", reason: problem };
}
//# sourceMappingURL=hooks.js.map