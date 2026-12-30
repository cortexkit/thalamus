import { execFile } from "node:child_process";
import { lstat } from "node:fs/promises";
import { createConnection, isIP } from "node:net";
import { tmpdir, userInfo } from "node:os";
import { posix } from "node:path";
import { promisify } from "node:util";
import { readDiscoveryConnectionFile } from "./connection-file.js";
import { installedDataHome } from "./service-data-home.js";
const FILE_NAME = "subc-connection.json";
export class ConnectionFileDiscoveryError extends Error {
    code;
    tried;
    constructor(code, tried) {
        super(`no usable subc connection file found; tried: ${tried.map(({ path, reason }) => `${path} (${reason})`).join(", ")}`);
        this.code = code;
        this.tried = tried;
        this.name = "ConnectionFileDiscoveryError";
    }
}
/**
 * Find the local service the same way as Rust discovery. A TCP refusal, not a
 * dead PID or a timeout, can justify moving on to a later candidate. No probe
 * authenticates or sends the file's key.
 *
 * Windows exception: Rust checks the ACL of the open handle, which Node and Bun
 * cannot do. Discovery only accepts regular files inside the user's profile
 * with no detected link or reparse point. Other users cannot write into another
 * user's profile without administrator rights by default; the client proves the
 * file's key in both directions. Explicit `SubcClient.connect({ connectionFile })`
 * retains its existing reader and does not apply the discovery profile rule.
 */
export async function discoverConnectionFile(options = {}) {
    return (await discoverConnection(options)).path;
}
function account(needHome) {
    const uid = process.getuid?.();
    const effectiveUid = process.geteuid?.();
    let realHome;
    // os.userInfo() looks up the effective user. Use it for the real user only
    // when the two IDs agree, never the caller's HOME as evidence of identity.
    if (needHome && uid !== undefined && uid === effectiveUid) {
        try {
            realHome = userInfo().homedir;
        }
        catch { /* No password entry. */ }
    }
    return { uid, effectiveUid, realHome };
}
function pathKey(path, windows) {
    // Rust's Path equality ignores repeated separators and interior dots, but
    // preserves '..': resolving it lexically could change a symlink's target.
    const prefix = windows && /^[\\/]{2}[^\\/]/.test(path) ? "/" : "";
    if (windows)
        path = path.replace(/^[a-z]:/i, (drive) => drive.toUpperCase());
    const components = path.split(windows ? /[\\/]+/ : /\/+/)
        .filter((part, i) => i === 0 || (part !== "." && part !== ""));
    return prefix + (components.join("/") || (path ? "/" : ""));
}
function inDir(dir, name, windows) {
    if (dir === "")
        return name;
    if (windows && /^[a-z]:$/i.test(dir))
        return dir + name;
    const sep = windows ? "\\" : "/";
    return dir + (dir.endsWith(sep) || dir.endsWith("/") ? "" : sep) + name;
}
function envValue(env, windows, key) {
    return env[key] ?? (windows ? Object.entries(env).find(([name]) => name.toUpperCase() === key)?.[1] : undefined);
}
async function osTempDirectory(platform, env, signal) {
    if (platform === "win32") {
        const read = (key) => envValue(env, true, key);
        return read("TMP") || read("TEMP") || read("USERPROFILE") || read("SYSTEMROOT") || read("WINDIR") || tmpdir();
    }
    if (env.TMPDIR !== undefined)
        return env.TMPDIR;
    if (platform === "darwin" && process.platform === "darwin") {
        // Rust asks macOS for its per-user temporary directory, not $TMP/$TEMP.
        try {
            const { stdout } = await promisify(execFile)("/usr/bin/getconf", ["DARWIN_USER_TEMP_DIR"], { signal });
            const directory = stdout.replace(/\r?\n$/, "");
            if (directory)
                return directory;
        }
        catch { /* If the OS cannot supply a directory, Rust also falls back to /tmp. */ }
    }
    return "/tmp";
}
/** @internal Ordered paths, with the account supplied independently of the environment. */
export async function connectionFileCandidates(options, identity, signal, readInstalled = installedDataHome) {
    const platform = options.platform ?? process.platform;
    const env = options.env ?? process.env;
    const windows = platform === "win32";
    const read = (key) => envValue(env, windows, key) || undefined;
    const explicit = options.explicitPath ?? read("SUBC_CONNECTION_FILE");
    if (explicit !== undefined)
        return [{ path: explicit, kind: "ordinary" }];
    const candidates = new Map();
    const push = (path, kind) => {
        const key = pathKey(path, windows);
        const previous = candidates.get(key);
        if (!previous)
            candidates.set(key, { path, kind });
        else if (kind === "installed")
            previous.kind = kind;
    };
    const join = (dir, ...names) => names.reduce((path, name) => inDir(path, name, windows), dir);
    const dataPath = (dir) => join(dir, "cortexkit", "run", FILE_NAME);
    const runtime = read("XDG_RUNTIME_DIR");
    const home = read("HOME");
    identity ??= windows ? {} : account(platform === "linux" && !runtime && !!home);
    if (runtime)
        push(join(runtime, FILE_NAME), "ordinary");
    if (!windows) {
        const callerDataHome = read("XDG_DATA_HOME");
        if (callerDataHome && posix.isAbsolute(callerDataHome))
            push(dataPath(callerDataHome), "inferred");
        const installed = home && await readInstalled(platform, home, read("XDG_CONFIG_HOME"));
        if (installed)
            push(dataPath(installed), "installed");
    }
    if (home)
        push(dataPath(join(home, ".local", "share")), "installed");
    const token = windows
        ? (["USER", "USERNAME", "HOME", "USERPROFILE"].map(read).find((value) => value !== undefined) ?? "unknown")
            .replace(/[^A-Za-z0-9_-]/gu, "_")
        : String(identity.uid ?? "unknown");
    push(join(await osTempDirectory(platform, env, signal), `subc-${token}.connection.json`), "ordinary");
    if (platform === "linux" && !runtime && home && identity.realHome && posix.isAbsolute(identity.realHome)
        && pathKey(home, false) === pathKey(identity.realHome, false) && identity.effectiveUid !== undefined) {
        push(join(`/run/user/${identity.effectiveUid}`, FILE_NAME), "ordinary");
    }
    return [...candidates.values()];
}
function errorCode(error) {
    return error?.code;
}
async function exists(path) {
    try {
        await lstat(path);
        return true;
    }
    catch {
        return false;
    }
}
async function refused(info, timeoutMs, signal) {
    const { host, port } = info.endpoints[0];
    if (!isIP(host) || host.includes("%"))
        return false;
    signal.throwIfAborted();
    return new Promise((resolve) => {
        const socket = createConnection({ host, port });
        const finish = (wasRefused) => {
            clearTimeout(timer);
            signal.removeEventListener("abort", abort);
            socket.destroy();
            resolve(wasRefused);
        };
        const abort = () => finish(false);
        const timer = setTimeout(abort, timeoutMs);
        signal.addEventListener("abort", abort, { once: true });
        socket.once("connect", abort);
        socket.once("error", (error) => finish(errorCode(error) === "ECONNREFUSED"));
    });
}
/** @internal Return the checked bytes so connecting need not reopen the selected path. */
export async function discoverConnection(options = {}) {
    const { timeoutMs } = options;
    if (timeoutMs !== undefined && (!Number.isInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 2_147_483_647)) {
        throw new RangeError("connection file discovery timeoutMs must be a positive integer no greater than 2147483647");
    }
    const tried = [];
    let pending;
    const controller = new AbortController();
    const signal = controller.signal;
    const find = async () => {
        let unusable = false;
        let firstStale;
        const candidates = await connectionFileCandidates(options, undefined, signal);
        for (const [index, candidate] of candidates.entries()) {
            signal.throwIfAborted();
            const { path, kind } = candidate;
            pending = path;
            let file;
            try {
                file = await readDiscoveryConnectionFile(path);
            }
            catch (error) {
                const missing = errorCode(error) === "ENOENT";
                unusable ||= !missing;
                tried.push({ path, reason: missing ? "not found" : error instanceof Error ? error.message : String(error) });
                continue;
            }
            const chosen = { path, file };
            const later = candidates.slice(index + 1);
            if (kind === "inferred") {
                // A caller's XDG_DATA_HOME can yield only to a readable installed file.
                const installed = later.filter((next) => next.kind === "installed");
                if ((await Promise.all(installed.map((next) => exists(next.path)))).some(Boolean)
                    && await refused(file.info, 20, signal)) {
                    for (const next of installed) {
                        signal.throwIfAborted();
                        pending = next.path;
                        try {
                            return { path: next.path, file: await readDiscoveryConnectionFile(next.path) };
                        }
                        catch { /* Keep trying installed files. */ }
                    }
                }
            }
            else if (kind !== "installed" && (await Promise.all(later.map((next) => exists(next.path)))).some(Boolean)
                && await refused(file.info, 500, signal)) {
                firstStale ??= chosen;
                continue;
            }
            return chosen;
        }
        if (firstStale)
            return firstStale;
        throw new ConnectionFileDiscoveryError(unusable ? "CONNECTION_FILE_UNUSABLE" : "CONNECTION_FILE_NOT_FOUND", tried);
    };
    if (timeoutMs === undefined)
        return find();
    let timer;
    try {
        const deadline = new Promise((_, reject) => {
            timer = setTimeout(() => {
                reject(new ConnectionFileDiscoveryError("CONNECTION_FILE_UNUSABLE", [
                    ...tried, { path: pending ?? options.explicitPath ?? "", reason: "discovery timed out" },
                ]));
                controller.abort();
            }, timeoutMs);
        });
        return await Promise.race([find(), deadline]);
    }
    finally {
        clearTimeout(timer);
    }
}
//# sourceMappingURL=connection-file-discovery.js.map