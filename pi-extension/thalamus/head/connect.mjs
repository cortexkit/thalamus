import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { constants } from "node:fs";
import { lstat, open } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { encode, failure, MAX_BYTES, within } from "../transport.mjs";

const exec = promisify(execFile);
const DISCOVERY_BYTES = 16_384;
const OPEN_DEADLINE_MS = 5_000;

export function discoveryPath(env = process.env) {
  return env.THALAMUS_HEAD_DISCOVERY_FILE
    ?? join(env.XDG_RUNTIME_DIR ?? join(homedir(), ".local", "share", "cortexkit"), "thalamus-pi-heads.json");
}

// Windows mode bits do not describe access. Require a protected discretionary
// access-control list owned by the current user, with no allow entry for another
// security identifier (including inherited entries).
async function ownerOnlyWindows(path) {
  const script = `$ErrorActionPreference = 'Stop'
$sid = [System.Security.Principal.WindowsIdentity]::GetCurrent().User
$acl = Get-Acl -LiteralPath $env:THALAMUS_HEAD_ACL_PATH
if ($acl.GetOwner([System.Security.Principal.SecurityIdentifier]).Value -ne $sid.Value -or -not $acl.AreAccessRulesProtected) { exit 1 }
$ownerAllowed = $false
foreach ($rule in $acl.GetAccessRules($true, $true, [System.Security.Principal.SecurityIdentifier])) {
  if ($rule.AccessControlType -eq 'Allow') {
    if ($rule.IdentityReference.Value -ne $sid.Value) { exit 1 }
    $ownerAllowed = $true
  }
}
if (-not $ownerAllowed) { exit 1 }`;
  await exec("powershell.exe", ["-NoProfile", "-NonInteractive", "-Command", script], {
    env: { ...process.env, THALAMUS_HEAD_ACL_PATH: path }, windowsHide: true, timeout: OPEN_DEADLINE_MS,
  });
}

// The module publishes {version: 1, origin, token} atomically and rotates the token
// on every boot. The server must bind that credential to the session opened with it;
// a same-user shell can read this file, so the token is not a process identity proof.
export async function readDiscovery(path, {
  platform = process.platform, uid = process.getuid?.(), checkWindowsAcl = ownerOnlyWindows,
} = {}) {
  const before = await lstat(path);
  if (!before.isFile() || before.isSymbolicLink()) throw failure("unsafe_discovery");
  const file = await open(path, constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0) | (constants.O_NONBLOCK ?? 0));
  try {
    const stat = await file.stat();
    if (!stat.isFile() || stat.dev !== before.dev || stat.ino !== before.ino) throw failure("unsafe_discovery");
    if (platform === "win32") await checkWindowsAcl(path);
    else if (uid === undefined || stat.uid !== uid || (stat.mode & 0o777) !== 0o600) throw failure("unsafe_discovery");
    const buffer = Buffer.alloc(DISCOVERY_BYTES + 1);
    let size = 0;
    while (size < buffer.length) {
      const { bytesRead } = await file.read(buffer, size, buffer.length - size, size);
      if (!bytesRead) break;
      size += bytesRead;
    }
    if (size > DISCOVERY_BYTES) throw failure("unsafe_discovery");
    const value = JSON.parse(buffer.subarray(0, size).toString("utf8"));
    const match = /^http:\/\/(127\.0\.0\.1|\[::1\]):([0-9]{1,5})\/?$/.exec(value?.origin ?? "");
    if (value?.version !== 1 || !match || Number(match[2]) < 1 || Number(match[2]) > 65535
        || typeof value.token !== "string" || !/^[\x21-\x7e]{1,4096}$/.test(value.token)) {
      throw failure("unsafe_discovery");
    }
    return { origin: new URL(value.origin).origin, token: value.token };
  } finally {
    await file.close();
  }
}

async function postOpen(credentials, payload, { fetchImpl, deadlineMs }) {
  const request = { ...payload, protocol_version: 4, request_id: randomUUID() };
  const body = encode(request);
  const controller = new AbortController();
  const deadline = performance.now() + deadlineMs;
  const timer = setTimeout(() => controller.abort(), deadlineMs);
  try {
    return await within((async () => {
      const response = await fetchImpl(credentials.origin + "/pi/open", {
        method: "POST", redirect: "error", signal: controller.signal,
        headers: { Authorization: `Bearer ${credentials.token}`, "Content-Type": "application/json", Accept: "application/json" }, body,
      });
      if (response.status !== 200) {
        await response.body?.cancel();
        throw failure("head_open_refused");
      }
      const reader = response.body?.getReader();
      if (!reader) throw failure("invalid_head_reply");
      const chunks = [];
      let size = 0;
      try {
        while (true) {
          const { done, value } = await reader.read();
          if (done) break;
          size += value.byteLength;
          if (size > MAX_BYTES) throw failure("invalid_head_reply");
          chunks.push(value);
        }
      } finally {
        await reader.cancel();
      }
      const reply = JSON.parse(Buffer.concat(chunks).toString("utf8"));
      if (reply?.protocol_version !== 4 || reply.request_id !== request.request_id || reply.accepted === false
          || typeof reply.lineage !== "string" || !reply.lineage
          || !Number.isSafeInteger(reply.first_ordinal) || reply.first_ordinal < 0) throw failure("invalid_head_reply");
      return reply;
    })(), deadline);
  } finally {
    clearTimeout(timer);
    controller.abort();
  }
}

// Connector interface: open(payload) -> the initial runner state; close() withdraws
// the connection. Credentials never leave this implementation. A connector is for
// one session only, with no arbitrary-route or caller-supplied-token escape hatch.
export function createHeadConnector({
  path = discoveryPath(), discover = readDiscovery, fetchImpl = fetch, deadlineMs = OPEN_DEADLINE_MS,
} = {}) {
  let session;
  let opening;
  let closed = false;
  return {
    open(payload) {
      if (closed) return Promise.reject(failure("closed"));
      let snapshot;
      try { snapshot = JSON.parse(encode(payload)); } catch (error) { return Promise.reject(error); }
      if (typeof snapshot?.session_id !== "string" || !snapshot.session_id
          || (session !== undefined && session !== snapshot.session_id)) return Promise.reject(failure("head_session_mismatch"));
      session = snapshot.session_id;
      opening ??= (async () => {
        const credentials = await discover(path);
        if (closed) throw failure("closed");
        const reply = await postOpen(credentials, snapshot, { fetchImpl, deadlineMs });
        if (closed) throw failure("closed");
        return reply;
      })();
      return opening;
    },
    close() { closed = true; },
  };
}
