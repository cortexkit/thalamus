import { closeSync, constants, fstatSync, readSync, type Stats } from "node:fs";
import { failure } from "./transport.ts";
import type { BridgeSettings } from "./transport.ts";

// The token is a short opaque bearer; anything longer is a launcher fault, not a token.
export const MAX_TOKEN_BYTES = 4_096;
const BRIDGE_PREFIX = "THALAMUS_BRIDGE_";

// What the launcher passed: the module's address and token, the Pi version it started,
// and, for a lifecycle-only launch, its generation and Pi's agent folder.
export type LaunchSettings = BridgeSettings & {
  version: string;
  lifecycle?: { generation: string; agentDir: string };
};

function validOrigin(origin: string | undefined) {
  const match = /^http:\/\/(127\.0\.0\.1|\[::1\]):([0-9]{1,5})\/?$/.exec(origin ?? "");
  if (!match || Number(match[2]) < 1 || Number(match[2]) > 65535) throw failure("invalid_launch_settings");
  return new URL(origin!).origin;
}

function validToken(token: unknown) {
  if (typeof token !== "string" || !token || !/^[\x21-\x7e]+$/.test(token)) throw failure("invalid_launch_settings");
  return token;
}

export function isTokenDescriptor(stat: Pick<Stats, "mode" | "isFIFO" | "isSocket" | "isFile">,
  platform: NodeJS.Platform = process.platform) {
  // Windows libuv sets the pipe's mode to the C runtime's _S_IFIFO (0o010000),
  // even though Node's Stats.isFIFO() always returns false on that platform.
  return stat.isFIFO() || stat.isSocket() || stat.isFile() ||
    (platform === "win32" && (stat.mode & constants.S_IFMT) === 0o010000);
}

// Reads the token from the inherited descriptor, stopping at the first LF or at end of file so a
// launcher that keeps its write end open cannot hang Pi's extension load. Only a pipe, a socket or
// a regular file is accepted: a terminal or device is never the launcher's token, and closing a
// descriptor Pi itself owns would break Pi.
export function readTokenFd(fd: number) {
  if (!isTokenDescriptor(fstatSync(fd))) throw failure("invalid_launch_settings");
  try {
    const buffer = Buffer.alloc(MAX_TOKEN_BYTES + 1);
    let size = 0;
    while (size <= MAX_TOKEN_BYTES) {
      const read = readSync(fd, buffer, size, buffer.length - size, null);
      if (read === 0) break;
      size += read;
      const newline = buffer.subarray(0, size).indexOf(0x0a);
      if (newline !== -1) {
        // Bytes after the terminating LF mean the launcher wrote something other than one token.
        if (newline !== size - 1) throw failure("invalid_launch_settings");
        size = newline;
        break;
      }
    }
    if (size > MAX_TOKEN_BYTES) throw failure("invalid_launch_settings");
    return buffer.subarray(0, size).toString("latin1");
  } finally {
    closeSync(fd);
  }
}

// Takes the launch settings once, at extension load, and removes every bridge variable from the
// process environment. Pi's shell tools inherit Pi's environment, so a variable left here would
// reach every command the model runs. The token never travels in the environment: the launcher
// passes it on an inherited descriptor named by THALAMUS_BRIDGE_TOKEN_FD, which is closed after
// reading so tool children cannot inherit it either.
export function takeLaunchSettings(env: NodeJS.ProcessEnv = process.env,
  { readFd = readTokenFd }: { readFd?: (fd: number) => unknown } = {}): { settings: LaunchSettings | undefined } {
  const origin = env.THALAMUS_BRIDGE_URL;
  const fdText = env.THALAMUS_BRIDGE_TOKEN_FD;
  const version = env.THALAMUS_PI_VERSION;
  const generation = env.THALAMUS_PI_LIFECYCLE_GENERATION;
  const agentDir = env.PI_CODING_AGENT_DIR;
  for (const key of Object.keys(env)) {
    if (key.startsWith(BRIDGE_PREFIX) || key.startsWith("THALAMUS_PI_")) delete env[key];
  }
  try {
    // Descriptors 0-2 are Pi's RPC stdio; reading or closing them would take Pi down.
    if (typeof fdText !== "string" || !/^[0-9]{1,9}$/.test(fdText) || Number(fdText) < 3) {
      throw failure("invalid_launch_settings");
    }
    const token = validToken(readFd(Number(fdText)));
    if (typeof version !== "string" || !version.trim()) throw failure("invalid_launch_settings");
    const settings: LaunchSettings = { origin: validOrigin(origin), token, version };
    if (generation !== undefined) {
      if (!/^[1-9][0-9]{0,19}$/.test(generation) || typeof agentDir !== "string" || !agentDir.startsWith("/")) {
        throw failure("invalid_launch_settings");
      }
      settings.lifecycle = { generation, agentDir };
    }
    return { settings };
  } catch {
    return { settings: undefined };
  }
}
