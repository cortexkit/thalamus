// Puts a finished file in another one's place. opencode2-plugin/thalamus/own and
// pi-extension/thalamus/own hold the same copy of this file, because each app loads its
// plugin's folder as it is.
import { rename } from "node:fs/promises";

// The longest single wait below.
const LONGEST_MS = 640;

// On Windows this is refused while another process has the old file open, such as a virus
// scanner or a second window that replaces it at the same moment. That passes quickly.
export async function replaceFile(part: string, path: string, platform: NodeJS.Platform = process.platform, move = rename): Promise<void> {
  for (let wait = 10; ; wait *= 2) {
    try {
      return await move(part, path);
    } catch (error) {
      const { code = "" } = error as NodeJS.ErrnoException;
      if (platform !== "win32" || wait > LONGEST_MS || !["EPERM", "EACCES", "EBUSY"].includes(code)) throw error;
    }
    await new Promise((resolve) => setTimeout(resolve, wait));
  }
}
