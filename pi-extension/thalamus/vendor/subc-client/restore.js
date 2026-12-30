/** Channel-zero restore wire types. See the daemon's `restore-run/v1` capability. */
export const RESTORE_RUN_CAPABILITY = "restore-run/v1";
export function readRestoreStatusEvent(bytes) {
    const event = JSON.parse(new TextDecoder().decode(bytes));
    if (event?.kind !== "status" || !Array.isArray(event.status?.recent))
        return undefined;
    return event;
}
//# sourceMappingURL=restore.js.map