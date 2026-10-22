export const HOST_COMPACTION_REFUSAL = Object.freeze({
  reason: "runner_view_unavailable",
  detail: "host_compaction_enabled",
});

export function hostCompactionRefusal(config) {
  if (config?.compaction?.auto !== false || config?.compaction?.prune === true) {
    return HOST_COMPACTION_REFUSAL;
  }
  return null;
}
