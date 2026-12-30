import { astReplaceRow, astSearchRow } from "./ast.ts";
import { callgraphRow } from "./callgraph.ts";
import { conflictsRow } from "./conflicts.ts";
import { editRow, readRow, writeRow } from "./files.ts";
import { inspectRow } from "./inspect.ts";
import { outlineRow, zoomRow } from "./reading.ts";
import { safetyRow } from "./safety.ts";
import { searchRow } from "./search.ts";
import { shellRow } from "./shell.ts";
import type { Row } from "./shared.ts";
import { displayDetails } from "./shared.ts";

const rows = new Map<string, Row>([
  ["bash", shellRow], ["read", readRow], ["write", writeRow], ["edit", editRow],
  ["outline", outlineRow], ["zoom", zoomRow], ["search", searchRow], ["inspect", inspectRow],
  ["ast_replace", astReplaceRow], ["ast_search", astSearchRow], ["callgraph", callgraphRow],
  ["conflicts", conflictsRow], ["safety", safetyRow],
]);

export function toolRow(name: string): Row | undefined {
  const row = rows.get(name);
  const render = row?.renderResult;
  if (!render) return row;
  return { ...row, renderResult: (result, ...args) => render({ ...result, details: displayDetails(result.details) }, ...args) };
}
