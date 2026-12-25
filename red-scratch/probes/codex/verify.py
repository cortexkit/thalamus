#!/usr/bin/env python3
"""Value assertions over an all-scenarios capture, using the actual captured HTTP bytes."""
import json
from pathlib import Path
import sys
import unittest

CAPTURE = Path(sys.argv.pop(1))
SUMMARY = json.loads((CAPTURE / "summary.json").read_text())
CHECKS = SUMMARY["checks"]
HTTP = [json.loads(line) for line in (CAPTURE / "http.jsonl").read_text().splitlines()]
for entry in HTTP:
    entry["body"] = json.loads(entry["raw"])


def contains(entry, text):
    return text in entry["raw"]


def requests_for(text, path="/v1/responses"):
    return [entry for entry in HTTP if entry["path"] == path and any(
        part.get("text") == text for item in entry["body"].get("input", [])
        if item.get("role") == "user" for part in item.get("content", []))]


def rpc(label):
    return [json.loads(line)["message"] for line in (CAPTURE / (label + ".jsonl")).read_text().splitlines()]


class MeasuredCodex(unittest.TestCase):
    def test_version_and_transport(self):
        self.assertEqual(SUMMARY["version"], "codex-cli 0.144.0")
        self.assertGreater(len(HTTP), 25)
        for entry in HTTP:
            self.assertEqual(entry["method"], "POST")
            self.assertNotIn("Upgrade", entry["headers"])
            self.assertTrue(entry["path"].endswith(("/responses", "/compact")))
            if not entry["path"].endswith("/compact"):
                self.assertIs(entry["body"]["store"], False)
                self.assertIs(entry["body"]["stream"], True)
                for key in ("previous_response_id", "conversation"):
                    self.assertNotIn(key, entry["body"])
                self.assertNotIn("item_reference", [item["type"] for item in entry["body"]["input"]])

    def test_start_steer_interrupt_and_terminal_states(self):
        self.assertEqual(CHECKS["turn_start"]["result"]["turn"]["status"], "inProgress")
        self.assertEqual(CHECKS["turn_end"]["params"]["turn"]["status"], "completed")
        self.assertEqual(CHECKS["stale_steer"]["error"]["code"], -32600)
        self.assertEqual(CHECKS["steer"]["result"]["turnId"], CHECKS["held_start"]["result"]["turn"]["id"])
        self.assertEqual(CHECKS["interrupted_end"]["params"]["turn"]["status"], "interrupted")
        self.assertTrue(requests_for("STEER_SYNTHETIC_USER"))
        self.assertFalse(any(contains(e, "MUST_NOT_LAND") for e in HTTP))

    def test_full_history_reasoning_and_session_identity(self):
        resumed = requests_for("RESUMED_SYNTHETIC_USER")[0]
        self.assertTrue(contains(resumed, "FIRST_SYNTHETIC_USER"))
        self.assertTrue(contains(resumed, "STEER_SYNTHETIC_USER"))
        reasoning = next(item for item in resumed["body"]["input"] if item["type"] == "reasoning")
        self.assertEqual(reasoning["encrypted_content"], "SYNTHETIC_REASONING")
        self.assertIn("reasoning.encrypted_content", resumed["body"]["include"])
        tid = SUMMARY["thread_id"]
        self.assertEqual(resumed["headers"]["session-id"], tid)
        self.assertEqual(resumed["headers"]["thread-id"], tid)
        self.assertEqual(CHECKS["resume"]["result"]["thread"]["id"], tid)

    def test_client_ids_survive_transcript_reconstruction(self):
        sent = next(m for m in rpc("lifecycle") if m.get("method") == "turn/start")
        client_id = sent["params"]["clientUserMessageId"]
        items = [item for turn in CHECKS["read"]["result"]["thread"]["turns"] for item in turn["items"]]
        self.assertEqual(next(item for item in items if item.get("clientId") == client_id)["type"], "userMessage")
        live = next(m["params"]["item"] for m in rpc("lifecycle") if m.get("method") == "item/completed"
                    and m["params"]["item"].get("clientId") == client_id)
        read = next(item for item in items if item.get("clientId") == client_id)
        self.assertNotEqual(live["id"], read["id"])

    def test_rollout_only_migration_with_cwd_rebinding(self):
        moved = CHECKS["migration_resume"]["result"]["thread"]
        self.assertEqual(moved["id"], SUMMARY["thread_id"])
        self.assertIn("machine-b-codex-home", moved["path"])
        self.assertIn("machine-b-workspace", CHECKS["migration_resume"]["result"]["cwd"])
        self.assertNotIn("machine-b-workspace", moved["cwd"])
        self.assertIn("machine-b-workspace", requests_for("MIGRATED_SYNTHETIC_USER")[0]["raw"])
        self.assertEqual(CHECKS["migration_end"]["params"]["turn"]["status"], "completed")

    def test_module_mcp_tool_roundtrip_and_disabled_shell(self):
        calls = [json.loads(line) for line in (CAPTURE / "mcp-front.jsonl").read_text().splitlines()]
        call = next(m for m in calls if m["method"] == "tools/call")
        self.assertEqual(call["params"]["name"], "echo")
        self.assertEqual(call["params"]["arguments"], {"text": "synthetic"})
        request = requests_for("MCP_SYNTHETIC_USER")[-1]
        self.assertIn("MCP_ECHO:synthetic", request["raw"])
        self.assertNotIn("exec_command", [t.get("name") for t in request["body"]["tools"]])
        self.assertIn("apply_patch", [t.get("name") for t in request["body"]["tools"]])
        denied = requests_for("DISABLED_SHELL_SYNTHETIC_USER")[-1]
        self.assertIn("unsupported call: exec_command", denied["raw"])

    def test_ambient_isolation_negative_and_sealed_controls(self):
        ambient = requests_for("AMBIENT_SYNTHETIC_USER")[0]
        isolated = requests_for("ISOLATED_SYNTHETIC_USER")[0]
        sealed = requests_for("SEALED_SYNTHETIC_USER")[0]
        for marker in ("PROJECT_CONFIG_SENTINEL", "PROJECT_AGENTS_SENTINEL", "CODEX_HOME_AGENTS_SENTINEL",
                       "PROJECT_SKILL_SENTINEL"):
            self.assertIn(marker, ambient["raw"])
            self.assertNotIn(marker, sealed["raw"])
        self.assertIn("CODEX_HOME_AGENTS_SENTINEL", isolated["raw"])
        self.assertNotIn("PROJECT_AGENTS_SENTINEL", isolated["raw"])
        for entry in HTTP:
            self.assertNotIn("WRONG_HOME_CONFIG_SENTINEL", entry["raw"])
            self.assertNotIn("PROFILE_SENTINEL", entry["raw"])
        self.assertIs(CHECKS["skills_list"]["result"]["data"][0]["skills"][0]["enabled"], True)
        self.assertIs(CHECKS["sealed_skills"]["result"]["data"][0]["skills"][0]["enabled"], False)
        self.assertTrue((CAPTURE / "ambient-mcp.jsonl").exists())
        for label in ("isolated", "sealed"):
            self.assertFalse(any(m.get("method") == "mcpServer/startupStatus/updated" for m in rpc(label)))

    def test_local_manual_and_auto_compaction(self):
        manual = [e for e in HTTP if '"trigger":"manual"' in e["headers"].get("x-codex-turn-metadata", "")
                  and e["body"].get("tools") == []]
        self.assertTrue(manual)
        self.assertIn("CONTEXT CHECKPOINT COMPACTION", manual[0]["raw"])
        auto = [e for e in HTTP if '"trigger":"auto"' in e["headers"].get("x-codex-turn-metadata", "")]
        self.assertEqual(len(auto), 1)
        self.assertIn("CONTEXT CHECKPOINT COMPACTION", auto[0]["raw"])
        self.assertEqual(CHECKS["compact_end"]["params"]["turn"]["status"], "completed")

    def test_remote_v2_compaction_rejects_plain_reply_then_accepts_opaque(self):
        bad = CHECKS["remote_bad_compact_end"]["params"]["turn"]
        self.assertEqual(bad["status"], "failed")
        self.assertIn("exactly one compaction output item", bad["error"]["message"])
        self.assertEqual(CHECKS["remote_compact_end"]["params"]["turn"]["status"], "completed")
        after = requests_for("REMOTE_COMPACT_SECOND")[0]
        self.assertIn("SYNTHETIC_COMPACT_V2", after["raw"])
        self.assertEqual(CHECKS["remote_v1_compact_end"]["params"]["turn"]["status"], "completed")
        self.assertEqual(len([e for e in HTTP if e["path"] == "/v1/responses/compact"]), 1)
        self.assertIn("SYNTHETIC_COMPACT", requests_for("REMOTE_V1_SECOND")[0]["raw"])

    def test_approval_and_exec_noninteractive_denial(self):
        self.assertEqual(CHECKS["approval_request"]["method"], "item/commandExecution/requestApproval")
        self.assertIn("rejected by user", requests_for("APPROVAL_SYNTHETIC_USER")[-1]["raw"])
        self.assertIn("approval policy is Never", requests_for("EXEC_APPROVAL_SYNTHETIC_USER")[-1]["raw"])
        self.assertEqual(CHECKS["exec_approval_exit"], 0)
        isolated = requests_for("EXEC_ISOLATION_SYNTHETIC_USER")[0]
        self.assertNotIn("IGNORED_USER_CONFIG_SENTINEL", isolated["raw"])
        self.assertIn("EXPLICIT_EXEC_CONFIG", isolated["raw"])
        self.assertEqual(CHECKS["exec_isolation_exit"], 0)

    def test_wire_gateway_replaces_input_and_owns_upstream_auth(self):
        inbound = requests_for("GATEWAY_SECOND_USER", "/gateway/v1/responses")[0]
        served = requests_for("GATEWAY_SECOND_USER", "/v1/upstream/responses")[0]
        self.assertIn("GATEWAY_FIRST_USER", inbound["raw"])
        self.assertIn("SYNTHETIC_REASONING", inbound["raw"])
        self.assertNotIn("GATEWAY_FIRST_USER", served["raw"])
        self.assertEqual(len(served["body"]["input"]), 2)
        self.assertIn("GATEWAY_REPLACED_HISTORY", served["raw"])
        self.assertEqual(inbound["headers"]["authorization"], "Bearer dummy-probe-key-not-a-credential")
        self.assertEqual(served["headers"]["Authorization"], "Bearer synthetic-upstream-key")
        self.assertEqual(CHECKS["gateway_end"]["params"]["turn"]["status"], "completed")

    def test_exec_mcp_surfaces_and_cleanup(self):
        self.assertEqual(CHECKS["exec_exit"], 0)
        lines = [json.loads(l) for l in (CAPTURE / "exec.jsonl").read_text().splitlines()]
        self.assertEqual(lines[-1]["type"], "turn.completed")
        self.assertEqual([t["name"] for t in CHECKS["mcp_tools"]["result"]["tools"]], ["codex", "codex-reply"])
        self.assertIs(SUMMARY["cleanup"]["all_children_reaped"], True)
        self.assertEqual(SUMMARY["cleanup"]["remaining_process_groups"], [])


if __name__ == "__main__":
    print("Python " + sys.version.split()[0], flush=True)
    unittest.main(verbosity=2)
