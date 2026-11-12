"""The holder self-spawn exception must not excuse daemon executable paths."""

import tempfile
import unittest
from pathlib import Path

from probes import ckdev_test_names


SELF_SPAWN = """fn standin() {
    let spec = crate::holder::LaunchSpec {
        host_id: "standin".into(),
        program: std::env::current_exe().unwrap(),
        ..Default::default()
    };
}
"""


class HolderSelfSpawnControls(unittest.TestCase):
    def scan(self, source, relative="crates/sample/src/standin.rs"):
        with tempfile.TemporaryDirectory(prefix="ckdev-holder-control-") as directory:
            root = Path(directory)
            path = root / relative
            path.parent.mkdir(parents=True)
            path.write_text(source)
            checked, violations = ckdev_test_names.scan_tree(root)
            self.assertEqual(checked, 1)
            return [(line, reason) for _, line, reason in violations]

    def test_source_holder_current_exe_self_spawn_is_allowed(self):
        self.assertEqual(self.scan(SELF_SPAWN), [])

    def test_source_daemon_config_current_exe_is_refused(self):
        violations = self.scan(
            "fn start() { let config = DaemonConfig {\n"
            "    program: std::env::current_exe().unwrap(),\n"
            "}; }\n"
        )
        self.assertEqual(len(violations), 1)
        self.assertEqual(violations[0][0], 2)
        self.assertIn("unpublished daemon program", violations[0][1])

    def test_source_start_daemon_current_exe_is_refused(self):
        violations = self.scan(
            "fn start() { start_real_daemon_running(0, None, std::env::current_exe().unwrap()); }"
        )
        self.assertEqual(len(violations), 1)
        self.assertIn("unpublished daemon program", violations[0][1])

    def test_integration_holder_current_exe_is_refused(self):
        for path in (
            "crates/sample/tests/standin.rs",
            "crates/sample/tests/support/src/standin.rs",
            "crates/thalamus-harness-module/tests/restart_survival_real.rs",
        ):
            with self.subTest(path=path):
                violations = self.scan(SELF_SPAWN, path)
                self.assertEqual(len(violations), 1)
                self.assertEqual(violations[0][0], 4)

    def test_source_holder_cargo_binary_is_refused(self):
        for binary, count in (
            ("CARGO_BIN_EXE_fixture", 1),
            ("CARGO_BIN_EXE_ck-thalamus-harness", 2),
        ):
            with self.subTest(binary=binary):
                source = SELF_SPAWN.replace(
                    "std::env::current_exe().unwrap()", f'env!("{binary}").into()'
                )
                violations = self.scan(source)
                self.assertEqual(len(violations), count)
                self.assertTrue(any("unpublished daemon program" in reason for _, reason in violations))

    def test_source_holder_target_or_aliased_binary_is_refused(self):
        for binding, expression in (
            ("", 'Path::new("target/debug/fixture").into()'),
            ('let bin = env!("CARGO_BIN_EXE_fixture");', "bin.into()"),
            ('let bin = Path::new("target/debug/fixture");', "bin.into()"),
            ("let bin = std::env::current_exe().unwrap();", "bin"),
        ):
            with self.subTest(expression=expression, binding=binding):
                source = SELF_SPAWN.replace("let spec", binding + " let spec").replace(
                    "program: std::env::current_exe().unwrap()", "program: " + expression
                )
                self.assertEqual(len(self.scan(source)), 1)

    def test_only_qualified_holder_struct_literals_are_excused(self):
        for name in ("LaunchSpec", "other::LaunchSpec", "holder::DaemonConfig"):
            with self.subTest(name=name):
                source = SELF_SPAWN.replace("crate::holder::LaunchSpec", name)
                self.assertEqual(len(self.scan(source)), 1)
        source = SELF_SPAWN.replace("crate::holder::LaunchSpec", "holder::LaunchSpec")
        self.assertEqual(self.scan(source), [])

    def test_comments_whitespace_and_nested_fields_preserve_literal_boundaries(self):
        source = SELF_SPAWN.replace(
            "crate::holder::LaunchSpec {",
            "crate::holder /* marker { */ :: LaunchSpec {",
        ).replace(
            "host_id:",
            'nested: (json!({"safe": ") }"}), [1, 2]), host_id:',
        ).replace("std::env::current_exe().unwrap()", "std :: env :: current_exe () . unwrap ()")
        self.assertEqual(self.scan(source), [])

    def test_nested_and_later_daemon_configs_are_not_holder_fields(self):
        config = "DaemonConfig { program: std::env::current_exe().unwrap() }"
        source = SELF_SPAWN.replace("..Default::default()", f"nested: {config}, ..Default::default()")
        source += f"fn start() {{ let config = {config}; }}"
        self.assertEqual(len(self.scan(source)), 2)

    def test_daemon_call_inside_holder_field_is_still_refused(self):
        source = SELF_SPAWN.replace(
            "..Default::default()",
            "nested: start_real_daemon_running(std::env::current_exe().unwrap()), ..Default::default()",
        )
        self.assertEqual(len(self.scan(source)), 1)

    def test_holder_spec_passed_to_daemon_is_still_refused(self):
        source = SELF_SPAWN.replace("    };", "    }; start_real_daemon_running(spec);")
        self.assertEqual(len(self.scan(source)), 1)

    def test_current_exe_with_a_different_filename_is_not_a_self_spawn(self):
        source = SELF_SPAWN.replace(
            "std::env::current_exe().unwrap()",
            'std::env::current_exe().unwrap().with_file_name("fixture")',
        )
        self.assertEqual(len(self.scan(source)), 1)

    def test_restart_survival_module_binary_still_requires_staging(self):
        path = "crates/thalamus-harness-module/tests/restart_survival_real.rs"
        staged = '''fn staged_module_exe() -> PathBuf {
    ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"))
}
fn start() {
    let module_exe = staged_module_exe();
    json!({"modules": {"test": {"program": module_exe}}});
}
'''
        self.assertEqual(self.scan(staged, path), [])
        unstaged = '''fn start() {
    let module_exe = env!("CARGO_BIN_EXE_ck-thalamus-harness");
    json!({"modules": {"test": {"program": module_exe}}});
}
'''
        self.assertEqual(len(self.scan(unstaged, path)), 2)


if __name__ == "__main__":
    unittest.main()
