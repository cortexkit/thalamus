import tempfile
import unittest
from pathlib import Path

from probes.runner_host_boundary import SOURCE, Source, scan


def hosts(text: str) -> set[str]:
    source = Source(text)
    source.walk(0, len(source.tokens), 1, Path("runner.rs"), Path("runner"))
    return {host for _, host in source.violations}


class RunnerHostBoundary(unittest.TestCase):
    def test_direct_and_qualified_paths(self):
        self.assertEqual(hosts("""
            use crate /* comment */ :: claude_code::Host as Adapter;
            fn run() { crate::pi_head::run(); }
        """), {"claude_code", "pi_head"})

    def test_grouped_and_nested_paths(self):
        self.assertEqual(hosts("""
            pub(crate) use crate::{runner, opencode2::{self, Config}, pi_hosted};
            mod work {
                use super::super::{claude_code as host};
                use super::opencode2::Protocol;
            }
        """), {"opencode2", "pi_hosted", "claude_code"})
        self.assertEqual(hosts("mod work { use super::opencode2::Protocol; }"), set())

    def test_root_aliases_cannot_hide_host_imports(self):
        self.assertEqual(hosts("mod work { use super::super as root; }"), {"root alias"})
        self.assertEqual(hosts("use crate::{self as root};"), {"root alias"})

    def test_macro_tokens_are_code_but_comments_and_strings_are_not(self):
        self.assertEqual(hosts('''
            /* an outer comment /* crate::opencode2 */ */
            /// crate::claude_code
            const TEXT: &str = r###"crate::pi_head::run();"###;
            macro_rules! invoke { () => {{ $crate::pi_hosted::run!() }}; }
        '''), {"pi_hosted"})

    def test_non_test_variants_are_checked(self):
        self.assertEqual(hosts("""
            #[cfg(test)]
            use crate::{pi_head, pi_hosted};
            #[cfg(all(unix, test))]
            mod test_code { use super::super::opencode2; }
            #[tokio::test]
            async fn fixture() { crate::pi_head::check(); }
            #[cfg(any(test, feature = "test-support"))]
            fn seam() { crate::claude_code::check(); }
            #[cfg(not(test))]
            use crate::opencode2;
        """), {"claude_code", "opencode2"})

    def test_only_the_dev_dependency_feature_counts_as_test_code(self):
        self.assertEqual(hosts("""
            #[cfg(any(test, feature = "test-seams"))]
            use crate::pi_head;
            #[cfg(feature = "test-seams")]
            mod seams { use super::super::opencode2; }
            #[cfg(any(feature = "test-seams", feature = "test-support"))]
            use crate::claude_code;
        """), {"claude_code"})

    def test_external_test_modules_are_excluded_by_cfg_not_their_names(self):
        with tempfile.TemporaryDirectory() as worktree:
            root = Path(worktree)
            runner = root / SOURCE / "runner"
            runner.mkdir(parents=True)
            (runner.parent / "runner.rs").write_text("""
                #[cfg(test)]
                #[path = "fixtures.rs"]
                mod fixtures;
                mod tests_but_shipped;
            """)
            (runner.parent / "fixtures.rs").write_text("use crate::pi_head;")
            (runner / "tests_but_shipped.rs").write_text("use super::super::pi_hosted;")
            errors, count = scan(root)
        self.assertEqual(count, 2)
        self.assertEqual(errors, [f"{SOURCE}/runner/tests_but_shipped.rs:1: runner uses host module pi_hosted"])

    def test_move_and_copy_have_no_host_exceptions(self):
        with tempfile.TemporaryDirectory() as worktree:
            root = Path(worktree)
            runner = root / SOURCE / "runner"
            runner.mkdir(parents=True)
            (runner.parent / "runner.rs").write_text("mod scenario_copy; mod reader; mod harness_move;")
            moves = runner / "harness_move"
            moves.mkdir()
            (runner / "harness_move.rs").write_text("mod app;")
            (moves / "app.rs").write_text("use crate::{claude_code, opencode2, pi_hosted};")
            (runner / "scenario_copy.rs").write_text("use crate::{opencode2, pi_head};")
            (runner / "reader.rs").write_text("use crate::opencode2;")
            errors, _ = scan(root)
        self.assertEqual(errors, [
            f"{SOURCE}/runner/harness_move/app.rs:1: runner uses host module claude_code",
            f"{SOURCE}/runner/harness_move/app.rs:1: runner uses host module opencode2",
            f"{SOURCE}/runner/harness_move/app.rs:1: runner uses host module pi_hosted",
            f"{SOURCE}/runner/reader.rs:1: runner uses host module opencode2",
            f"{SOURCE}/runner/scenario_copy.rs:1: runner uses host module opencode2",
            f"{SOURCE}/runner/scenario_copy.rs:1: runner uses host module pi_head",
        ])


if __name__ == "__main__":
    unittest.main()
