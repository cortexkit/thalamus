"""Startup checks for the OpenCode probe without a real host or server."""
from contextlib import ExitStack
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import probe
import process_guard
from process_guard import ProcessGroupManager


class ProbeTests(unittest.TestCase):
    def test_startup_reaches_mock_server_without_relocking_private_directory(self):
        class MockServerReached(Exception):
            pass

        with tempfile.TemporaryDirectory() as folder, ExitStack() as stack:
            def private_manager(name):
                return stack.enter_context(ProcessGroupManager(name, private_dir=Path(folder) / "private"))

            with (patch.object(process_guard, "ProcessGroupManager", side_effect=private_manager),
                  patch.object(probe.shutil, "which", return_value="/example/opencode"),
                  patch.object(probe.subprocess, "check_output", return_value="stub version"),
                  patch.object(probe, "listener_9999", return_value=None),
                  patch.object(probe, "ThreadingHTTPServer", side_effect=MockServerReached)):
                with self.assertRaises(MockServerReached):
                    probe.run()
