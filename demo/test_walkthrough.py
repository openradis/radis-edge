#!/usr/bin/env python3
"""Exercise the walkthrough's assertions with the real local demo binaries.

Build radis-edge + stampede in release mode first. This is a test of the
walkthrough, not another conformance suite. The negative control changes
only the first outgoing invalidation to name an empty group: a valid 204
must not let the walkthrough claim that the intended article changed.
"""

import os
from pathlib import Path
import resource
import shutil
import signal
import socket
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "demo" / "walkthrough.sh"
TARGET = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")).resolve()


class Walkthrough(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        for name in ("origin", "blast", "radis-edge"):
            if not os.access(TARGET / "release" / name, os.X_OK):
                raise RuntimeError("build first: cargo build --release --locked -p radis-edge -p stampede")
        cls.curl = shutil.which("curl")
        if not cls.curl:
            raise RuntimeError("curl is required")
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        if soft != resource.RLIM_INFINITY and soft < 4096:
            resource.setrlimit(resource.RLIMIT_NOFILE, (4096, hard))

    def setUp(self):
        # Never run the active tests against somebody else's listener.
        self.assert_ports_free()
        self.scratch = tempfile.TemporaryDirectory(prefix="radis-walkthrough-test-")
        self.addCleanup(self.scratch.cleanup)
        self.env = os.environ | {"CARGO_TARGET_DIR": str(TARGET)}

    def assert_ports_free(self):
        for port in (3000, 8080):
            with socket.socket() as sock:
                if sock.connect_ex(("127.0.0.1", port)) == 0:
                    self.fail(f"127.0.0.1:{port} is occupied; stop the local demo first")

    def run_walkthrough(self, **kwargs):
        process = subprocess.Popen(
            ["bash", str(SCRIPT)], cwd=ROOT, env=self.env,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
            start_new_session=True, **kwargs,
        )
        try:
            output, _ = process.communicate(timeout=90)
        except subprocess.TimeoutExpired:
            # Give the script's EXIT trap a chance to stop its own children.
            process.send_signal(signal.SIGTERM)
            try:
                output, _ = process.communicate(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                output, _ = process.communicate()
            self.fail(f"walkthrough timed out:\n{output}")
        return subprocess.CompletedProcess(process.args, process.returncode, output)

    def test_article_changes_and_owned_processes_stop(self):
        result = self.run_walkthrough()
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn("walkthrough: PASS", result.stdout)
        self.assert_ports_free()

    def test_204_for_the_wrong_group_does_not_pass(self):
        directory = Path(self.scratch.name)
        marker = directory / "first-invalidation"
        shim = directory / "curl"
        shim.write_text(
            "#!/usr/bin/env python3\n"
            "import os, sys\nfrom pathlib import Path\n"
            "args = sys.argv[1:]\n"
            f"marker = Path({str(marker)!r})\n"
            "for index, arg in enumerate(args):\n"
            "    if arg.startswith('Cache-Group-Invalidation:') and not marker.exists():\n"
            "        args[index] = 'Cache-Group-Invalidation: \"unrelated:never-stored\"'\n"
            "        marker.write_text('changed first invalidation only')\n"
            "        break\n"
            f"os.execv({self.curl!r}, ['curl', *args])\n"
        )
        shim.chmod(0o755)
        self.env["PATH"] = str(directory) + os.pathsep + self.env["PATH"]
        result = self.run_walkthrough()
        self.assertTrue(marker.exists(), result.stdout)
        self.assertIn("204 No Content", result.stdout)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("read after invalidation: expected new article body", result.stdout)
        self.assertNotIn("walkthrough: PASS", result.stdout)
        self.assert_ports_free()

    def test_occupied_ports_are_refused_without_stopping_the_listener(self):
        for port in (3000, 8080):
            with self.subTest(port=port), socket.socket() as listener:
                listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                listener.bind(("127.0.0.1", port))
                listener.listen()
                result = self.run_walkthrough()
                self.assertEqual(result.returncode, 2, result.stdout)
                self.assertIn(f"127.0.0.1:{port} is already in use", result.stdout)
                self.assertNotIn("Start the origin", result.stdout)
                with socket.socket() as probe:
                    self.assertEqual(probe.connect_ex(("127.0.0.1", port)), 0)
            self.assert_ports_free()

    def test_missing_release_binaries_fail_before_startup(self):
        self.env["CARGO_TARGET_DIR"] = self.scratch.name
        result = self.run_walkthrough()
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("missing release binary", result.stdout)
        self.assertIn("--locked", result.stdout)
        self.assert_ports_free()

    def test_low_descriptor_limit_fails_before_startup(self):
        def limit_descriptors():
            _, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
            resource.setrlimit(resource.RLIMIT_NOFILE, (1024, hard))

        result = self.run_walkthrough(preexec_fn=limit_descriptors)
        self.assertEqual(result.returncode, 2, result.stdout)
        self.assertIn("requires a file-descriptor limit", result.stdout)
        self.assert_ports_free()

    def test_failed_origin_startup_is_reported(self):
        target = Path(self.scratch.name)
        release = target / "release"
        release.mkdir()
        origin = release / "origin"
        origin.write_text("#!/bin/sh\nexit 17\n")
        origin.chmod(0o755)
        for name in ("blast", "radis-edge"):
            (release / name).symlink_to(TARGET / "release" / name)
        self.env["CARGO_TARGET_DIR"] = str(target)
        result = self.run_walkthrough()
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("origin exited before becoming ready", result.stdout)
        self.assert_ports_free()


if __name__ == "__main__":
    unittest.main(verbosity=2)
