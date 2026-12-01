import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
INSTALLER = ROOT / "scripts/install-leiningen.sh"


class LeiningenInstallerTest(unittest.TestCase):
    def test_rejects_changed_launcher_before_replacing_or_running(self):
        with tempfile.TemporaryDirectory() as directory:
            temporary = Path(directory)
            marker = temporary / "executed"
            payload = temporary / "payload"
            payload.write_text(f"#!/bin/sh\ntouch '{marker}'\n")
            target = temporary / "lein"
            target.write_text("existing launcher\n")
            curl = temporary / "curl"
            curl.write_text(
                f"#!{sys.executable}\n"
                "import os, shutil, sys\n"
                "output = sys.argv[sys.argv.index('--output') + 1]\n"
                "shutil.copyfile(os.environ['TEST_LEIN_PAYLOAD'], output)\n"
            )
            curl.chmod(0o700)
            environment = dict(os.environ)
            environment["PATH"] = str(temporary) + os.pathsep + environment["PATH"]
            environment["TEST_LEIN_PAYLOAD"] = str(payload)
            result = subprocess.run(
                ["bash", str(INSTALLER), str(target)],
                env=environment,
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
            self.assertNotEqual(0, result.returncode)
            self.assertIn("FAILED", result.stdout)
            self.assertFalse(marker.exists())
            self.assertEqual("existing launcher\n", target.read_text())

    def test_all_jepsen_launchers_use_the_same_pinned_installer(self):
        for workflow in (
            "jepsen-test.yml",
            "jepsen-test-scheduled.yml",
            "jepsen-split-preflight.yml",
        ):
            with self.subTest(workflow=workflow):
                text = (ROOT / ".github/workflows" / workflow).read_text()
                self.assertIn("bash scripts/install-leiningen.sh", text)
                self.assertNotIn("leiningen/stable/bin/lein", text)


if __name__ == "__main__":
    unittest.main()
