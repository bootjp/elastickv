import hashlib
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
INSTALLER = ROOT / "scripts/install-leiningen.sh"


class LeiningenInstallerTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.temporary = Path(directory.name)
        self.marker = self.temporary / "executed"
        self.payload = self.temporary / "launcher-payload"
        self.payload.write_text(f"#!/bin/sh\ntouch '{self.marker}'\n")
        self.jar_payload = self.temporary / "jar-payload"
        self.jar_payload.write_bytes(b"fixture standalone jar\n")
        self.target = self.temporary / "lein"
        self.target.write_text("existing launcher\n")
        self.requests = self.temporary / "requests"
        self.cache = self.temporary / "cache"
        self.jar = self.cache / "self-installs/leiningen-2.13.1-standalone.jar"
        curl = self.temporary / "curl"
        curl.write_text(
            f"#!{sys.executable}\n"
            "import os, shutil, sys\n"
            "args = sys.argv[1:]\n"
            "flag = '-o' if '-o' in args else '--output'\n"
            "output = args[args.index(flag) + 1]\n"
            "url = next(arg for arg in args if arg.startswith('https://'))\n"
            "with open(os.environ['TEST_LEIN_REQUESTS'], 'a') as log:\n"
            "    log.write(url + '\\n')\n"
            "source = 'TEST_LEIN_PAYLOAD' if url.endswith('/bin/lein') else 'TEST_LEIN_JAR'\n"
            "shutil.copyfile(os.environ[source], output)\n"
        )
        curl.chmod(0o700)
        self.environment = dict(os.environ)
        self.environment.update(
            PATH=str(self.temporary) + os.pathsep + os.environ["PATH"],
            LEIN_HOME=str(self.cache),
            TEST_LEIN_PAYLOAD=str(self.payload),
            TEST_LEIN_JAR=str(self.jar_payload),
            TEST_LEIN_REQUESTS=str(self.requests),
        )

    def installer_for_fixture(self, trust_jar=False):
        source = INSTALLER.read_text()
        pins = {
            "launcher_sha256": (self.payload, "ebe1a55e545ef48d83c465d5f4989f8765a7d57c901e8b7b939b33892256fb81"),
        }
        if trust_jar:
            pins["jar_sha256"] = (self.jar_payload, "2e4c36cbaef717d0fa589a1f95e4c526a1cb6c35b48dc92e6dbb30d6f8595b5c")
        # Only the isolated copy trusts fixture bytes; production pins stay fixed.
        for name, (payload, expected) in pins.items():
            original = f"{name}={expected}"
            self.assertEqual(1, source.count(original))
            source = source.replace(original, f"{name}={hashlib.sha256(payload.read_bytes()).hexdigest()}")
        installer = self.temporary / "install.sh"
        installer.write_text(source)
        return installer

    def run_installer(self, installer=INSTALLER):
        return subprocess.run(
            ["bash", str(installer), str(self.target)],
            env=self.environment,
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )

    def test_rejects_changed_launcher_before_replacing_or_running(self):
        result = self.run_installer()
        self.assertNotEqual(0, result.returncode)
        self.assertIn("FAILED", result.stdout)
        self.assertFalse(self.marker.exists())
        self.assertEqual("existing launcher\n", self.target.read_text())
        self.assertEqual(1, len(self.requests.read_text().splitlines()))
        self.assertFalse(self.jar.exists())

    def test_rejects_corrupt_jar_without_replacing_launcher_or_cache(self):
        installer = self.installer_for_fixture()
        for cached in (False, True):
            with self.subTest(cached=cached):
                if cached:
                    self.jar.parent.mkdir(parents=True, exist_ok=True)
                    self.jar.write_bytes(b"old corrupt cache")
                result = self.run_installer(installer)
                self.assertNotEqual(0, result.returncode)
                self.assertIn("FAILED", result.stdout)
                self.assertFalse(self.marker.exists())
                self.assertEqual("existing launcher\n", self.target.read_text())
                if cached:
                    self.assertEqual(b"old corrupt cache", self.jar.read_bytes())
                else:
                    self.assertFalse(self.jar.exists())

    def test_verified_jar_cache_is_reused_and_corrupt_cache_is_repaired(self):
        installer = self.installer_for_fixture(trust_jar=True)
        for jar_downloads in (1, 1, 2):
            if jar_downloads == 2:
                self.jar.write_bytes(b"corrupted after install")
            result = self.run_installer(installer)
            self.assertEqual(0, result.returncode, result.stdout + result.stderr)
            self.assertEqual(self.payload.read_bytes(), self.target.read_bytes())
            self.assertEqual(self.jar_payload.read_bytes(), self.jar.read_bytes())
            self.assertFalse(self.marker.exists())
            urls = self.requests.read_text().splitlines()
            self.assertEqual(jar_downloads, sum(url.endswith(".jar") for url in urls))
            self.assertTrue(all(
                url == "https://raw.githubusercontent.com/technomancy/leiningen/5590616f8b53e4cda4e9006012f373e5956df43f/bin/lein"
                or url == "https://github.com/technomancy/leiningen/releases/download/2.13.1/leiningen-2.13.1-standalone.jar"
                for url in urls
            ))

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
