#!/usr/bin/env python3
"""Check that test failures stop the real release gate before later stages."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]
EXAMPLES = ["--example", "verifiable_producer", "--example", "verifiable_consumer"]
GATE_COMMANDS = [
    ["fmt", "--all", "--", "--check"],
    ["clippy", "--locked", "--all-targets", "--all-features", "--", "-D", "warnings"],
    ["build", "--locked", *EXAMPLES],
    ["test", "--locked", "--all-targets"],
    ["build", "--locked", "--all-features", *EXAMPLES],
    ["test", "--locked", "--all-targets", "--all-features"],
]


class PublishReadyTests(unittest.TestCase):
    def run_gate(self, failed_test):
        with tempfile.TemporaryDirectory(prefix="partitionline-release-gate-") as directory:
            root = Path(directory)
            scripts = root / "scripts"
            scripts.mkdir()
            shutil.copy2(ROOT / "scripts/ci-publish-ready.sh", scripts)
            (scripts / "rehearse-partial-release.sh").write_text("exit 0\n")
            # Stop the successful-test control at the next real stage. No
            # registry, credentials, build, package or publication is involved.
            (scripts / "ci-deny.sh").write_text("exit 77\n")
            commands = root / "commands"
            binary = root / "bin"
            binary.mkdir()
            cargo = binary / "cargo"
            cargo.write_text(
                "#!/usr/bin/env python3\n"
                "import json, os, sys\n"
                "with open(os.environ['PL_GATE_COMMANDS'], 'a') as log:\n"
                "    log.write(json.dumps(sys.argv[1:]) + '\\n')\n"
                "if sys.argv[1] in ('test', 'build'):\n"
                "    cell = 'all' if '--all-features' in sys.argv else 'default'\n"
                "    if sys.argv[1] == 'build': cell += '-build'\n"
                "    if cell == os.environ['PL_GATE_FAILED_TEST']:\n"
                "        sys.exit(23)\n"
            )
            cargo.chmod(0o755)
            env = os.environ.copy()
            env.update(
                PATH=str(binary) + os.pathsep + env.get("PATH", ""),
                PL_GATE_COMMANDS=str(commands),
                PL_GATE_FAILED_TEST=failed_test,
            )
            result = subprocess.run(
                ["bash", str(scripts / "ci-publish-ready.sh")],
                env=env,
                capture_output=True,
                text=True,
                timeout=10,
            )
            calls = [json.loads(line) for line in commands.read_text().splitlines()]
            return result, calls

    def test_default_failure_stops_before_other_tests_or_publication(self):
        for failure, stop in [("default-build", 3), ("default", 4)]:
            with self.subTest(failure=failure):
                result, calls = self.run_gate(failure)
                self.assertEqual(result.returncode, 23, result.stdout + result.stderr)
                self.assertEqual(calls, GATE_COMMANDS[:stop])

    def test_all_feature_failure_stops_before_packaging_or_publication(self):
        for failure, stop in [("all-build", 5), ("all", 6)]:
            with self.subTest(failure=failure):
                result, calls = self.run_gate(failure)
                self.assertEqual(result.returncode, 23, result.stdout + result.stderr)
                self.assertEqual(calls, GATE_COMMANDS[:stop])

    def test_both_suites_pass_before_next_stage(self):
        result, calls = self.run_gate("none")
        self.assertEqual(result.returncode, 77, result.stdout + result.stderr)
        self.assertEqual(calls, GATE_COMMANDS)


if __name__ == "__main__":
    unittest.main()
