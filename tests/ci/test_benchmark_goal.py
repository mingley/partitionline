"""Check complete workload accounting and independent client and broker ratios."""
import json
from pathlib import Path
import runpy
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parents[2]
CLI = ROOT / "scripts/benchmark-goal.py"
GOAL = runpy.run_path(str(CLI))


class BenchmarkGoal(unittest.TestCase):
    def setUp(self):
        self.study = json.loads((ROOT / GOAL["CURRENT"] / "summary.json").read_text())

    def test_cli_separates_reader_and_server_and_keeps_uncertainty(self):
        report = json.loads(subprocess.check_output([sys.executable, "-B", CLI, "--json"]))
        self.assertFalse(report["performance_claims_valid"])
        for side, passing in (("client", 2), ("broker", 0)):
            rows = report[side]["rows"]
            self.assertEqual(len(rows), 16)
            self.assertEqual(sum(r["throughput"]["lower95_at_target"] for r in rows), passing)
            self.assertTrue(all(r["scan_p99"]["lower95_at_target"] is None for r in rows))
        paced = report["client"]["scheduled"]["against_fastest"]
        self.assertEqual(paced["p50"]["external_peer"], "librdkafka")
        self.assertTrue(paced["p99"]["point_at_target"])
        self.assertFalse(paced["p99"]["lower95_at_target"])

    def test_original_studies_remain_addressable(self):
        original = GOAL["report"]("original")
        self.assertEqual(len(original["broker"]["rows"]), 3)
        self.assertTrue(all(r["scans_per_peer"] == 32 for r in original["client"]["rows"]))

    def test_duplicate_fixed_reader_workload_cannot_replace_a_gap(self):
        rows = self.study["brokers"]
        rows[-1] = rows[0]
        with self.assertRaisesRegex(ValueError, "duplicate"):
            GOAL["scan_rows"](self.study, 24, fixed_reader=True)

    def test_incomplete_pairs_are_rejected(self):
        self.study["primary"][0]["ratios"]["java"]["throughput"]["verified_pairs"] -= 1
        with self.assertRaisesRegex(ValueError, "incomplete pairs"):
            GOAL["scan_rows"](self.study, 24)

    def test_scheduled_ratios_must_match_clocks(self):
        self.study["scheduled"]["latency_ns"]["candidate"]["p99"] *= 2
        with self.assertRaisesRegex(ValueError, "scheduled p99"):
            GOAL["scheduled_readers"](self.study["scheduled"])


if __name__ == "__main__":
    unittest.main()
