"""Protect the 2x diagnostic against missing comparisons and reversed latency ratios."""

import json
import math
from pathlib import Path
import runpy
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts/benchmark-goal.py"
GOAL = runpy.run_path(str(SCRIPT))


def summary(side):
    return json.loads((ROOT / GOAL[side] / "summary.json").read_text(encoding="utf-8"))


class GoalTests(unittest.TestCase):
    def test_default_cli_separates_fixed_readers_from_scheduled_latency(self):
        result = subprocess.run([sys.executable, "-B", str(SCRIPT), "--json"],
                                cwd=ROOT / "benchmarks", text=True, capture_output=True, check=True)
        report = json.loads(result.stdout)
        for side in ("client", "broker"):
            self.assertEqual(report[side]["study"], GOAL["CURRENT"])
            self.assertEqual({row["scans_per_peer"] for row in report[side]["rows"]}, {24})
        self.assertEqual({row["case"] for row in report["client"]["rows"]
                          if row["throughput"]["lower95_at_target"]}, {
            "apache/read_uncommitted/catchup-b64/256", "rf1/read_uncommitted/catchup-b64/8192",
        })
        self.assertEqual({row["throughput"]["external_peer"] for row in report["broker"]["rows"]},
                         {"apache"})
        latency = report["client"]["scheduled"]["against_fastest"]
        self.assertEqual(latency["p95"]["external_peer"], "java")
        self.assertEqual(latency["p95"]["minimum_lower95_peer"], "librdkafka")
        self.assertEqual(latency["p99"]["external_peer"], "java")

    def test_original_cli_separates_studies_from_qualification(self):
        result = subprocess.run([sys.executable, "-B", str(SCRIPT), "--study", "original", "--json"],
                                cwd=ROOT / "benchmarks", text=True, capture_output=True, check=True)
        report = json.loads(result.stdout)
        self.assertFalse(report["performance_claims_valid"])
        self.assertIn("matched-bulk-acks-all-6p-uncompressed", report["required_client_scenarios"])
        self.assertIn("fetch-req-standard-6p-zstd", report["required_client_scenarios"])
        rows = report["client"]["rows"]
        self.assertEqual(len(rows), 16)
        self.assertEqual(sum(r["throughput"]["point_at_target"] for r in rows), 1)
        self.assertFalse(any(r["throughput"]["lower95_at_target"] for r in rows))
        self.assertFalse(any(r["first_p50"]["point_at_target"] for r in rows))
        rate = next(r["throughput"] for r in rows if r["case"] == "rf1/read_committed/catchup-b64/8192")
        self.assertEqual(rate["external_peer"], "librdkafka")
        self.assertEqual(rate["minimum_lower95_peer"], "java")
        self.assertEqual(rate["peer_intervals95"], {
            "java": [1.7456022660356807, 2.6195930203077555],
            "librdkafka": [1.942702152471433, 2.467787868799191],
        })
        self.assertEqual(rate["minimum_lower95"], rate["peer_intervals95"]["java"][0])

    def test_text_names_the_peer_setting_the_lower_bound(self):
        result = subprocess.run([sys.executable, "-B", str(SCRIPT), "--study", "original"],
                                cwd=ROOT / "benchmarks",
                                text=True, capture_output=True, check=True)
        lines = result.stdout.splitlines()
        self.assertTrue(any(line.startswith("case ") and line.endswith("LB peer") for line in lines))
        row = next(line.split() for line in lines if line.startswith("rf1/read_committed/catchup-b64/8192 "))
        self.assertEqual(row[2:5], ["librdkafka", "2.179", "1.746"])
        self.assertEqual(row[-1], "java")
        first = next(line.split() for line in lines if line.startswith("first "))
        self.assertEqual((first[4], first[-1]), ("-", "-"))

    def test_each_metric_selects_its_own_peer(self):
        rows = GOAL["scan_rows"](summary("CLIENT"), 32)
        row = next(r for r in rows if r["case"] == "apache/read_committed/catchup-b1/256")
        self.assertEqual(row["throughput"]["external_peer"], "librdkafka")
        self.assertEqual(row["first_p50"]["external_peer"], "java")
        self.assertAlmostEqual(row["first_p50"]["speedup"], 3533800.5 / 3986999)
        self.assertAlmostEqual(row["first_p99"]["speedup"], 20702497 / 16947185)
        self.assertIsNone(row["scan_p99"]["lower95_at_target"])
        self.assertIsNone(row["scan_p99"]["minimum_lower95_peer"])
        self.assertIsNone(row["scan_p99"]["peer_intervals95"])

    def test_lower_bound_must_clear_target_for_every_peer(self):
        factors = {"a": 2, "b": 2.2}
        bounds = {"a": (2, 3), "b": (1.9999, 4)}
        metric = GOAL["comparison"](factors, bounds)
        self.assertTrue(metric["point_at_target"])
        self.assertFalse(metric["lower95_at_target"])
        self.assertEqual(metric["minimum_lower95_peer"], "b")
        bounds["b"] = (2, 4)
        self.assertTrue(GOAL["comparison"](factors, bounds)["lower95_at_target"])

    def test_broker_phases_and_missing_interval(self):
        rows = {r["case"]: r["throughput"] for r in GOAL["broker_rows"](summary("BROKER"))}
        self.assertTrue(rows["all"]["point_at_target"])
        self.assertFalse(rows["all"]["lower95_at_target"])
        self.assertFalse(rows["later"]["point_at_target"])
        self.assertIsNone(rows["first"]["lower95_at_target"])
        self.assertIsNone(rows["first"]["minimum_lower95_peer"])
        self.assertIsNone(rows["first"]["peer_intervals95"])
        self.assertEqual(rows["all"]["minimum_lower95_peer"], "apache")

    def test_missing_unverified_or_duplicate_results_are_not_dropped(self):
        for problem in ("duplicate", "missing", "failed", "peer", "pairs"):
            with self.subTest(problem=problem):
                data = summary("CLIENT")
                rows = data["primary"]
                if problem == "duplicate":
                    rows[-1] = rows[0]
                elif problem == "missing":
                    rows.pop()
                elif problem == "failed":
                    rows[0]["clients"]["candidate"]["verified"] -= 1
                elif problem == "peer":
                    del rows[0]["ratios"]["java"]
                else:
                    rows[0]["ratios"]["librdkafka"]["throughput"]["verified_pairs"] -= 1
                with self.assertRaises((KeyError, ValueError)):
                    GOAL["scan_rows"](data, 32)

    def test_incomplete_fixed_reader_and_scheduled_results_fail_closed(self):
        data = summary("CURRENT")
        data["brokers"][0]["throughput"]["verified_pairs"] -= 1
        with self.assertRaisesRegex(ValueError, "incomplete pairs"):
            GOAL["scan_rows"](data, 24, fixed_reader=True)
        data["scheduled"]["calls_per_reader"] -= 1
        with self.assertRaisesRegex(ValueError, "incomplete scheduled"):
            GOAL["scheduled_readers"](data["scheduled"])

    def test_bad_measurements_do_not_produce_a_ratio(self):
        for invalid in (0, -1, True, math.inf, math.nan):
            data = summary("BROKER")
            data["samples"]["later"]["candidate"]["scan_ms"][2] = invalid
            with self.assertRaises(ValueError):
                GOAL["broker_rows"](data)
        with self.assertRaises(ValueError):
            GOAL["comparison"]({"a": 2}, {"a": (2.1, 2.4)})
