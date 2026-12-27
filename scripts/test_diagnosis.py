"""Regression checks for the diagnosis runner. No network or ring required."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from clock_trace import counts
from diagnose import Case, HIGH, STORAGE, seed, select
from diagnosis_report import audit, clock_cost, intervals, metrics, read, summarize


class DiagnosisTests(unittest.TestCase):
    def test_phase_selection(self):
        self.assertEqual(intervals(Case("hot", "clock", HIGH)), [[1, 2, 3]])
        self.assertEqual(intervals(Case("storage", "cold", STORAGE)), [[1], [3, 4]])
        self.assertEqual(intervals(Case("rate", "steps", (1, 1, 2, 3))), [[1], [2], [3]])
        self.assertNotIn("before", select("core", False)[0].modes)
        self.assertIn("before", select("core", True)[0].modes)

    def test_feedback_comparison_matches_the_workloads(self):
        from admission import SWEEP
        sweep, limited = select("feedback", False)
        self.assertEqual(sweep.case.loads, SWEEP)
        self.assertEqual(intervals(sweep.case), [[1], [2], [3], [4, 5]])
        self.assertEqual(intervals(limited.case), [[1, 2, 3]])
        self.assertEqual((sweep.limit, limited.limit), (0, 4))
        self.assertEqual(seed(sweep.case, 1), 242)
        self.assertEqual(limited.modes, sweep.modes)
        self.assertTrue({"redis", "lmdb", "feedback-receive"} <= set(sweep.modes))

    def test_goodput_uses_selected_time_and_cpu_uses_all_replies(self):
        run = dict(completed=250, server_cpu_us=1000, thread_cpu_us=700,
                   hit_completions=200, hit_service_us=None, resident_before=100, resident_after=100)
        phase = dict(ms=500, offered=100, sent=79, hits=65, misses=5, useful_bytes=65*4096,
                     limited=20, unsent=1, timeouts=10, late=9, p99_us=555, lag_p99_us=5)
        phases = [phase, phase, phase | dict(hits=50, timeouts=25, useful_bytes=50*4096)]
        r = metrics(run, phases)
        self.assertEqual(r["goodput"], 195 / 1.5)
        self.assertEqual(r["limited_pct"], 20)
        self.assertEqual(r["unsent"], 3)
        self.assertEqual(r["cpu_us_per_reply"], 4)
        self.assertEqual(r["worker_us_per_reply"], 1.2)
        self.assertIsNone(r["mean_hit_us"])
        self.assertIsNone(r["clock_reads_per_reply"])

    def test_run_median_and_range(self):
        rows = [dict(case="test", mode="buffer", rep=i, load=1, unsent=i, goodput=x,
                     cpu_us_per_reply=None) for i, x in enumerate([1, 8, 3])]
        r, = summarize(rows)
        self.assertEqual((r["low"], r["goodput"], r["high"], r["max_unsent"]), (1, 3, 8, 2))
        self.assertIsNone(r["cpu_us_per_reply"])

    def test_one_clock_observation_per_repetition(self):
        rows = [dict(readers=2, rep=rep, thread=i, reads=10, empty_ns=10, instant_ns=t)
                for rep, pair in enumerate([(90, 110), (40, 60), (30, 130)])
                for i, t in enumerate(pair)]
        result, = clock_cost(rows)
        self.assertEqual((result["min_ns"], result["median_ns"], result["max_ns"]), (4, 7, 9))
        with self.assertRaises(ValueError):
            clock_cost(rows[:-1])

    def test_trace_ignores_process_cpu_clock_and_resumed_calls(self):
        sample = ("clock_gettime(CLOCK_PROCESS_CPUTIME_ID, ...) = 0\n"
                  "clock_gettime(CLOCK_MONOTONIC, ... <unfinished ...>\n"
                  "<... clock_gettime resumed>) = 0\n"
                  "clock_gettime(CLOCK_REALTIME, ...) = 0\ngettimeofday(...) = 0\ntime(...) = 1")
        self.assertEqual(counts(sample), dict(monotonic=1, realtime=1, gettimeofday=1, time=1))

    def test_archive_detects_changed_arguments(self):
        path = Path(__file__).resolve().parents[1] / "results/diagnosis/clock"
        info = json.loads((path/"environment.json").read_text())
        info["arguments"]["splice"] = "--transfer buffer"
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root/"environment.json").write_text(json.dumps(info))
            with self.assertRaisesRegex(ValueError, "arguments"):
                audit(root)
            (root/"example.csv").write_text("rate,mode\n1e-06,worker-read\n")
            self.assertEqual(read(root/"example.csv"), [dict(rate=1e-6, mode="worker-read")])


if __name__ == "__main__":
    unittest.main()
