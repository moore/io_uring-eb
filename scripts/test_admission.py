"""Portable analysis tests for the feedback experiment."""
import gzip
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest

from admission import (AUTO, FAIR, FOUR, Mode, check_counter_windows, check_feedback, check_probes,
                       check_retirement, definitions, suites, trial_seed)
from admission_report import aggregate, audit, intervals, measure, read_trials, recovery_ms
from admission_view import collect


class AdmissionTests(unittest.TestCase):
    def test_interrupted_sample_needs_eight_and_carry_lasts_one_busy_window(self):
        mode = SimpleNamespace(residence_audit=False)
        def window(stride, samples, *, carry=None, pressure=True, exits=100):
            return dict(exits=exits, limit=32, area_twice_us=0, pressure=pressure,
                        probe=dict(drains=5 if not pressure else 0, stride=stride,
                                   next_stride=0 if pressure else 4, carry_us=carry,
                                   use_sample=samples >= 8,
                                   sample=dict(count=samples, sum_us=100*samples), audit=None))
        windows = [window(1, 0, pressure=False), window(4, 8), window(0, 0, carry=100),
                   window(0, 0)]
        stats = dict(probe_starts=8, probe_exits=8, probe_us=800, admitted=400,
                     drains=5, audit_exits=0, audit_us=0)
        run = dict(stats=stats, control_windows=windows, clock_reads=16, residence_audit=False)
        check_probes(mode, run)
        windows[3]["probe"]["carry_us"] = 100
        with self.assertRaises(ValueError):
            check_probes(mode, run)
        windows[3]["probe"]["carry_us"] = None
        windows[2]["exits"] = 0
        with self.assertRaises(ValueError):
            check_probes(mode, run)
        windows[2]["probe"]["carry_us"] = None
        check_probes(mode, run)
        windows[1]["probe"]["sample"] = dict(count=7, sum_us=700)
        with self.assertRaises(ValueError):
            check_probes(mode, run)

    def test_retirement_trace_checks_rate_depth_drains_and_idle(self):
        mode = SimpleNamespace(predict=True, residence_audit=False, initial=32,
                               target=700, cap=128)
        stats = dict(admitted=10_001, drains=1, infeasible=0, audit_exits=0, audit_us=0,
                     dropped_dispatch=0, dropped_output=0, probe_starts=0, probe_exits=0)
        common = dict(pressure=False, limit=32, next_limit=32, audit_us=None, cohort_sum=None)
        first = dict(common, end_us=50_000, elapsed_us=50_000, exits=10_000, remaining=1,
                     depth_sum=320_000, area_twice_us=3_200_000, next_mean_us=160)
        last = dict(common, end_us=50_050, elapsed_us=50, exits=1, remaining=0,
                    depth_sum=1, area_twice_us=100, next_mean_us=50)
        ctrl = dict(cpu_us=0, samples=0, stalls=0, target_us=700, ceiling=128, initial=32,
                    limit=32, lowest=32, highest=32, windows=2, total_departures=10_001,
                    total_area_twice_us=3_200_100, increases=0, decreases=0, last_mean_us=50,
                    last_elapsed_us=50, last_departures=1)
        totals = dict(trace=[first, last], drains=1, interval_gets=10_000, count_windows=1,
                      count_exits=10_000, idle_refusals=0, depth_sum=320_001, max_exits=10_000,
                      limit_us=1_601_600, busy_us=50_050, audit_absolute_us=None, cohort_absolute_us=None)
        run = dict(controller=ctrl, retirement=totals, stats=stats, clock="retire",
                   predict_budget=True, control_windows=None, clock_reads=3, limit=32,
                   elapsed_us=None, queue_timed=False, service_timed=False, residence_audit=False)
        check_retirement(mode, run)
        for obj, key, bad in [(run,"clock_reads",4), (stats,"drains",2), (totals,"max_exits",10001),
                              (last,"elapsed_us",51), (first,"depth_sum",12345),
                              (first,"next_mean_us",5), (last,"remaining",1)]:
            old, obj[key] = obj[key], bad
            with self.assertRaises(ValueError, msg=key):
                check_retirement(mode, run)
            obj[key] = old
        mode.sample_audit = True
        run.update(sample_audit=True, clock_reads=80)
        stats.update(probe_starts=39, probe_exits=39)
        totals.update(shared_probe_reads=1, cohort_area_twice_us=3_600_100)
        first["cohort_sum"], last["cohort_sum"] = 360_000, 1
        check_retirement(mode, run)
        totals["cohort_area_twice_us"] += 1
        with self.assertRaisesRegex(ValueError, "grouped depth"):
            check_retirement(mode, run)
        totals["cohort_area_twice_us"] -= 1
        totals["idle_reset_us"] = 100_000
        with self.assertRaisesRegex(ValueError, "forecast lifetime"):
            check_retirement(mode, run)
        mode.idle_reset_us = 100_000
        check_retirement(mode, run)
        mode.midpoint = True
        totals.update(midpoint=True, release_area_twice_us=3_200_100)
        first.update(area_twice_us=3_400_000, next_mean_us=170)
        ctrl["total_area_twice_us"] = 3_400_100
        check_retirement(mode, run)
        totals["release_area_twice_us"] += 7
        with self.assertRaisesRegex(ValueError, "depth diagnostics"):
            check_retirement(mode, run)

    def test_counter_windows_require_coherent_boundaries_and_no_timed_gets(self):
        mode = Mode("admission", clock="admission", interval=100_000, target=700)
        stats = {k: None for k in ("queue_us", "max_queue_us", "hit_service_us", "residence_us",
                                   "completed_late")}
        stats.update(dropped_dispatch=0, dropped_output=0, infeasible=0, recv_ns=0,
                     fill_ns=0, output_ns=0, poll_ns=0, probe_ns=0, submit_ns=0)
        ctrl = dict(samples=2, windows=2, samples_per_window=1, sample_interval_us=100_000)
        a = dict(occupancy=[0, 20], elapsed_us=100_010, end_us=100_010, exits=500,
                 area_twice_us=2_000_200)
        b = dict(occupancy=[20, 10], elapsed_us=100_000, end_us=200_011, exits=1000,
                 area_twice_us=3_000_000)
        report = dict(stats=stats, clock="admission", clock_reads=0, queue_timed=False,
                      service_timed=False, elapsed_us=None, controller=ctrl, control_windows=[a, b])
        check_counter_windows(mode, report)
        for obj, k, value in ((report, "clock_reads", 1), (stats, "queue_us", 0),
                              (ctrl, "samples_per_window", 8), (ctrl, "sample_interval_us", 500),
                              (a, "area_twice_us", 0), (b, "occupancy", [10, 20]),
                              (b, "end_us", 200_012), (b, "exits", 5)):
            old, obj[k] = obj[k], value
            with self.assertRaises(ValueError, msg=k):
                check_counter_windows(mode, report)
            obj[k] = old

    def test_only_feedback_has_a_target(self):
        self.assertNotIn("--target-us", FOUR.args())
        self.assertNotIn("--control-trace", Mode("fixed").args())
        self.assertIn("--control-trace", AUTO.args())
        self.assertIn("--max-outstanding", AUTO.args())
        self.assertNotIn("--fair-share", AUTO.args())
        self.assertIn("--fair-share", FAIR.args())

    def test_validation_uses_paired_fresh_seeds(self):
        primary, = suites("sweep")
        verify, = suites("validation")
        self.assertEqual(primary.case.loads, verify.case.loads)
        self.assertEqual(intervals("verify"), intervals("sweep"))
        self.assertEqual(intervals("tight"), intervals("short"))
        self.assertEqual(trial_seed(primary.case,1),42)
        self.assertEqual(trial_seed(verify.case,1),142)
        self.assertTrue(all("fair" not in m for m in definitions("sweep")[0]["modes"]))
        self.assertTrue(any(m.get("fair") for m in definitions("validation")[0]["modes"]))

    def test_audit_replays_window_and_summary(self):
        window = dict(elapsed_us=4000, exits=100, area_twice_us=2*32*4000,
                      pressure=True, limit=32, next_limit=17)
        idle = dict(window, exits=0, area_twice_us=0, pressure=False, limit=17)
        stall = dict(idle, area_twice_us=40000, next_limit=11)
        summary = dict(lowest=11, highest=32, decreases=2, increases=0, stalls=1,
                       last_mean_us=None, last_elapsed_us=4000, last_departures=0, limit=11)
        check_feedback(AUTO, summary, [window, idle, stall])
        for bad in (dict(window, next_limit=16), dict(window, exits=200)):
            with self.assertRaises(ValueError):
                check_feedback(AUTO, summary, [bad, idle, stall])
        with self.assertRaises(ValueError):
            check_feedback(AUTO, dict(summary, decreases=1), [window, idle, stall])
        with self.assertRaises(ValueError):
            check_feedback(AUTO, summary, [window, idle, dict(stall, next_limit=1)])

    def test_exclude_warmup_and_combine_only_equal_loads(self):
        self.assertEqual(intervals("sweep"), [[1],[2],[3],[4,5]])
        self.assertEqual(intervals("steady"), [[1,2,3]])
        self.assertEqual(intervals("cold"), [[1],[3,4]])
        phase = dict(load=200, ms=500, offered=100, sent=80, hits=60, misses=4,
                     timeouts=16, late=8, limited=20, rejected=0, unsent=0,
                     stream_counts=[8]*8, p99_us=300, lag_p99_us=1)
        t = dict(phases=[phase | dict(start_ms=0),
                         phase | dict(start_ms=500,p99_us=500,stream_counts=[4,12]+[8]*6)],
                 server=dict(control_windows=[
                     dict(limit=10,elapsed_us=200000,end_us=200000,area_twice_us=4_000_000,
                          exits=2000,pressure=True),
                     dict(limit=20,elapsed_us=800000,end_us=1000000,area_twice_us=32_000_000,
                          exits=12000,pressure=False),
                     dict(limit=15,elapsed_us=200000,end_us=1200000,area_twice_us=0,
                          exits=0,pressure=False)]))
        result = measure(t,[0,1])
        self.assertEqual(result["goodput"], 128)
        self.assertEqual(result["weakest_stream_pct"], 75)
        self.assertEqual(result["p99_us"], 500)
        self.assertEqual(result["mean_limit"], 18)
        self.assertEqual(result["estimate_us"], 18000000/14000)
        self.assertEqual(result["timeout_pct"], 16)
        self.assertEqual(result["late_pct"], 8)
        t["phases"][1]["load"] = 100
        with self.assertRaises(ValueError):
            measure(t,[0,1])

    def test_recovery_uses_first_two_healthy_bins_after_both_peak_phases(self):
        ps = [dict(start_ms=i*500, goodput=20000, p99_us=100) for i in range(8)]
        bins = [dict(start_ms=2900+i*100, ms=100, goodput=rate,p99_us=100)
                for i,rate in enumerate((20000,18000,19500,20000))]
        trial = dict(case="sweep",phases=ps,bins=bins)
        self.assertEqual(recovery_ms(trial),300)
        rates = [dict(case="sweep",rep=i,goodput=g,unsent=0,recovery_ms=r)
                 for i,(g,r) in enumerate([(1,200),(2,400),(9,None)])]
        row, = aggregate(rates,"case")
        self.assertEqual((row["goodput"],row["low"],row["high"]), (2,1,9))
        self.assertEqual((row["recovery_ms"],row["recoveries"]), (300,2))

    def test_archived_run_rejects_duplicate_and_missing_trials(self):
        original = Path(__file__).resolve().parents[1]/"results/admission/short"
        row = next(read_trials(original))
        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            (directory/"environment.json").write_bytes((original/"environment.json").read_bytes())
            archive = directory/"trials.jsonl.gz"
            for n, message in ((1,"missing"),(2,"duplicate")):
                with gzip.open(archive,"wt") as f:
                    f.write((json.dumps(row)+"\n")*n)
                with self.assertRaisesRegex(ValueError,message):
                    list(audit(directory))

    def test_offline_view_keeps_deadline_and_actual_timing_separate(self):
        original = Path(__file__).resolve().parents[1]/"results/admission/edges"
        with TemporaryDirectory() as tmp:
            (Path(tmp)/"edges").symlink_to(original, target_is_directory=True)
            tight, light = collect(Path(tmp), None)
            self.assertEqual((tight["deadline"], light["deadline"]), (500, 2000))
            self.assertEqual(len(tight["paths"]["splice"]), 3*4)
            timed, = light["paths"]["batch"]
            self.assertEqual((timed[0],timed[2],timed[12]), (20000,3,700))
            self.assertIn("--clock precise",timed[13])
            estimate, observed, queue, cpu = timed[14]
            self.assertTrue(all(v>0 for v in (estimate, observed, queue, cpu)))


if __name__ == "__main__":
    unittest.main()
