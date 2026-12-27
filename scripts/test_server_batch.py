"""Check the server batching design, count invariants and comparisons offline."""
from collections import Counter
from copy import deepcopy
from itertools import groupby, pairwise
import unittest

from adaptive_client import AUTO16, check_trace
from adaptive_report import control_means
from server_batch import STAGES, SUITES, WIDTHS, Server, check_grouping, clients, schedule, steady, trial
from server_batch_report import (budget_deltas, counters, depth_comparison, gain_shares, outcome_totals,
                                 paired, probe_results, replay_estimates, seconds)


class ServerBatchTests(unittest.TestCase):
    def test_grouped_depth_and_release_depth_use_the_same_reference(self):
        run = dict(case="burst", server="retire-check", rep=1, exits=800, samples=3,
                   sample_mean_us=100, estimate_us=75)
        d = depth_comparison(run, 2*800*105)
        self.assertEqual((d["release_error_pct"], d["cohort_error_pct"]), (-25, 5))
        self.assertEqual(d["midpoint_error_pct"], -10)
        run["estimate_us"] = 90
        live = depth_comparison(run, 2*800*105, 2*800*75, True)
        self.assertEqual(live, d)
        run.update(samples=0, sample_mean_us=None)
        self.assertIsNone(depth_comparison(run, 2*800*105)["cohort_error_pct"])

    def test_retry_comparison_varies_forecast_lifetime_or_client_only(self):
        cases, variants = SUITES["retire-recovery"]
        self.assertEqual((cases, variants), SUITES["retire-fixed"])
        for case in cases:
            control, old, new = [trial(case, v).server for v in variants]
            self.assertEqual(old.args(), [*new.args(), "--idle-reset-us", "100000"])
            self.assertEqual(new.args(), [*control.args(), "--predict-budget"])
            self.assertEqual(new.target, 44)
        self.assertEqual(clients("retire-recovery"), clients("retire-short"))
        for key in ("retire-recovery", "retire-fixed"):
            c, = clients(key)
            self.assertEqual((c.live, c.size, c.backlog), (8, 4, 4))

    def test_midpoint_experiment_keeps_caps_and_budgets_matched(self):
        cases, variants = SUITES["retire-response"]
        for case in cases:
            old, new = [trial(case, v).server for v in variants]
            self.assertEqual([*old.args(), "--retire-midpoint"], new.args())
            self.assertEqual(new.target, 125 if case.name == "target125" else 700)
            self.assertEqual((new.cap, new.initial, case.deadline), (128, 32, 2000))
        self.assertEqual(clients("retire-transfer"), clients("retire-tight"))

    def test_backlog_controls_only_change_waiting_slots(self):
        policies = clients("backlog")
        for wide, narrow in zip(policies[::2], policies[1::2], strict=True):
            options = wide.args()
            options[options.index("--backlog")+1] = "4"
            self.assertEqual(options, narrow.args())
            self.assertEqual((wide.size, narrow.size, wide.backlog), (4, 4, 16))
        static, adaptive = policies[1], policies[3]
        sample = dict(client={}, phases=[])
        check_trace(None, static, sample)
        means = control_means(sample, 0, 1000, static)
        self.assertEqual((means["client_limit"], means["group_limit"]), (8, 4))
        sample["client"]["client_trace"] = []
        with self.assertRaises(ValueError):
            check_trace(None, adaptive, sample)
        self.assertIsNone(control_means(sample, 0, 1000, adaptive)["client_limit"])

    def test_pressure_controls_change_only_pacing_or_warmup(self):
        fixed, eight, sixteen = clients("tight-confirm")
        self.assertEqual((fixed.live, eight.live, sixteen.live), (8, 8, 16))
        self.assertTrue(all(p.backlog == p.size == 4 for p in (fixed, eight, sixteen)))
        self.assertEqual(eight.args()[2:], sixteen.args()[2:])
        stress = list(schedule("stress", 4))
        self.assertEqual(len(stress), 64)
        options = {(p.live, p.size, p.backlog, p.wait) for p in clients("stress")}
        self.assertEqual(options, {(16, 16, 16, 1000), (8, 4, 16, 1000),
                                   (8, 8, 16, 1000), (16, 8, 16, 1000)})
        direct = [(t, eng, rep) for t, p, eng, rep in stress if p == AUTO16]
        ramp = [(t, eng, rep) for t, _, eng, rep in schedule("ramp", 4)]
        for (a, eng, rep), (b, eng2, rep2) in zip(direct, ramp, strict=True):
            self.assertEqual((eng, rep, a.server), (eng2, rep2, b.server))
            self.assertEqual((a.case.deadline, b.case.deadline), (500, 500))
            self.assertEqual((a.case.loads[0], b.case.loads[0]), (300_000, 100_000))
            self.assertEqual(a.case.loads[1:], b.case.loads[1:])

    def test_positions_and_preceding_modes_are_balanced(self):
        for key, (cases, variants) in SUITES.items():
            positions, preceding = Counter(), Counter()
            n = len(variants)
            repeats = 2*n if n % 2 else n
            for (_, case, client), runs in groupby(schedule(key, repeats), lambda j: (j[3], j[0].case, j[1])):
                order = []
                for i, (test, policy, engine, _) in enumerate(runs):
                    name = test.variant
                    positions[case, client, name, i] += 1
                    order.append(name)
                    self.assertIn(policy, clients(key))
                    self.assertEqual(test.policies, (policy,))
                    self.assertEqual(engine, "redis" if name == "redis" else "uring")
                    self.assertEqual(case.cap, 16)
                    self.assertEqual(test.server.cap, 128)
                    target = {125: 44, 500: 175, 2000: 700}[case.deadline]
                    if case.name == "target125":
                        target = 125
                    if name.startswith("admission-us"):
                        target = int(name.removeprefix("admission-us"))
                    adaptive = name.startswith(("feedback-", "admission", "hybrid", "retire"))
                    self.assertEqual(test.server.target, target if adaptive else 0)
                self.assertCountEqual(order, variants)
                preceding.update((case, client, a, b) for a, b in pairwise(order))
            self.assertEqual(len(positions), len(cases)*len(clients(key))*n*n)
            self.assertEqual(len(preceding), len(cases)*len(clients(key))*n*(n-1))
            self.assertEqual(set(positions.values()), {repeats//n})
            self.assertEqual(set(preceding.values()), {repeats//n} if n > 1 else set())

    def test_width_and_audit_are_distinct_controls(self):
        c = steady(450)
        base = trial(c, "off").server.args()
        self.assertNotIn("--server-batch", base)
        for v in STAGES[1:-1]:
            self.assertEqual(trial(c, v).server.args(),
                             [*base, "--server-batch", v, "--server-batch-size", "16"])
        for w in WIDTHS:
            self.assertEqual(trial(c, w).server.args(),
                             [*base, "--server-batch", "full", "--server-batch-size", w[5:]])
        for v in ("clock", "full"):
            self.assertEqual(trial(c, "audit-" + v).server.args(),
                             [*trial(c, v).server.args(), "--batch-audit"])

    def test_counter_admission_is_independent_of_grouping(self):
        c = steady(450)
        base = trial(c, "admission").server
        self.assertEqual((base.interval, base.target, base.initial, base.clock),
                         (100_000, 700, 32, "admission"))
        self.assertNotIn("--server-batch", base.args())
        for stage in ("queue", "full"):
            self.assertEqual(trial(c, "admission-"+stage).server.args(),
                             [*base.args(), "--server-batch", stage, "--server-batch-size", "16"])
        self.assertEqual(trial(c, "admission-open").server.initial, 128)
        self.assertEqual(clients("admission-tight"), (clients("tight-confirm")[1],))

    def test_isolating_the_controller_changes_only_its_affinity(self):
        jobs = list(schedule("admission-placement", 2, reactor=3, spare=5))
        self.assertEqual(len(jobs), 8)
        for _, block in groupby(jobs, lambda j: (j[0].case, j[3])):
            a, b = [job[0] for job in block]
            self.assertEqual(a.server.args(), b.server.args())
            self.assertEqual({a.helper_cpu, b.helper_cpu}, {3, 5})
            for test in (a, b):
                self.assertEqual(test.helper_cpu, 5 if test.variant.endswith("isolated") else 3)

    def test_hybrid_comparison_changes_sampling_and_budget_gate_independently(self):
        c = steady(300, 10, 500)
        for name in ("admission", "hybrid"):
            normal = trial(c, name).server
            self.assertEqual((normal.clock, normal.interval, normal.target, normal.initial),
                             (name, 100_000, 175, 32))
            self.assertEqual(trial(c, name+"-predict").server.args(), normal.args()+["--predict-budget"])
        self.assertEqual(trial(c, "hybrid-audit").server.args(),
                         trial(c, "hybrid").server.args()+["--residence-audit"])
        self.assertEqual(clients("retire-tight"), clients("admission-tight"))
        self.assertEqual(clients("retire-short"), clients("retire-tight"))
        options = trial(c, "retire-predict").server.args()
        self.assertIn("--predict-budget", options)
        self.assertNotIn("--control-us", options)
        self.assertEqual(options[options.index("--clock")+1], "retire")
        self.assertEqual(trial(c, "retire-check").server.args(),
                         trial(c, "retire").server.args()+["--sample-audit"])

    def test_calibration_reference_and_late_frame_accounting(self):
        phase = dict(ms=1000, hits=90, misses=3, rejected=2, late=3)
        window = dict(end_us=1_100_000, elapsed_us=100_000, exits=40, area_twice_us=0,
                      next_mean_us=65, probe=dict(sample=dict(count=2, sum_us=130),
                      stride=20, use_sample=True, audit=dict(count=40, sum_us=2400)))
        stats = dict(admitted=190, rejected=6, file_reads=180, infeasible=6, dropped_full=0)
        sample = dict(case="test", rep=1, phases=[phase, phase],
                      client=dict(verified_hits=184, verified_misses=6),
                      server=dict(clock_reads=380, stats=stats, control_windows=[window]))
        row = probe_results(sample, "hybrid-audit")
        self.assertEqual((row["direct_windows"], row["empty_endpoints"], row["zero_estimates"]),
                         (1, 1, 0))
        self.assertEqual((row["reference_us"], row["endpoint_mae_us"], row["chosen_mae_us"]),
                         (60, 60, 5))
        self.assertEqual((row["late_answers"], row["late_refusals"]), (4, 2))
        self.assertEqual((row["disabled_windows"], row["sampled_exit_pct"]), (0, 5))
        stats["rejected"] = 7
        with self.assertRaises(ValueError):
            probe_results(sample, "hybrid-audit")

    def test_replay_looks_ahead_and_never_carries_twice(self):
        def window(tick, observed):
            return dict(end_us=tick*100_000, elapsed_us=100_000, exits=10, area_twice_us=0,
                        pressure=True, limit=32,
                        probe=dict(use_sample=False, drains=1, audit=dict(count=10, sum_us=300),
                                   sample=dict(count=int(bool(observed)), sum_us=observed)))
        t = dict(case="test", rep=1, phases=[dict(ms=100), dict(ms=300)],
                 server=dict(control_windows=[window(1, 30), window(2, 0),
                                              window(3, 0), window(4, 30)]))
        r = replay_estimates(t)
        self.assertEqual((r["original_zero"], r["recovered_by_probe"], r["recovered_by_history"],
                          r["still_zero"]), (3, 1, 1, 1))
        self.assertEqual((r["original_ahead_mae_us"], r["available_ahead_mae_us"],
                          r["carry_ahead_mae_us"]), (30, 20, 10))
        self.assertEqual((r["guarded_zero"], r["guarded_ahead_mae_us"]), (3, 30))
        w = t["server"]["control_windows"][0]
        w["probe"]["sample"] = dict(count=8, sum_us=240)
        w["probe"]["use_sample"] = True
        r = replay_estimates(t)
        self.assertEqual((r["original_ahead_mae_us"], r["guarded_ahead_mae_us"]), (30, 10))

    def test_prediction_deltas_pair_only_the_same_clock_and_seed(self):
        old = dict(case="test", rep=2, server="retire", timely=70, reads=83, admissions=87,
                   capacity_drops=3, predicted_refusals=0, late_answers=17, late_refusals=0)
        new = dict(old, server="retire-predict", timely=71, reads=78, admissions=82,
                   predicted_refusals=5, late_answers=11, late_refusals=1)
        delta, = budget_deltas([dict(old, rep=1), new, dict(old, server="hybrid"), old])
        self.assertEqual((delta["clock"], delta["rep"]), ("retire", 2))
        self.assertEqual((delta["delta_timely"], delta["delta_reads"], delta["delta_late_answers"],
                          delta["delta_late_refusals"]), (1,-5,-6,1))

    def test_counter_comparisons_use_paired_gains_and_disjoint_losses(self):
        runs = [dict(case="test", policy="auto16", interval="steady", server=name,
                     rep=i+1, goodput=speed, offered=20, on_time=10, skipped=4, unsent=2,
                     late=1, unanswered_sent=3, rejections=0)
                for i, rates in enumerate(((50, 100, 120), (90, 90, 96)))
                for name, speed in zip(("off", "clock", "admission"), rates)]
        self.assertEqual([r["recovered_pct"] for r in gain_shares(runs)], [140, None])
        self.assertTrue(all(r["offered"] == 40 for r in outcome_totals(runs)))
        runs[0]["late"] += 1
        with self.assertRaises(ValueError):
            list(outcome_totals(runs))

    def test_split_groups_independent_counters_and_incomplete_drain(self):
        mode = Server("full", stage="full")
        s = dict(server_batch="full", server_batch_size=16, batch_audit=False,
                 queued_groups=0, live_groups=0, clock_reads=10,
                 stats=dict(admitted=16, dequeued=16, completed=15, rejected=0,
                            dropped_dispatch=1, dropped_output=1, infeasible=1,
                            overload_replies=0, file_reads=12, max_queued=16, max_outstanding=16),
                 transfer=dict(sqes=12, pushes=3, enters=2),
                 groups=dict(enqueued=1, dequeued=1, released=1, slices=3, peak_size=16,
                             canceled=0, canceled_gets=0, peak_queued=1, peak_live=1,
                             first_reads=12, read_groups=3, ready_gets=15, ready_runs=4,
                             timed_groups=0, possible_late_reads=0, max_prepare_us=0))
        check_grouping(mode, s)
        r = counters(dict(server=s))
        self.assertEqual((r["gets_per_entry"], r["gets_per_slice"]), (16, 16/3))
        self.assertEqual((r["reads_per_push"], r["reads_per_enter"]), (4, 6))
        self.assertEqual(r["clocks_per_reply"], 10/15)
        self.assertIsNone(r["possible_late_ppm"])
        for section, key, value in [("groups", "released", 0), ("groups", "ready_gets", 14),
                                    ("groups", "slices", 2), ("groups", "peak_size", 17),
                                    ("groups", "read_groups", 2), ("transfer", "sqes", 11),
                                    ("groups", "possible_late_reads", 1),
                                    ("stats", "dropped_dispatch", 0)]:
            broken = deepcopy(s)
            broken[section][key] = value
            with self.assertRaises(ValueError, msg=key):
                check_grouping(mode, broken)
        s.update(batch_audit=True)
        s["groups"].update(timed_groups=3, possible_late_reads=1, max_prepare_us=10)
        check_grouping(Server("audit-full", stage="full", audit_clock=True), s)
        self.assertAlmostEqual(counters(dict(server=s))["possible_late_ppm"], 1_000_000/12)

    def test_pair_before_taking_median(self):
        rows = []
        for rep, (a, b) in enumerate(((99, 98), (70, 90), (80, 80)), 1):
            for mode, value in (("clock", a), ("full", b)):
                rows.append(dict(case="rate100", interval="steady", policy="auto16",
                                 rep=rep, server=mode, offered=100, measured_ms=1000,
                                 load=100, goodput=value, p99_us=10, server_us_per_reply=3,
                                 clocks_per_reply=0.4))
        variants = ("clock", "full")
        result, = paired(rows, variants)
        self.assertEqual((result["wins"], result["ties"], result["losses"]), (1, 1, 1))
        self.assertEqual((result["delta_s"], result["delta_pct"]), (0, 0))
        with self.assertRaises(ValueError):
            list(paired(rows[:-1], variants))
        rows[0]["offered"] = 99
        with self.assertRaises(ValueError):
            list(paired(rows, variants))

    def test_one_second_goals_exclude_warmup_and_count_misses(self):
        p = dict(ms=1000, phase=1, hits=94_000, misses=5_000, offered=100_000,
                 p99_us=400, limited=1000, timeouts=0, rejected=0)
        t = dict(case="tight100", policy=AUTO16.name, rep=1, phases=[{}, p, dict(p, phase=2, hits=90_000)])
        a, b = seconds(t, "full", 500)
        self.assertEqual((a["goal"], a["meets_99pct"], b["meets_99pct"]), (95_000, 1, 0))
        self.assertEqual(b["meets_goal"], 1)
        self.assertFalse(list(seconds(dict(t, phases=[{}, dict(p, ms=500)]), "full", 500)))


if __name__ == "__main__":
    unittest.main()
