import argparse
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from lsm_baseline import schedule
from tune import (CASES, SMT_CASES, buffered_record_args, check_file_reads, check_history, check_limits, check_overrides,
                  check_placement, check_samples, check_writer_plan, cpu_arguments,
                  manual_map, map_ids, mapped_options, mapped_placement,
                  placement, reached, run, scheduling, send_paths, server_map, service_threads,
                  stream_counts, transitions)
from tune_report import compare, medians, report


class Comparison(unittest.TestCase):
    def test_snapshot_controls_preserve_split_reads_across_server_versions(self):
        with patch("tune.subprocess.check_output", side_effect=[
                "--lsm-index", "--lsm-records <MODE>", "--table-policy <TABLE_POLICY>"]):
            self.assertEqual(buffered_record_args("old-server"), ())
            self.assertEqual(buffered_record_args("current-server"), ("--lsm-records", "read"))
            with self.assertRaisesRegex(ValueError, "archived"):
                buffered_record_args("policy-server")

    def test_table_policy_counts_first_reads_and_mapped_replies_separately(self):
        config = dict(case=CASES["fan"], lsm_tables=2, table_policy="warm")
        plan = dict(lsm_tables=2)
        row = dict(completed=2, searches=2, max_searches=1, max_reads=1, tables_visited=2,
                   index_pages=2, key_reads=2, file_reads=1, file_enters=3, file_sqes=3,
                   file_cqes=3, file_bytes=3*4096+16, tombstones=0, advice_sqes=0,
                   record_reads=1, record_reuses=1, direct_candidates=0, whole_values=1,
                   mapped_values=1, mapped_pages=0, range_skips=0)
        check_file_reads(config, plan, row, 2)
        for field in ("record_reuses", "record_reads", "file_bytes", "whole_values"):
            with self.subTest(field=field), self.assertRaises(ValueError):
                check_file_reads(config, plan, dict(row, **{field: 0}), 2)
        locked = dict(row, mapped_pages=2, direct_candidates=2, record_reads=0,
                      record_reuses=0, whole_values=0, file_enters=0, file_reads=0,
                      file_sqes=0, file_cqes=0, file_bytes=0, max_reads=0, mapped_values=2)
        check_file_reads(dict(config, table_policy="mlock", lsm_index="locked", lsm_fences=True),
                         plan, locked, 2)
        cold = dict(row, bpf_jit_bytes=1000, bpf_enters=2, file_reads=2, file_sqes=2,
                    file_cqes=2, file_bytes=8192, record_reads=0, record_reuses=0,
                    whole_values=0, mapped_values=0)
        check_file_reads(dict(config, table_policy="cold"), plan, cold, 2)
        for field, value in (("bpf_jit_bytes", 0), ("bpf_enters", 0), ("record_reuses", 1)):
            with self.subTest(field=field), self.assertRaises(ValueError):
                check_file_reads(dict(config, table_policy="cold"), plan, dict(cold, **{field: value}), 2)
        with self.assertRaises(ValueError):
            check_file_reads(config, plan, dict(row, bpf_jit_bytes=1000), 2)

    def test_explicit_layout_uses_physical_groups_and_preserves_role_order(self):
        cores = [[2, 11], [3, 12], [51], [60, 69], [80], [110, 112]]
        case = list(CASES["placement"])
        servers, clients = mapped_placement(cores, case, "69,11,80,69")
        self.assertEqual((case[1], servers), (3, [69, 11, 80]))
        self.assertEqual(clients, [3, 51, 110, 12, 112])
        self.assertEqual(mapped_placement(cores, case, "69,11,80", share=True)[1], [2, 60, 80])
        self.assertEqual(mapped_placement(cores, case, "69,11,12", smt=True)[1], [2, 3, 60])
        with self.assertRaisesRegex(ValueError, "no free SMT sibling"):
            mapped_placement(cores, case, "69,11,2", smt=True)
        with self.assertRaisesRegex(ValueError, "outside"):
            mapped_placement(cores, case, "69,11,71")
        for invalid in ("", "1", "0,0", "1,-2,3", "1,2,3,", "1,,2", "0-2,3,4",
                        "1,2,3,4,5,6,7,8,9,10,11", "auto:,1,2"):
            with self.assertRaises(ValueError):
                map_ids(invalid)

    def test_native_map_preserves_automatic_writer_count_unless_explicit(self):
        cpus = [4, 6, 0, 2, 8]
        self.assertEqual(server_map(cpus, []), "auto:4,6,0,2,8")
        self.assertIsNone(server_map(cpus[:2], []))
        self.assertIsNone(server_map(cpus, ["--writers", "4"]))
        self.assertEqual(len(map_ids(server_map(list(range(50)), []))), 10)
        cost = dict(send_ns=1500, receive_ns=1000, query_ns=500, allowed_cores=5, parallelism=5)
        plan = dict(calibration=cost, writer_hint=2, writers=2)
        check_writer_plan([], plan, "auto:4,6,0,2,8")
        check_writer_plan([], dict(plan, writers=3), "4,6,0,2,8")
        with self.assertRaisesRegex(ValueError, "writer count"):
            check_writer_plan([], plan, "4,6,0,2,8")
        with self.assertRaisesRegex(ValueError, "writer count"):
            check_writer_plan([], dict(plan, writers=3), "auto:4,6,0,2,8")

    def test_role_flags_keep_flat_trial_identity_and_support_legacy_servers(self):
        parser = argparse.ArgumentParser()
        cpu_arguments(parser)
        flags = ["--receiver-cpu", "0", "--query-cpus", "2,10", "--writer-cpus", "auto:4,6,8"]
        spec, queries = manual_map(parser, parser.parse_args(flags))
        self.assertEqual((spec, queries), ("auto:0,2,10,4,6,8", 2))
        options = ["--queries", "2", "--writers", "2"]
        self.assertEqual(server_map([0, 2, 10, 4, 6, 8], options), spec)
        self.assertIsNone(server_map([0, 2, 10, 4], options))
        with patch("tune.serve_help", return_value="--receiver-cpu --query-cpus --writer-cpus --cpu-map"):
            self.assertEqual(mapped_options("current", spec, options), ["--writers", "2", *flags])
            self.assertEqual(mapped_options("current", "0,2,4", []),
                             ["--receiver-cpu", "0", "--query-cpus", "2", "--writer-cpus", "4"])
        with patch("tune.serve_help", return_value="--queries --cpu-map"):
            self.assertEqual(mapped_options("legacy", spec, options),
                             ["--queries", "2", "--writers", "2", "--cpu-map", spec])
        old = parser.parse_args(["--cpu-map", "0,2,4"])
        self.assertEqual(manual_map(parser, old), ("0,2,4", 1))
        self.assertEqual(manual_map(parser, parser.parse_args([])), (None, 1))
        with patch.object(parser, "error", side_effect=ValueError):
            for bad in (flags[:-2], flags + ["--cpu-map", "0,2,4"], flags[:-1]+["auto:"],
                        flags[:3]+["auto:2"]+flags[4:], flags[:3]+["1,2,3,4,5,6,7,8,9"]+flags[4:]):
                with self.subTest(bad=bad), self.assertRaises(ValueError):
                    manual_map(parser, parser.parse_args(bad))

    def test_multiple_queries_change_role_boundaries_and_writer_estimate(self):
        cpus = [0, 2, 10, 4, 6, 8]
        cfg = dict(cpu_map="auto:0,2,10,4,6,8", cpus=[cpus, [12]], options=["--queries", "2"])
        cost = dict(send_ns=1250, receive_ns=500, query_ns=1500, allowed_cores=6, parallelism=6)
        plan = dict(calibration=cost, writer_hint=2, writers=2, queries=2,
                    cpu_map=dict(receiver=0, query=2, queries=[2, 10],
                                 writers=[4, 6], automatic_writers=True))
        check_writer_plan(cfg["options"], plan, cfg["cpu_map"])
        masks = [[cpu] for cpu in cpus[:5]]
        check_placement(cfg, plan, 5, masks)
        with self.assertRaisesRegex(ValueError, "reported CPU map"):
            check_placement(cfg, dict(plan, cpu_map=dict(plan["cpu_map"], queries=[10, 2])), 5, masks)
        with self.assertRaisesRegex(ValueError, "affinity"):
            check_placement(cfg, plan, 5, [[0], [2], [4], [10], [6]])
        with self.assertRaisesRegex(ValueError, "writer count"):
            check_writer_plan(cfg["options"], dict(plan, writers=2, calibration=dict(cost, parallelism=4)))

    def test_recorded_masks_must_match_requested_and_reported_roles(self):
        cpus = [[2, 0, 4, 6], [10]]
        cfg = dict(cpu_map="auto:2,0,4,6", cpus=cpus)
        plan = dict(cpu_map=dict(receiver=2, query=0, writers=[4], automatic_writers=True))
        expected = [[2], [0], [4]]
        check_placement(cfg, plan, 3, expected)
        check_placement(dict(cpus=cpus), {}, 3, expected)  # External on older releases.
        check_placement(dict(cpus=cpus), {}, 3, None)  # Old archive.
        check_placement(dict(cpus=cpus, pin_server=False), {}, 3, [[0, 2, 4, 6]] * 3)
        with self.assertRaisesRegex(ValueError, "affinity"):
            check_placement(dict(cpus=cpus, pin_server=False), {"cpu_map": None}, 3, None)
        for masks in (None, [[0], [2], [4]], [[2], [0], [4, 6]]):
            with self.assertRaisesRegex(ValueError, "affinity"):
                check_placement(cfg, plan, 3, masks)
        with self.assertRaisesRegex(ValueError, "reported CPU map"):
            check_placement(cfg, {}, 3, expected)
        with self.assertRaisesRegex(ValueError, "mapped thread count"):
            check_placement(dict(cfg, cpu_map="2,0,4,6"), plan, 3, expected)

    def test_writer_cost_estimate_and_resource_caps(self):
        cost = dict(send_ns=12000, receive_ns=500, query_ns=1000, allowed_cores=8,
                    parallelism=5)
        plan = dict(calibration=cost, writer_hint=4, writers=3)
        check_writer_plan([], plan)
        check_writer_plan(["--max-connections", "2"], dict(plan, writers=2))
        check_writer_plan(["--writers", "6"], dict(plan, writers=6))
        with self.assertRaisesRegex(ValueError, "automatic writer count"):
            check_writer_plan([], dict(plan, writers=4))
        cost["send_ns"] += 1
        with self.assertRaisesRegex(ValueError, "writer cost estimate"):
            check_writer_plan([], plan)
        cost["allowed_cores"] = None
        check_writer_plan([], dict(plan, writer_hint=5, writers=1))
        cost["send_ns"] = None
        check_writer_plan([], dict(plan, writer_hint=None, writers=1))

    def test_generators_with_the_same_total_can_be_uneven(self):
        self.assertIsNone(stream_counts([0, 0])["sent_fairness"])
        self.assertEqual(stream_counts([10, 10, 10, 10])["sent_fairness"], 1)
        self.assertEqual(stream_counts([0, 0, 20, 20]),
                         dict(min_sent=0, median_sent=10, sent_fairness=0.5))
        with self.assertRaisesRegex(ValueError, "per-stream"):
            stream_counts([-1, 1])

    def test_send_operations_and_reply_gathering_are_independent(self):
        stats = dict(output_calls=10, ring_sends=6, ring_groups=2, ring_enters=3,
                     max_send_batch=4, grouped_calls=9)
        self.assertEqual(send_paths(stats), dict(direct_sends=4, ring_sends=6,
                                                 ring_send_pct=60, ring_enters=3))
        none = dict.fromkeys(stats, 0)
        self.assertIsNone(send_paths(none)["ring_send_pct"])
        self.assertEqual(send_paths(dict(none, output_calls=2))["direct_sends"], 2)
        for change in [dict(ring_sends=3), dict(max_send_batch=2), dict(ring_enters=1),
                       dict(ring_sends=11), dict(grouped_calls=11)]:
            with self.assertRaises(ValueError):
                send_paths(dict(stats, **change))

    def test_file_search_credits_include_misses_and_preserve_hash_accounting(self):
        config = dict(case=CASES["fan"], lsm_tables=2)
        plan = dict(lsm_tables=2)
        # Two independent searches, one hit. Three pages, one key, one payload.
        row = dict(completed=2, searches=2, max_searches=2, max_reads=2, tables_visited=3,
                   index_pages=3, key_reads=1, file_reads=1, file_enters=3, file_sqes=5,
                   file_cqes=5, file_bytes=4*4096+264, tombstones=0)
        check_file_reads(config, plan, row, 1)
        direct = dict(row, mapped_pages=3, file_sqes=2, file_cqes=2, file_bytes=4096+264)
        check_file_reads(dict(config, lsm_index="locked"), plan, direct, 1)
        with self.assertRaisesRegex(ValueError, "direct index"):
            check_file_reads(config, plan, direct, 1)
        partial = dict(row, mapped_pages=1, file_sqes=4, file_cqes=4, file_bytes=3*4096+264,
                       advice_sqes=1, advice_cqes=1, promotions=1, replacements=0, canceled=0,
                       population_errors=0, discard_errors=0)
        check_file_reads(dict(config, lsm_index="advisory"), plan, partial, 1)
        with self.assertRaisesRegex(ValueError, "advice"):
            check_file_reads(dict(config, lsm_index="advisory"), plan,
                             dict(partial, advice_cqes=0), 1)
        for field, value in [("searches", 1), ("tables_visited", 5), ("key_reads", 2),
                             ("max_searches", 3), ("file_cqes", 4), ("file_bytes", 0)]:
            with self.subTest(field=field), self.assertRaises(ValueError):
                check_file_reads(config, plan, dict(row, **{field: value}), 1)
        with self.assertRaisesRegex(ValueError, "backend"):
            check_file_reads(config, dict(lsm_tables=1), row, 1)
        # 4 x 1024 records. Each miss visits pages 0, 3 and 4 in all four tables.
        misses = dict(lsm_tables=4, case=CASES["miss"], records=4096)
        probe = dict(row, tables_visited=8, key_reads=0, file_reads=0, index_pages=24,
                     file_sqes=24, file_cqes=24, file_bytes=24*4096)
        check_file_reads(misses, misses, probe, 0)
        with self.assertRaisesRegex(ValueError, "all-miss"):
            check_file_reads(misses, misses, dict(probe, index_pages=23), 0)
        # An all-miss hash trial never needs the file ring.
        check_file_reads(dict(case=CASES["miss"]), {}, dict(dict.fromkeys(row, 0), completed=5), 0)

    def test_lsm_schedule_matches_input_load_and_reverses_the_second_pass(self):
        args = SimpleNamespace(pairs=2, seed=17, ms=1000, generators=2, cpu_map="0,2,4",
                               records=[4096], connections=[128], cache=["warm", "evicted"])
        trials = list(schedule(args, [[0, 1], [2, 3], [4, 5], [6, 7]], "binary"))
        self.assertEqual(len(trials), 30)
        for first, second in zip(trials[:15], reversed(trials[15:])):
            self.assertEqual(first, dict(second, seed=17))
            self.assertEqual(first["cpus"], [[0, 2, 4], [6, 7]])
            self.assertEqual(len(first["case"][-1]), 1 if first["cache"] == "evicted" else 2)
        for i in range(0, 30, 5):
            group = trials[i:i+5]
            self.assertEqual({x["lsm_tables"] for x in group}, {0, 1, 2, 4, 8})
            self.assertTrue(all(x["case"] == group[0]["case"] for x in group))
        a, b = self.group([100]), self.group([101])
        b[0][1]["cache"] = "evicted"
        with self.assertRaisesRegex(ValueError, "cache"):
            compare(a, b)

    def test_samples_keep_late_answers_and_timing_gaps_visible(self):
        row = dict(ms=100, start_ms=0, phase=0, load=100, hits=0, misses=0, late=1, sent=1,
                   unanswered=0, goodput=0, useful_bytes=0, answer_p99_us=2100,
                   wire_answer_p99_us=1800)
        quiet = dict(row, start_ms=100, sent=0, late=0, answer_p99_us=None, wire_answer_p99_us=None)
        phase = dict(row, ms=200)
        check_samples([phase], [row, quiet], 200, 64)
        with self.assertRaisesRegex(ValueError, "verified latency"):
            check_samples([phase], [dict(row, answer_p50_us=2101, answer_p999_us=2110), quiet],
                          200, 64)
        with self.assertRaisesRegex(ValueError, "missing or out-of-order"):
            check_samples([phase], [row], 200, 64)
        with self.assertRaisesRegex(ValueError, "accepted p99"):
            check_samples([phase], [dict(row, answer_p99_us=120), quiet], 200, 64)
        with self.assertRaisesRegex(ValueError, "useful work"):
            check_samples([phase], [dict(row, goodput=10), quiet], 200, 64)

    def test_reject_controls_that_changed_during_service(self):
        width = dict(limit=2, increases=0, decreases=0)
        srv = dict(writers=[{}, {}], collect_turns=[width, width.copy()],
                   admission=dict(initial=32, ceiling=96, lowest=32, highest=32,
                                  fixed=True, retire_every=1234))
        options = ["--fixed-limit", "32", "--collect-burst", "2", "--retire-every", "1234"]
        check_overrides(options, {"collect_burst": width}, srv)
        srv["collect_turns"][1]["decreases"] = 1
        with self.assertRaisesRegex(ValueError, "changed override --collect-burst"):
            check_overrides(options, {}, srv)
        with self.assertRaisesRegex(ValueError, "startup override --retire-every"):
            check_overrides(["--retire-every", "10"], {}, srv)
        srv["admission"]["highest"] = 36
        with self.assertRaisesRegex(ValueError, "fixed-limit"):
            check_overrides(options, {}, srv)

    def test_reject_inconsistent_admission_trace(self):
        a = dict(lowest=3, highest=5, initial=4, limit=3, ceiling=8, retired=100,
                 increases=1, decreases=1,
                 recent=[{"retired": 10, "from": 4, "to": 5},
                         {"retired": 55, "from": 5, "to": 3}])
        check_history(a)
        a["recent"][1]["retired"] = 9
        with self.assertRaisesRegex(ValueError, "broken admission history"):
            check_history(a)
        a["recent"].pop()
        with self.assertRaisesRegex(ValueError, "missing decisions"):
            check_history(a)

    def test_scheduler_samples_separate_roles_and_support_old_trials(self):
        self.assertIsNone(scheduling([1, []], [2, []])["rx_runq_ms_s"])
        start = [0, [], 0, dict(server=[[0, 0, 0]] * 4, client=[[10, 20, 30]])]
        finish = [500_000_000, [], 0,
                  dict(server=[[1, 2_000_000, 20], [2, 0, 0], [2, 1_000_000, 20],
                               [2, 1_000_000, 30]], client=[[5, 50_020, 31]])]
        result = scheduling(start, finish)
        self.assertEqual(result["rx_runq_ms_s"], 4)
        self.assertEqual(result["rx_runq_us_slice"], 100)
        self.assertIsNone(result["query_runq_us_slice"])
        self.assertEqual(result["tx_slices_s"], 100)
        self.assertEqual(result["tx_runq_us_slice"], 40)
        self.assertEqual(result["client_runq_us_slice"], 50)
        result = scheduling(start, finish, queries=2)
        self.assertEqual(result["query_slices_s"], 40)
        self.assertEqual(result["tx_slices_s"], 60)

    def test_reject_out_of_bounds_service_decisions(self):
        plan = dict(writers=1, write_batch=8, gather=dict(frames=2), receive_polls=0)
        counts = dict(max_frames_per_write=2, max_send_batch=6)
        wait = dict(budget=0, cap=0, hits=0, polls=0)
        srv = dict(stats=counts, writers=[counts], receiver_idle=wait)
        check_limits(plan, srv)
        counts["max_frames_per_write"] += 1
        with self.assertRaisesRegex(ValueError, "max_frames_per_write"):
            check_limits(plan, srv)
        counts["max_frames_per_write"] -= 1
        wait["polls"] = 1
        with self.assertRaisesRegex(ValueError, "polling disabled"):
            check_limits(plan, srv)
        wait["polls"] = 0
        srv["receipt_turn"] = dict(limit=65, bound=64)
        with self.assertRaisesRegex(ValueError, "receipt_turn"):
            check_limits(plan, srv)
        srv["receipt_turn"]["limit"] = 32
        counts["max_receipts_per_turn"] = 65
        with self.assertRaisesRegex(ValueError, "retirement turn"):
            check_limits(plan, srv)

    def test_pin_only_service_threads_in_role_order(self):
        with tempfile.TemporaryDirectory() as tmp:
            paths = []
            for tid, name in enumerate(["uring-kv", "iou-wrk-0", "kv-write2", "kv-query",
                                        "kv-write", "kv-write3", "kv-probe", "kv-query3",
                                        "kv-query2"], start=1):
                t = Path(tmp) / str(tid)
                t.mkdir()
                (t / "comm").write_text(name + "\n")
                paths.append(t)
            self.assertEqual([x.name for x in service_threads(1, paths)],
                             ["1", "4", "9", "8", "5", "3", "6"])

    def test_startup_and_recovery_need_two_consecutive_bins(self):
        def bins(phase, *values):
            return [dict(phase=phase, start_ms=400 * phase + 100 * i, goodput=v)
                    for i, v in enumerate(values)]
        high = bins(1, 1000, 500, 980, 1020)
        low = bins(2, 100, 80, 92, 100)
        self.assertEqual(reached(high, 1000), 200)
        self.assertIsNone(reached(low, 100))
        self.assertIsNone(reached(low, 0))
        row = dict(samples=bins(0, 1, 100, 100, 100) + high + low,
                   phases=[dict(load=rate) for rate in [100, 1000, 100]])
        self.assertEqual(transitions(row), (200, None))
        low[2]["goodput"] = 95
        self.assertEqual(transitions(row), (200, 200))
        self.assertEqual(transitions(dict(samples=high, phases=[{}, {}])), (200, None))

    def test_disjoint_cpu_sets_and_rotation(self):
        cores = [[x, x+1] for x in range(0, 16, 2)]
        a, client = placement(cores, CASES["busy"], 0)
        b, same = placement(cores, CASES["busy"], 1)
        self.assertEqual(a, [0, 2, 4, 6, 8])
        self.assertEqual(b, a[1:] + a[:1])
        self.assertEqual(client, same)
        self.assertFalse(set(a) & set(client))
        self.assertEqual(len(client), 6)
        with self.assertRaises(ValueError):
            placement(cores[:4], CASES["busy"], 0)

    def test_inherited_placement_keeps_the_entire_mask_and_launches_directly(self):
        groups = [[2, 9], [5], [20, 24]]
        mask = [2, 5, 9, 20, 24]
        self.assertEqual(placement(groups, CASES["busy"], 2, inherit=True), [mask, mask])
        args = [sys.executable, "-c", "print('inherits')"]
        with run(None, args) as process:
            self.assertEqual(process.args, args)
            self.assertEqual(process.communicate()[0], "inherits\n")

    def test_shared_cores_and_small_machines(self):
        groups = [[x, x+1] for x in range(0, 20, 2)]
        shared_four = list(CASES["smt"])
        shared_four[1] = 4
        self.assertEqual(tuple(shared_four), CASES["apart"])
        self.assertNotIn("apart", SMT_CASES)
        self.assertEqual(placement(groups, CASES["apart"], 0),
                         [[0, 2, 4, 6], [8, 10, 12, 14]])
        self.assertEqual(placement(groups, shared_four, 0, smt=True),
                         [[0, 2, 4, 6], [1, 3, 5, 7]])
        for tag in SMT_CASES:
            case = CASES[tag]
            server, client = placement(groups, case, 1, smt=True)
            self.assertEqual(len(client), case[2])
            self.assertTrue(all(cpu - 1 in server for cpu in client))
        for machine in (groups[:8], groups):
            server, client = placement(machine, CASES["smt"], 1, smt=True)
            self.assertEqual(server, [2, 4, 6, 8, 10, 12, 14, 0])
            self.assertEqual(client, [1, 3, 5, 7])
        case = list(CASES["bulk"])
        case[1] = 1
        with self.assertRaisesRegex(ValueError, "no CPUs"):
            placement([[4]], case, 0)
        with self.assertRaisesRegex(ValueError, "siblings"):
            placement([[4]], case, 0, smt=True)
        self.assertEqual(placement([[4]], case, 0, share=True), [[4], [4]])
        self.assertEqual(placement([[4], [7]], case, 0), [[4], [7]])
        case[1] = 0
        with self.assertRaisesRegex(ValueError, "server cores"):
            placement([[4]], case, 0)

    @staticmethod
    def group(rates):
        return {seed: (dict(timely=rate, p99_us=20, timeout_pct=0, cores=1, startup_ms=5),
                       dict(seed=seed, client_sha="abc", name="fan", case=CASES["fan"],
                            cpus=[[0], [2]], kernel="x", records=4096, ms=1000))
                for seed, rate in enumerate(rates)}

    def test_identical_controls_measure_noise_within_each_seed(self):
        a = self.group([100, 100, 100, 100])
        repeat = self.group([110, 90, 110, 90])
        for runs in [a, repeat]:
            for _, cfg in runs.values():
                cfg.update(server_sha="same", options=["--writers", "2"])
        test = self.group([120, 95, 100, 70])
        variants = dict(a=a, again=dict(reversed(repeat.items())), trial=test)
        result, = report({"fan": variants}, "a", "again")
        self.assertAlmostEqual(result["aa_rate_pct"], 10)
        self.assertEqual((result["beat_both"], result["lost_to_both"]), (1, 1))
        self.assertAlmostEqual(result["rate_delta_pct"], -2.5)
        with self.assertRaisesRegex(ValueError, "separate repeat"):
            list(report({"fan": variants}, "a", "a"))
        repeat[1][1]["server_sha"] = "different"
        with self.assertRaisesRegex(ValueError, "repeat must"):
            list(report({"fan": variants}, "a", "again"))

    def test_compute_relative_changes_within_each_pair(self):
        a = self.group([100, 10, 15])
        b = self.group([200, 9, 30])
        result, = report({"fan": {"a": a, "b": b}}, "a")
        self.assertEqual(result["rate_delta_pct"], 100)
        self.assertEqual(result["rate_wins"], 2)
        b[0][1]["common"] = ["--outbound", "1024"]
        with self.assertRaisesRegex(ValueError, "common settings"):
            compare(a, b)
        del b[0][1]["common"]
        b[0][1]["client_args"] = ["--max-live", "64"]
        with self.assertRaisesRegex(ValueError, "client settings"):
            compare(a, b)
        del b[0][1]["client_args"]
        b[0][1]["inherit_affinity"] = True
        with self.assertRaisesRegex(ValueError, "inherited affinity"):
            compare(a, b)
        del b[0][1]["inherit_affinity"]
        b[0][1]["pin_server"] = False
        with self.assertRaisesRegex(ValueError, "thread placement"):
            compare(a, b)
        del b[0][1]["pin_server"]
        b[0][1]["client_sha"] = "different"
        with self.assertRaises(ValueError):
            compare(a, b)
        with self.assertRaises(ValueError):
            compare(a, self.group([100]))

    def test_medians_report_partial_recovery_coverage(self):
        group = self.group([100, 50, 75])
        for (row, _), value in zip(group.values(), (0, None, 400)):
            row.update(recovery_ms=value, disk_bytes=None)
        result, = medians(dict(load=dict(auto=group)))
        self.assertEqual(result["n"], 3)
        self.assertEqual(result["timely"], 75)
        self.assertEqual(result["recovery_ms"], 200)
        self.assertEqual(result["recovery_count"], 2)
        self.assertIsNone(result["disk_bytes"])

    def test_placement_comparison_requires_identical_executables_and_flags(self):
        a, b = self.group([100]), self.group([125])
        for g, pinned in [(a, True), (b, False)]:
            g[0][1].update(server_sha="123", options=[], placement_test="free", pin_server=pinned)
        self.assertEqual(compare(a, b)[0]["rate"], 25)
        a[0][0]["writers"] = 3
        b[0][0]["writers"] = 2
        with self.assertRaisesRegex(ValueError, "writer count changed"):
            compare(a, b)
        b[0][0]["writers"] = 3
        b[0][1]["options"] = ["--writers", "1"]
        with self.assertRaisesRegex(ValueError, "only change"):
            compare(a, b)
        b[0][1].update(server_sha="456", options=[])
        with self.assertRaisesRegex(ValueError, "only change"):
            compare(a, b)

    def test_comparison_keeps_legacy_rotation_and_rejects_a_different_layout(self):
        a, b = self.group([100]), self.group([110])
        for trial in (a, b):
            trial[0][1]["cpus"] = [[4, 0, 2], [6]]
        b[0][1]["cpu_map"] = "auto:4,0,2"
        self.assertEqual(len(compare(a, b)), 1)
        for spec in ("auto:0,2,4", "4,0,2"):
            b[0][1]["cpu_map"] = spec
            with self.assertRaisesRegex(ValueError, "unmatched CPU map"):
                compare(a, b)
