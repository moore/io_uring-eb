"""Portable checks for paired pacing schedules and their accounting."""
from argparse import Namespace
from copy import deepcopy
import gzip
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from batching import BACKENDS, DIRECT, REFILL, Case, Test, resume_point, schedule, suite, validate
from batching_report import indices, summarize


def example():
    case = Case("batching", "rate", (160,)*4, ms=500, cap=16)
    test = Test(case, (REFILL,))
    c = dict(verified_hits=180, verified_misses=20, unanswered=0,
             peak_live_per_stream=8, peak_live_total=40, peak_waiting_per_stream=7,
             largest_write_gets=3, group_writes=60, grouped_gets=160, request_writes=100,
             partial_writes=0, blocked_writes=0, cpu_us=100)
    server = dict(received=200, completed=200, db_hits=180, db_misses=20, server_cpu_us=500)

    def row(i, ms):
        n = ms//100
        return dict(phase=i*ms//500, start_ms=i*ms, ms=ms, load=160, offered=16*n, sent=10*n,
                    hits=7*n, misses=n, useful_bytes=7*4096*n, limited=4*n, late=2*n,
                    unsent=2*n, timeouts=4*n, rejected=0, goodput=80, queued=6*n,
                    queue_expired=n, queue_ns=300000*n, queue_p99_us=120, p50_us=80,
                    p99_us=400, p999_us=500, lag_p99_us=150)

    trial = dict(case=case.name, seed=5, policy=REFILL.name, rep=1, engine="redis", client=c,
                 server=server, phases=[dict(row(i,500), stream_counts=[5]*8) for i in range(4)],
                 bins=[row(i,100) for i in range(20)], resident_before=None, resident_after=None)
    return test, trial


class BatchingTests(unittest.TestCase):
    def test_every_timer_is_paired_across_engines(self):
        opts = Namespace(suite="timers", repeats=5, backends=BACKENDS)
        jobs = list(schedule(opts))
        self.assertEqual(len(jobs), 5*3*16)
        pairs = {(p.size,p.wait) for _,p,_,_ in jobs if p != DIRECT}
        self.assertEqual(pairs, {(n,t) for n in (2,4,8) for t in (0,50,100,150,250)})
        for rep in range(1,6):
            matched = {(p.name,e) for _,p,e,r in jobs if r==rep}
            self.assertEqual(len(matched), 48)
        self.assertEqual({t.server.target for t,_,_,_ in jobs}, {175})
        self.assertEqual({t.server.target for t in suite("steady")}, {700})

    def test_measurement_excludes_warmup_and_keeps_losses(self):
        test, trial = example()
        validate(test, REFILL, trial, 5)
        result = summarize(trial)
        self.assertEqual((result["goodput"], result["offered"], result["sent_s"]), (80,240,100))
        self.assertEqual((result["queued"], result["queue_expired"], result["client_queue_us"]),
                         (90,15,50))
        self.assertEqual((result["gets_per_write"],result["grouped_pct"]), (2,80))
        self.assertEqual((result["timeout_pct"],result["limited_pct"]), (25,25))
        self.assertEqual(indices(dict(case="cold")), [0,1])
        self.assertEqual(indices(dict(case="recovery")), [2,3])

    def test_client_high_water_marks_and_frame_counts(self):
        test, trial = example()
        for field,bad in [("peak_live_per_stream",9),("peak_live_total",65),("peak_live_total",5),
                          ("peak_waiting_per_stream",9),("peak_waiting_per_stream",0),
                          ("largest_write_gets",9),("grouped_gets",161),("group_writes",20),
                          ("request_writes",99),("blocked_writes",-1)]:
            t = deepcopy(trial)
            t["client"][field] = bad
            with self.subTest(field=field), self.assertRaises(ValueError):
                validate(test, REFILL, t, 5)
        trial["client"].update(partial_writes=2, request_writes=102)
        validate(test, REFILL, trial, 5)

    def test_unanswered_rate_uses_selected_starts_and_excludes_late_and_unsent(self):
        _, trial = example()
        # Start with two late and two unsent GETs per bin, no silent drops.
        self.assertEqual(summarize(trial)["unanswered_pct"], 0)
        trial["phases"][0]["late"] = 0  # Warmup is outside the selected interval.
        trial["phases"][1]["late"] -= 6
        trial["client"]["unanswered"] = 16
        result = summarize(trial)
        self.assertEqual(result["unanswered"], 16)
        self.assertEqual(result["unanswered_pct"], 100*6/240)

    def test_reject_corrupt_arrivals_expiry_and_deadline_data(self):
        test, trial = example()
        for k in ("start_ms","offered","queue_ns","queue_expired","queued","late","unsent"):
            t = deepcopy(trial)
            t["bins"][0][k] += 1
            with self.subTest(field=k), self.assertRaises(ValueError):
                validate(test, REFILL, t, 5)
        trial["bins"][0]["p999_us"] = test.case.deadline
        with self.assertRaises(ValueError):
            validate(test, REFILL, trial, 5)

    def test_stream_counts_cannot_exceed_their_scheduled_starts(self):
        test, trial = example()
        # The phase total still matches, but only ten attempts go to each stream.
        trial["phases"][0]["stream_counts"] = [11, 0, 4, 5, 5, 5, 5, 5]
        with self.assertRaisesRegex(ValueError, "stream accounting"):
            validate(test, REFILL, trial, 5)

    def test_stalled_stream_shares_schedule_with_unstalled_control(self):
        _, fair, stall = suite("pressure")
        self.assertEqual(fair.case.loads, stall.case.loads)
        self.assertEqual(fair.policies, stall.policies)
        self.assertEqual(stall.stall_ms, 2*stall.case.ms)
        self.assertTrue(any(p.total < p.live*8 for p in stall.policies))

    def test_holdout_changes_only_queue_capacity(self):
        holdout = suite("holdout")
        steady = {test.case.loads[0]: test.case for test in suite("steady")}
        self.assertEqual([test.case.loads[0] for test in holdout[:-1]], [60000,150000,200000])
        for test in holdout:
            self.assertEqual([(p.live,p.total,p.backlog,p.size,p.wait) for p in test.policies],
                             [(8,64,8,8,0),(8,64,16,8,0)])
            burst = test == holdout[-1]
            original = suite("pressure")[0].case if burst else steady[test.case.loads[0]]
            self.assertEqual(test.case.loads, original.loads)
            self.assertEqual(indices(dict(case=test.case.name)), indices(dict(case=original.name)))

    def test_resume_requires_a_matching_verified_prefix(self):
        test, trial = example()
        jobs = [(test, REFILL, "redis", n) for n in (1,2)]
        with TemporaryDirectory() as tmp:
            folder = Path(tmp)
            info = dict(utc="old", seed=4, binary_sha256="abc")
            (folder/"environment.json").write_text(json.dumps(info))
            raw = folder/"trials.jsonl.gz"
            with gzip.open(raw, "wt") as f:
                f.write(json.dumps(trial)+"\n")
            self.assertEqual(resume_point(folder, dict(info,utc="new"), jobs), 1)
            with self.assertRaises(ValueError):
                resume_point(folder, dict(info,binary_sha256="different"), jobs)
            with gzip.open(raw, "at") as f:
                f.write(json.dumps(trial)+"\n")
            with self.assertRaises(ValueError):
                resume_point(folder, info, jobs)


if __name__ == "__main__":
    unittest.main()
