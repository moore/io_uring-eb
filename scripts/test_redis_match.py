"""Checks for the matched schedule and head-to-head calculations."""
from collections import Counter
from itertools import groupby
import unittest

from adaptive_client import AUTO16
from batching import REFILL
from redis_match import ORDERS, PIN4, SUITES, schedule
from redis_match_report import MODES, differences, intervals, output_groups, seconds, summaries


class RedisMatchTests(unittest.TestCase):
    def test_redis_write_events_are_distinct_from_native_output_calls(self):
        redis = dict(server=dict(redis_writes=4, completed=48))
        native = dict(server=dict(stats=dict(output_calls=6, completed=48)))
        self.assertEqual(output_groups(redis),
                         dict(replies_per_output=None, replies_per_redis_write_event=12))
        self.assertEqual(output_groups(native),
                         dict(replies_per_output=8, replies_per_redis_write_event=None))
        redis["server"]["redis_writes"] = None
        self.assertIsNone(output_groups(redis)["replies_per_redis_write_event"])

    def test_same_clients_keys_and_loads_with_balanced_server_positions(self):
        self.assertEqual(len(set(ORDERS)), 6)
        for key in SUITES:
            jobs = list(schedule(key, 6))
            positions = Counter()
            for _, group in groupby(jobs, lambda j:(j[3],j[0].case.name)):
                triple = list(group)
                self.assertEqual(len(triple), 3)
                self.assertEqual(len({test.case for test,_,_,_ in triple}), 1)
                expected = {"refill": REFILL, "pin4": PIN4}.get(key, AUTO16)
                self.assertEqual({p for _,p,_,_ in triple}, {expected})
                modes = []
                for i, (test, policy, engine, rep) in enumerate(triple):
                    mode = "redis" if engine=="redis" else "fixed" if test.fixed else "feedback"
                    modes.append(mode)
                    positions[test.case.name,mode,i] += 1
                    if mode == "feedback":
                        self.assertEqual(test.server.target, 175 if test.case.deadline==500 else 700)
                    if mode == "fixed":
                        self.assertEqual((test.server.target,test.server.cap), (0,128))
                    self.assertEqual(test.case.cap,16)
                self.assertCountEqual(modes, MODES)
            self.assertEqual(set(positions.values()), {2})

    def test_static_short_deadline_control_matches_the_adaptive_schedule(self):
        self.assertEqual((PIN4.live, PIN4.size, PIN4.switches), (8, 4, ("--full-refill",)))
        self.assertEqual((PIN4.backlog, PIN4.wait, PIN4.total),
                         (AUTO16.backlog, AUTO16.wait, AUTO16.total))
        for a, b in zip(schedule("deadline",6), schedule("pin4",6), strict=True):
            self.assertEqual((a[0].case.loads, a[0].case.ms, a[0].case.deadline, a[0].server, a[2:]),
                             (b[0].case.loads, b[0].case.ms, b[0].case.deadline, b[0].server, b[2:]))

    def test_paired_median_and_ratio_of_medians_have_different_denominators(self):
        rows = []
        for i, (redis,fixed) in enumerate([(99,98),(70,90),(80,80)]):
            for mode,value in (("redis",redis),("fixed",fixed),("feedback",70)):
                rows.append(dict(case="rate100", interval="steady", policy="auto16",
                                 server=mode,rep=i+1,load=100,measured_ms=1000,offered=100,
                                 goodput=value,p99_us=None if i==0 and mode=="feedback" else 200))
        fixed,feedback = differences(rows)
        self.assertEqual((fixed["wins"],fixed["losses"],fixed["ties"]), (1,1,1))
        self.assertEqual((fixed["delta_s"],fixed["pct_of_redis"]), (0,112.5))
        self.assertIsNone(feedback["delta_p99_us"])
        with self.assertRaises(ValueError):
            list(differences(rows[:-1]))
        rows[0]["offered"] += 1
        with self.assertRaises(ValueError):
            list(differences(rows))

    def test_exclude_warmup_and_separate_burst_recovery(self):
        phases=[dict(phase=i,ms=1000,goodput=v,p99_us=200,limited=0,timeouts=0)
                for i,v in enumerate([1,175000,174999])]
        t=dict(case="long200",phases=phases,engine="redis",rep=1)
        self.assertEqual(intervals(t),{"steady":[1,2]})
        bins=list(seconds(t))
        self.assertEqual([b["meets_target"] for b in bins],[1,0])
        short=list(seconds(dict(t,case="longtight")))
        self.assertEqual([(b["target"],b["meets_target"]) for b in short],[(95000,1)]*2)
        sample=dict(case="long200",server="redis",interval="steady",policy="auto16",rep=1,
                    goodput=174999.5,measured_ms=2000,p99_us=200,unsent=0,recovery_ms=None)
        summary,=summaries([sample],bins)
        self.assertEqual((summary["seconds_met"],summary["runs_met"],summary["worst_second"]),
                         (1,0,174999))
        with self.assertRaises(ValueError):
            list(summaries([sample],bins[1:]))
        self.assertEqual(intervals(dict(case="burst")),
                         {"before":[1],"overload":[2,3],"return":[4],"settled":[5]})


if __name__ == "__main__":
    unittest.main()
