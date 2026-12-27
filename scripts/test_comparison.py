"""Fast checks of the comparison accounting, without sockets or databases."""
import unittest

from compare import Case, check
from compare_report import combined, recovery


class ComparisonTests(unittest.TestCase):
    def test_skipped_starts_and_late_replies(self):
        case = Case("burst", "sample", (40,), ms=100)
        client = dict(verified_hits=2, verified_misses=1, unanswered=0, sum_worker_peaks=3)
        server = dict(received=3, completed=3, db_hits=2, db_misses=1)
        row = dict(phase=0, load=40, ms=100, offered=4, sent=3, hits=1, misses=1,
                   useful_bytes=4096, late=1, timeouts=1, rejected=0, unsent=0,
                   limited=1, goodput=20)
        check(case, "redis4", client, server, [row], [row])
        with self.assertRaises(ValueError):
            check(case, "redis", client, server, [row], [row])
        with self.assertRaises(ValueError):
            check(case, "redis4", client, server | dict(db_hits=1), [row], [row])
        with self.assertRaises(ValueError):
            check(case, "redis4", client | dict(sum_worker_peaks=33), server, [row], [row])
        check(case, "redis", client | dict(peak_live_per_stream=4), server,
              [row], [row], matched=True)
        with self.assertRaises(ValueError):
            check(case, "redis", client | dict(peak_live_per_stream=5), server,
                  [row], [row], matched=True)
        # Counting the late response again as a timely hit must fail.
        invalid = row | dict(hits=2, useful_bytes=8192, goodput=30, timeouts=0)
        with self.assertRaises(ValueError):
            check(case, "redis4", client, server, [invalid], [invalid])

    def test_recovery_needs_two_consecutive_good_intervals_after_burst(self):
        ps = [{}, dict(goodput=20000, p99_us=100), {}, dict(start_ms=3000)]
        bins = [dict(ms=100, start_ms=2900+100*i, p99_us=p99, goodput=19000)
                for i, p99 in enumerate((10, 250, None, 249, 251, 90, 90))]
        self.assertIsNone(recovery(ps, bins[:-1]))
        self.assertEqual(recovery(ps, bins), 600)
        bins[2]["p99_us"] = 250
        self.assertEqual(recovery(ps, bins), 200)
        bins[1]["goodput"] = 18999
        self.assertEqual(recovery(ps, bins), 300)

    def test_average_within_repetition_before_median(self):
        phases = {("linked", "uring", i):
                  [dict(goodput=g, offered=50000) for g in (0, a, b)]
                  for i, (a, b) in enumerate([(1, 10), (9, 2), (10, 10)])}
        result, = combined(phases)
        self.assertEqual((result["low"], result["goodput"], result["high"]), (5.5, 5.5, 10))


if __name__ == "__main__":
    unittest.main()
