import unittest
from tune import CASES, placement
from tune_report import compare, report


class Comparison(unittest.TestCase):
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

    @staticmethod
    def group(rates):
        return {seed: (dict(timely=rate, p99_us=20, timeout_pct=0, cores=1, startup_ms=5),
                       dict(seed=seed, client_sha="abc", name="fan", case=CASES["fan"],
                            cpus=[[0], [2]], kernel="x", records=4096, ms=1000))
                for seed, rate in enumerate(rates)}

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
        b[0][1]["client_sha"] = "different"
        with self.assertRaises(ValueError):
            compare(a, b)
        with self.assertRaises(ValueError):
            compare(a, self.group([100]))
