"""Small host-side checks for the experiment plan and the independent oracle."""
from collections import Counter
from copy import deepcopy
import unittest

import results
from run import matrix


class SearchTest(unittest.TestCase):
    def test_order(self):
        # A complete rotation gives each pair both possible orders.
        for n in (2, 4, 6, 8):
            names = results.PATHS[:n]
            plan = list(matrix(names, [1], [8], ["off"], n, 4096, False, [20]))
            follows = Counter()
            slots = Counter()
            for i in range(n):
                order = [x["variant"] for x in plan[n*i:n*(i+1)]]
                follows.update(zip(order, order[1:]))
                slots.update(enumerate(order))
            self.assertEqual(len(follows), n*(n-1))
            self.assertEqual(len(slots), n*n)
            self.assertEqual(set(follows.values()) | set(slots.values()), {1})

    def test_driver(self):
        rust = results.path("rust-file-ring")
        self.assertEqual((rust["program"], rust["flags"]), ("", 5))
        self.assertEqual(results.path("tuned-file-ring")["program"], "tuned_file")
        self.assertEqual(results.path("tuned-both")["flags"], 3)
        with self.assertRaises(ValueError):
            results.path("unknown")

    def test_depth(self):
        self.assertEqual(results.depth(1, 253), (1, 1))
        # The first key on page 1 follows pages 0, 9, 5, 3, 2, 1.
        self.assertEqual(results.depth(1, 254), (6, 1))
        # A high miss sees page zero then page two of each 512-row run.
        self.assertEqual(results.depth(8, 4096), (16, 8))
        self.assertEqual([results.probes(k) for k in (0, 127, 16, 4, 1)], [1, 3, 6, 8, 10])

    def test_schedule(self):
        # Sixteen independent first-page hits, repeated 256 times. A group
        # takes two submissions, one entry, and three callbacks of 16 events.
        c = next(matrix(["tuned-file"], [16], [1], ["off"], 1, 4096, True, [20]))
        v = dict(cpu=2, storage=[[0, 0], [0, 0]], verified=4096, elapsed_ns=5000000,
                 checksum=results.oracle(1, 42, 4096, 0, 0)[0], jit=1, before=None, after=None,
                 stats=dict(keys=4096, pages=4096, tables=4096, submissions=512,
                            entries=256, callbacks=768, idle=0))
        checked = results.check(dict(config=c, lookup=v), "unit", 0)
        self.assertEqual(checked["callbacks"], 3/16)
        for path, bad in [(("stats", "pages"), 4095), (("stats", "callbacks"), 1280),
                          (("stats", "submissions"), 511), (("stats", "entries"), 512),
                          (("storage", 1), [0, 1]), (("verified",), 4095), (("jit",), 0)]:
            broken = deepcopy(v)
            target = broken if len(path) == 1 else broken[path[0]]
            target[path[-1]] = bad
            with self.subTest(path=path), self.assertRaises(ValueError):
                results.check(dict(config=c, lookup=broken), "unit", 0)


if __name__ == "__main__":
    unittest.main()
