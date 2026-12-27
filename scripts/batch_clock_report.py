#!/usr/bin/env python3
"""Validate the isolated io_uring clock experiment and print paired costs."""
import argparse
import csv
from pathlib import Path
from statistics import median

MODES = ("Plain", "PerGet", "PerBatch", "CoarseBatch", "PerTenThousand")


def costs(path):
    with path.open() as stream:
        rows = list(csv.DictReader(stream))
    if len(rows) != 50:
        raise ValueError("expected ten rotations of five treatments")
    trials = {m: [] for m in MODES}
    for i, row in enumerate(rows):
        rep, position = divmod(i, len(MODES))
        offset = position if rep < len(MODES) else len(MODES)-1-position
        mode = MODES[(rep+offset) % len(MODES)]
        reads, batch = int(row["reads"]), int(row["width"])
        clocks = dict(Plain=0, PerGet=reads, PerBatch=10000,
                      CoarseBatch=10000, PerTenThousand=16)
        if ((int(row["rep"]), int(row["position"]), row["mode"]) != (rep+1, position+1, mode)
                or (reads, batch) != (160000, 16)
                or int(row["timestamps"]) != clocks[mode] or int(row["elapsed_ns"]) <= 0):
            raise ValueError(f"invalid timing record {i+1}")
        trials[mode].append(int(row["elapsed_ns"])/reads)
    for mode, runs in trials.items():
        delta = [t-b for t,b in zip(runs, trials["Plain"], strict=True)]
        yield dict(mode=mode, runs=len(runs), ns_per_read=median(runs),
                   paired_delta_ns=median(delta), min_delta_ns=min(delta), max_delta_ns=max(delta))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    opts = parser.parse_args()
    for row in costs(opts.input):
        print("{mode:16}  {ns_per_read:8.2f} ns/read   mean-cost difference per run "
              "{paired_delta_ns:+8.2f} ns median   [{min_delta_ns:+8.2f}, {max_delta_ns:+8.2f}]".format(**row))


if __name__ == "__main__":
    main()
