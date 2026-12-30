"""Check the recorded read-path experiments offline in a temporary directory."""

import csv
import hashlib
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from zipfile import ZipFile


EVIDENCE = Path(__file__).with_name("evidence.zip")
SHA256 = "f71039b223241e41c22061a0364e49130f75ebde7eb117890e3a3830bed558ac"
CHECKS = (
    "warm-index/audit.py",
    "mapped-search/audit.py",
    "mapped-search/hole_audit.py",
    "userspace-page-handling/verify.py",
    "locked-page-lifecycle/verify.py",
    "memlock-over-ram/verify.py",
    "explicit-locking/verify.py",
    "unlocked-mmap/verify.py",
)


def report_first_pages(trials):
    # Count each input stream once. Search requests page zero on each table visit.
    with trials.open(newline="") as source:
        rows = [
            row for row in csv.DictReader(source)
            if row["width"] == "16" and row["variant"] == "tuned_file"
        ]
    lookups = sum(int(row["count"]) for row in rows)
    first = sum(int(row["tables"]) for row in rows)
    pages = sum(int(row["logical_index_pages"]) for row in rows)
    print(
        f"Across {lookups:,} searches, first pages account for "
        f"{first:,}/{pages:,} index visits ({first / pages:.1%}). "
        f"Other pages average {(pages - first) / lookups:.3f} visits per search."
    )


def main():
    # The archive contains executable checks. Verify the exact input first.
    with EVIDENCE.open("rb") as source, TemporaryDirectory() as work:
        if hashlib.sha256(source.read()).hexdigest() != SHA256:
            raise SystemExit("The evidence archive differs from the recorded version.")
        source.seek(0)
        with ZipFile(source) as archive:
            archive.extractall(work)
            for name in CHECKS:
                script = Path(work) / name
                print(f"Checking {name}", flush=True)
                # The original checkers use assertions and regenerate some CSVs.
                subprocess.run(
                    [sys.executable, "-I", "-B", script.name],
                    cwd=script.parent,
                    check=True,
                )
            tables = [name for name in archive.namelist() if name.endswith(".csv")]
            for name in tables:
                if (Path(work) / name).read_bytes() != archive.read(name):
                    raise SystemExit(f"Replay changed {name}")
            report_first_pages(Path(work) / "mapped-search" / "trials.csv")
    print(f"All {len(CHECKS)} checks passed. All {len(tables)} CSV files match.")


if __name__ == "__main__":
    main()
