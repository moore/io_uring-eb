"""Verify the checked-in archive and regenerate the published results offline."""
from hashlib import sha256
from pathlib import Path
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
OUT = HERE / "results"


def main():
    bundle = OUT / "measurements.zip"
    digest = sha256(bundle.read_bytes()).hexdigest()
    if digest != (OUT / "measurements.sha256").read_text().split()[0]:
        raise ValueError("measurement archive digest mismatch")
    with tempfile.TemporaryDirectory() as tmp:
        dest = Path(tmp)
        subprocess.run([sys.executable, "-B", HERE/"report.py", "--out", dest], check=True)
        subprocess.run([sys.executable, "-B", HERE/"dashboard.py", dest], check=True)
        expected = sorted([*OUT.glob("*.csv"), OUT / "index.html"])
        if len(expected) != 7 or sorted(p.name for p in expected) != sorted(p.name for p in dest.iterdir()):
            raise ValueError("missing or unexpected report file")
        for src in expected:
            if src.read_bytes() != (dest / src.name).read_bytes():
                raise ValueError(f"replay differed in {src.name}")
        print(f"Reproduced all six CSV files and the self-contained report. SHA-256 {digest}")


if __name__ == "__main__":
    main()
