"""Build benchmark clients in isolated copies of the GitHub checkpoint."""
import shutil
import subprocess
import tarfile
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
WORK = ROOT / "target/read-path"
REF = "eb196045dded4b2f95903339b75b169ecad88972577065848aae87d352e98c44"


def build(which):
    dest = WORK / "base"
    dest.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=WORK) as tmp:
        project = Path(tmp)
        with subprocess.Popen(["git", "archive", REF, "Cargo.toml", "Cargo.lock", "build.rs",
                               "src", "lsm-reader"], cwd=ROOT, stdout=subprocess.PIPE) as proc:
            with tarfile.open(fileobj=proc.stdout, mode="r|") as archive:
                archive.extractall(project, filter="data")
            assert proc.wait() == 0
        if which == "redis":
            from zipfile import ZipFile
            with ZipFile(ROOT / "experiments/redis-why-7cddb366/measurements.zip") as z:
                (project / "src/resp.rs").write_bytes(z.read("resp.rs"))
            patch = ROOT / "experiments/uring-bpf/perf/resp.patch"
        elif which == "pattern":
            patch = HERE / "client.patch"
        else:
            patch = None
        if patch:
            subprocess.run(["patch", "-s", "-p1", "-i", patch], cwd=project, check=True)
        # An archive of the base revision has older timestamps than an
        # already-built patched client in the shared target directory.
        (project / "src/main.rs").touch()
        target = WORK / "client-build"
        subprocess.run(["cargo", "build", "--offline", "--release", "--locked", "--target-dir",
                        target], cwd=project, check=True)
        name = {"redis": "bench-redis", "pattern": "bench-pattern", "base": "uring-kv"}[which]
        shutil.copy2(target / "release/uring-kv", dest / name)


if __name__ == "__main__":
    import sys
    for name in sys.argv[1:] or ("base", "redis", "pattern"):
        if name not in ("base", "redis", "pattern"):
            raise ValueError(name)
        build(name)
