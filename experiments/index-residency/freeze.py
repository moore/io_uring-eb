"""Bundle only the measurements, plans and patches for the measured releases."""
import argparse
import difflib
import io
import json
import os
from pathlib import Path
import subprocess
import tarfile
from zipfile import ZipFile, ZipInfo, ZIP_DEFLATED

from bench import ROOT, WORK, sha, redis_binary
from clients import REF


def checkpoint():
    files = ["src", "tests", "lsm-reader", "build.rs", "Cargo.toml", "Cargo.lock"]
    blob = subprocess.check_output(["git", "archive", REF, *files], cwd=ROOT)
    with tarfile.open(fileobj=io.BytesIO(blob)) as tar:
        return {f.name:tar.extractfile(f).read().decode() for f in tar if f.isfile()}


def patch(sources, old):
    new = {f.relative_to(sources).as_posix():f.read_text() for f in sources.rglob("*") if f.is_file()}
    assert old.keys() <= new.keys()
    assert all(p.startswith(("src/", "tests/", "lsm-reader/")) or p in old for p in new)
    return "".join(line for path in sorted(new) for line in difflib.unified_diff(
        old.get(path,"").splitlines(True), new[path].splitlines(True),
        "a/"+path if path in old else "/dev/null", "b/"+path))


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("out",type=Path)
    ap.add_argument("studies",nargs="+")
    args=ap.parse_args()
    ref=checkpoint()
    versions = ["base/uring-kv","base/bench-pattern","base/bench-redis","fixed/uring-kv",
                "next/uring-kv","next/lab","chosen/uring-kv","chosen/uring-ebpf"]
    if "polling" in args.studies:
        versions.append("chosen/lab")
    manifest = dict(checkpoint=REF, binaries={v:sha(WORK/v) for v in versions},
                    rustc=subprocess.check_output(["rustc","-V"],text=True).strip())
    manifest["binaries"]["redis-server"] = sha(redis_binary(os.environ.get("REDIS_SERVER"))[0])
    with ZipFile(args.out, "x") as z:
        def store(name, data):
            z.writestr(ZipInfo(name), data, compress_type=ZIP_DEFLATED)
        for d in ("fixed","next","chosen"):
            store(f"source/{d}.patch", patch(WORK/d/"source", ref))
        store("manifest.json",json.dumps(manifest,indent=2))
        for suite in args.studies:
            assert suite.isidentifier()
            root=WORK/suite
            plan=(root/"plan.json").read_bytes()
            count=len(json.loads(plan))
            files=["plan.json"]
            if suite.startswith("kvm"):
                files+=["meta.json","host-io.csv","init.rs"]
                assert b"UKV_PERF PASS" in (root/"console.log").read_bytes()
            elif (root/"meta.json").exists():
                files.append("meta.json")
            trials=sorted(root.glob("trial-*.json.gz"))
            assert len(trials)==count
            for name in files+[p.name for p in trials]:
                store(f"{suite}/{name}",(root/name).read_bytes())


if __name__=="__main__":
    main()
