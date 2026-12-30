#!/usr/bin/env python3
"""Build real UKVLSM1 files. Derive expected answers from the input, before search."""
import argparse
import json
import random
import subprocess
import tempfile
from pathlib import Path

PAGE = 4096


def pattern(key, n):
    state = key + 1
    out = bytearray()
    while len(out) < n:
        state = (state * 6364136223846793005 + 1442695040888963407) % (1 << 64)
        out.extend(state.to_bytes(8, "little"))
    return out[:n]


def corpus(folder, builder):
    random_source = random.Random(0x554B56)
    tests = []

    def query(db, key, answer):
        assert 0 < len(key) <= 256
        tests.append(f"{db} {key.hex()} {answer}\n")

    def build(db, *args):
        subprocess.run([builder, "lsm-build", folder / db, *map(str, args)], check=True)

    for tables in (1, 2, 4, 8):
        name = f"num-{tables}"
        n = 4096
        build(name, "--records", n, "--tables", tables, "--bytes", 16)
        # The first two are also used for the controlled two-lane test.
        keys = [0, 3879, 1, 126, 253, 254, 255, 509, 510, 511, n - 1, n, 2**64 - 1]
        keys += random_source.sample(range(n + 1024), 192)
        for k in dict.fromkeys(keys):
            query(name, k.to_bytes(8, "big"), "+" + pattern(k, 16).hex() if k < n else "miss")

    # At the row limit the first page holds 254 entries and there are
    # exactly 4096 further index pages. Include the partial final page.
    maximum = (1 << 20) - 1
    build("maximum", "--records", maximum, "--tables", 1, "--bytes", 0)
    for k in (0, 253, 254, 255, 509, 510, maximum // 2, maximum - 2, maximum - 1, maximum):
        query("maximum", k.to_bytes(8, "big"), "+" if k < maximum else "miss")

    def binary(name, runs, keys):
        args = []
        for i, run in enumerate(runs):
            path = folder.parent / f"{name}-{i}.jsonl"
            rows = list(run.items())
            random_source.shuffle(rows)
            with path.open("w") as f:
                for k, v in rows:
                    print(json.dumps({"key": k.hex(), "value": None if v is None else v.hex()}),
                          file=f)
            args.extend(["--run", path])
        build(name, *args)
        model = {}
        for run in reversed(runs):
            model.update(run)
        for k in dict.fromkeys(keys):
            if k not in model:
                answer = "miss"
            elif model[k] is None:
                answer = "delete"
            else:
                answer = "+" + model[k].hex()
            query(name, k, answer)

    old = {b"\0": b"shadowed", b"deleted": b"gone", b"revived": None,
           b"\xff": bytes(range(256)) * 16, b"unmodified": b"old"}
    new = {b"\0": b"new", b"deleted": None, b"revived": b"", b"\0\0": b"\0",
           b"\0" * 8: b"\xff\x00", b"\0" * 9: b"9", b"\xff" * 256: b"max"}
    binary("versions", [new, {}, old, {}],
           [*new, *old, b"\x00" * 3, b"\xff" * 255, b"\xff" * 255 + b"\xfe", b"absent"])
    binary("empty", [{}, {}], [b"a", b"\0"])
    # Exercise every key length, many embedded NULs, and ordered prefix ties.
    lengths = {b"\0" * i: i.to_bytes(2, "big") for i in range(1, 257)}
    binary("lengths", [lengths], [*lengths, b"\0" * 255 + b"\x01"])

    # All eight runs share the first 254 bytes of every key, on both sides
    # of a page boundary. Force a deep old hit, a deletion and many misses.
    def collision(i):
        return b"abcdefgh" + bytes(246) + i.to_bytes(2, "big")

    runs = [{collision(j * 16 + i): bytes([i, j % 256]) for j in range(777)}
            for i in range(8)]
    runs[0][collision(254 * 16 + 7)] = None
    indexes = [0, 1, 125, 252, 253, 254, 255, 256, 509, 510, 511, 765, 766, 775, 776]
    binary("collisions", runs, [collision(j * 16 + i) for j in indexes for i in (0, 3, 7, 8)]
           + [b"abcdefgh", collision(65535), collision(12)[:-1]])

    # Bypass the server's up-front validation to test fail-closed transitions.
    source = (folder / "num-1").read_bytes()
    data_start = PAGE * (1 + 17)
    assert int.from_bytes(source[PAGE+8:PAGE+12], "big") == 4096
    assert len(source) == data_start + 4096 * 32
    # Simulate truncation after the header was validated. Only 11 bytes of
    # the first requested candidate remain. This case is driven in guest.c.
    (folder / "truncated").write_bytes(source[:data_start + 11])
    for name, off, replacement in [
        ("cycle", PAGE, PAGE.to_bytes(8, "big")),
        ("reserved", PAGE + 12, b"\x80"),
        ("bad-rows", PAGE + 8, b"\xff" * 4),
        ("bad-offset", PAGE + 40, b"\xff" * 8),
        ("bad-key", data_start, b"\x01\x01"),
        ("bad-flag", data_start + 2, b"\x02"),
        ("bad-prefix", data_start + 8, b"\x01"),
        ("bad-length", data_start + 4, b"\x80"),
    ]:
        data = bytearray(source)
        data[off:off + len(replacement)] = replacement
        (folder / name).write_bytes(data)
        query(name, bytes(8), "corrupt")
    return tests


def generate(build, builder, oracle):
    out = build / "data"
    out.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=build) as work:
        folder = Path(work) / "data"
        folder.mkdir()
        tests = corpus(folder, builder)
        with (folder / "cases").open("w") as f:
            print(len(tests), file=f, flush=True)
            subprocess.run([oracle], input="".join(tests), text=True,
                           cwd=folder, stdout=f, check=True)
        names = sorted(p.name for p in folder.iterdir())
        for name in names:
            (folder / name).replace(out / name)
        (build / "corpus").write_text("\n".join(names) + "\n")
    print(f"Host checked {len(tests)} searches in {len(names) - 2} snapshots", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("build", type=Path)
    parser.add_argument("builder", type=Path)
    parser.add_argument("oracle", type=Path)
    args = parser.parse_args()
    generate(args.build.resolve(), args.builder.resolve(), args.oracle.resolve())
