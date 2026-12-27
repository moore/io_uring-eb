"""Protocol checks for the application example, without sockets or io_uring."""

import csv
from contextlib import redirect_stdout
import gzip
from io import BytesIO, StringIO
import json
from pathlib import Path
import struct
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from examples import retire
from examples.retire import Connection, Reply, write_snapshot


def frame(ident, status, value=b""):
    return struct.pack("!QBI", ident, status, len(value)) + value


class ExampleTests(unittest.TestCase):
    def setUp(self):
        clock = patch.object(retire, "monotonic_ns", return_value=0)
        connect = patch.object(retire.socket, "create_connection")
        self.clock = clock.start()
        self.addCleanup(clock.stop)
        self.connect = connect.start()
        self.addCleanup(connect.stop)

    def client(self, data, read_ns=0):
        source = BytesIO(data)

        def read(buf):
            self.clock.return_value += read_ns
            return source.readinto(buf[:3])

        stream = Mock()
        stream.recv_into.side_effect = read
        self.connect.return_value = stream
        return Connection()

    def test_out_of_order_fragmented_replies_and_repeated_keys(self):
        wire = (frame(3, 0, b"val") + frame(2, 1) + frame(1, 0, b"val")
                + frame(5, 0) + frame(4, 2))
        with self.client(wire) as db:
            hit = Reply("hit", b"val")
            self.assertEqual(db.get_many([7, 99, 7]), [hit, Reply("miss"), hit])
            self.assertEqual(db.get_many([6, 8]), [Reply("rejected"), Reply("hit", b"")])
            db.stream.close.assert_not_called()
        self.connect.assert_called_once()
        db.stream.close.assert_called_once()
        sends = db.stream.sendall.call_args_list
        self.assertEqual([len(c.args[0]) for c in sends], [3 * 26, 2 * 26])
        frames = struct.iter_unpack("!QQHQ", b"".join(c.args[0] for c in sends))
        self.assertEqual(list(frames), [(i, 2000, 8, k) for i, k in enumerate([7, 99, 7, 6, 8], 1)])

    def test_timeout_applies_to_whole_batch_including_the_last_bytes(self):
        # The eleventh and last read crosses the 2 ms deadline.
        db = self.client(frame(1, 0, b"x") + frame(2, 1), read_ns=185_000)
        with self.assertRaises(TimeoutError):
            db.get_many([1, 2])
        db.stream.close.assert_called_once()
        timeouts = [c.args[0] for c in db.stream.settimeout.call_args_list]
        self.assertGreater(timeouts[0], timeouts[-1])
        self.assertEqual(db.stream.recv_into.call_count, 11)

    def test_bad_ids_status_lengths_or_eof_discard_stream(self):
        for data in [frame(0, 1), frame(3, 1), frame(1, 1) * 2, frame(1, 3),
                     frame(1, 1, b"x"), struct.pack("!QBI", 1, 0, retire.MAX_BODY + 1),
                     frame(1, 0, b"partial")[:-1]]:
            with self.subTest(data=data):
                db = self.client(data)
                with self.assertRaises((ValueError, ConnectionError)):
                    db.get_many([7, 9])
                db.stream.close.assert_called_once()

    def test_invalid_input_sends_no_bytes(self):
        with self.client(b"") as db:
            for keys, budget in [([], 20), ([7] * 17, 20), ([0], 0), ([-1], 20), ([2**64], 20)]:
                with self.assertRaises(ValueError):
                    db.get_many(keys, budget)
            db.stream.sendall.assert_not_called()

    def test_snapshot_mapping_preserves_bytes_and_refuses_overwrite(self):
        with TemporaryDirectory() as work:
            path = Path(work) / "snapshot"
            with self.assertRaises(ValueError):
                write_snapshot(path, {8: "text"})
            write_snapshot(path, {2**64 - 1: b"\0\xff", 11: b"", 7: b"123"})
            with self.assertRaises(FileExistsError):
                write_snapshot(path, {1: b"replacement"})
            self.assertEqual((path / "records.bin").read_bytes(), b"\0\xff123")
            index = (path / "index.bin").read_bytes()
            self.assertEqual(index[:8], b"UKV1IDX\n")
            self.assertEqual(list(struct.iter_unpack("!QQI", index[8:])),
                             [(2**64 - 1, 0, 2), (11, 2, 0), (7, 2, 3)])


class PresetArchiveTests(unittest.TestCase):
    def test_demo_accounting_and_summaries_match_all_recorded_runs(self):
        path = retire.ROOT / "results/retirement"
        with (path / "preset.csv").open() as f:
            rows = list(csv.DictReader(f))
        with gzip.open(path / "preset.jsonl.gz") as f:
            runs = [json.loads(line) for line in f]
        self.assertEqual(len(rows), 28)
        self.assertEqual(len(runs), len(rows))
        for row, run in zip(rows, runs):
            with self.subTest(placement=run["placement"], pair=run["pair"], target=run["target_us"]):
                phases, server = run["phases"], run["server"]
                with redirect_stdout(StringIO()):
                    retire.report(phases, server)
                for key in ("placement", "pair", "position", "target_us"):
                    self.assertEqual(row[key], str(run[key]))
                self.assertEqual(server["controller"]["target_us"], run["target_us"])
                self.assertEqual([p["offered"] for p in phases], [20_000, 450_000, 20_000])
                spike = phases[1]
                self.assertEqual(int(row["spike_timely"]), spike["hits"] + spike["misses"])
                self.assertEqual(float(row["spike_timely_p99_us"]), spike["p99_us"])
                for key in ("limited", "timeouts", "rejected", "unsent", "late"):
                    self.assertEqual(int(row["spike_" + key]), spike[key])
                drops = int(row["run_dropped_full"])
                self.assertEqual(drops, server["stats"]["dropped_full"])
                self.assertEqual(drops, run["client"]["unanswered"])
