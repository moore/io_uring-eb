"""Protocol checks for the application example, without sockets or io_uring."""

from contextlib import redirect_stdout
from io import BytesIO, StringIO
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

    def test_multiple_naks_cut_once_and_new_groups_share_one_deadline(self):
        data = frame(4, 2) + frame(3, 1) + frame(2, 2) + frame(1, 1)
        data += b"".join(frame(i, 1) for i in range(5, 21))
        with self.client(data, read_ns=1000) as db:
            self.assertEqual(db.get_many([1, 2, 3, 4]),
                             [Reply("miss"), Reply("rejected")] * 2)
            self.assertEqual(db.window, 3)
            self.assertEqual(db.get_many(range(16)), [Reply("miss")] * 16)
            self.assertEqual(db.window, 4)
            sends = [list(retire.QUERY.iter_unpack(call.args[0]))
                     for call in db.stream.sendall.call_args_list]
            self.assertEqual(list(map(len, sends)), [4, 3, 3, 3, 3, 3, 1])
            self.assertEqual([q[0] for group in sends for q in group], list(range(1, 21)))
            budgets = [group[0][1] for group in sends[1:]]
            self.assertEqual(budgets[0], 2000)
            self.assertTrue(all(a > b for a, b in zip(budgets, budgets[1:])))

    def test_unsent_id_in_a_later_group_cannot_be_acknowledged(self):
        with self.client(frame(1, 2) + frame(3, 1)) as db:
            self.assertEqual(db.get_many([7]), [Reply("rejected")])
            self.assertEqual(db.window, 1)
            with self.assertRaises(ValueError):
                db.get_many([7, 8])
            db.stream.close.assert_called_once()

    def test_smaller_groups_do_not_restart_the_deadline(self):
        db = self.client(frame(1, 2) + frame(2, 1) + frame(3, 1) + frame(4, 1),
                         read_ns=250_000)
        self.assertEqual(db.get_many([7]), [Reply("rejected")])
        # Each header needs 1.25 ms in five fragments. Only one group
        # will finish within the 2 ms shared by the three new GETs.
        with self.assertRaises(TimeoutError):
            db.get_many([2, 3, 4])
        sent = [retire.QUERY.unpack(call.args[0])[:2]
                for call in db.stream.sendall.call_args_list]
        self.assertEqual(sent, [(1, 2000), (2, 2000), (3, 750)])
        db.stream.close.assert_called_once()

    def test_bad_ids_status_lengths_or_eof_discard_stream(self):
        for data in [frame(0, 1), frame(3, 1), frame(1, 1) * 2, frame(1, 3),
                     frame(1, 1, b"x"), frame(1, 2, b"x"),
                     struct.pack("!QBI", 1, 0, retire.MAX_BODY + 1),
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


class ReportTests(unittest.TestCase):
    def test_busy_boundary_and_drain_share_a_clock_read(self):
        phase = dict(target=20_000, local_rejected=91, rtt_rejected=7, sent=10_003, hits=10_000, misses=1,
                     rejected=1, timeouts=1, late=1, late_naks=1, unanswered=0,
                     window_wait_pct=42.25, answer_p99_us=450)
        blocked = dict(phase, local_rejected=0, rtt_rejected=0, sent=0, hits=0, misses=0, rejected=0, timeouts=0,
                       late=0, late_naks=0, window_wait_pct=100, answer_p99_us=None)
        client = dict(naks=2, local_rejected=91, rtt_rejected=7, unanswered=0, window_cuts=1, window_increases=1,
                      nak_delays=1, timeout_delays=0, probe_recoveries=0, rtt_recoveries=2,
                      final_min_window=9, verified_hits=10_000, verified_misses=1)
        summary = dict(
            stats=dict(admitted=10_001, received=10_003, rejected_full=2,
                       naks_sent=2, naks_canceled=0,
                       io_errors=0, framing_errors=0, canceled=0),
            admission=dict(retired=10_001, outstanding=0, drains=1, count_windows=1,
                           clock_reads=3, estimated_total_us=100_010, target_us=700,
                           initial=32, lowest=32, highest=34, limit=34, increases=1, decreases=0),
        )
        with redirect_stdout(StringIO()) as output:
            retire.report([phase, blocked], summary, client)
        self.assertIn("Local counts", output.getvalue())
        self.assertIn("7 of them", output.getvalue())
        self.assertIn("2 low RTT estimates", output.getvalue())
        self.assertIn("42.25%", output.getvalue())
        self.assertIn("100.00%", output.getvalue())
        self.assertIn("99.98%", output.getvalue())
        self.assertIn("450.0 µs", output.getvalue())
        self.assertIn("2 NAKs including late replies", output.getvalue())
        self.assertIn("3 policy clock reads", output.getvalue())
        self.assertIn("10.0 µs", output.getvalue())
        with self.assertRaises(RuntimeError):
            retire.report([phase], summary, dict(client, naks=1))
        with self.assertRaises(RuntimeError), redirect_stdout(StringIO()):
            retire.report([dict(phase, rtt_rejected=92)], summary, dict(client, rtt_rejected=92))
        for changes in [dict(target=10_000), dict(local_rejected=0), dict(rtt_rejected=0),
                        dict(target=10_050), dict(late=0), dict(late_naks=0),
                        dict(hits=9_999), dict(window_wait_pct=101)]:
            with self.subTest(changes=changes), self.assertRaises(RuntimeError), redirect_stdout(StringIO()):
                retire.report([dict(phase, **changes)], summary, client)
        summary["admission"]["clock_reads"] += 1
        with self.assertRaises(RuntimeError):
            retire.report([phase], summary, client)
