"""Accounting checks for the two-host GET test, without requiring SSH."""
import unittest

from remote_bench import summarize


class RemoteBenchmark(unittest.TestCase):
    def setUp(self):
        # Two identical phases. One of four GETs is late and one refused.
        phase = dict(kind="phase", ms=1000, offered=5, sent=4, generator_late=1, suppressed=0,
                     local_rejected=0, hits=2, misses=0, useful_bytes=256, late=1,
                     unanswered=1, offered_rate=5, send_rate=4, goodput=2,
                     answer_p99_us=2140, wire_answer_p99_us=2120)
        client = dict(kind="client", demand="poisson", schedule_id="sample", sent_per_generator=[3, 5],
                      timing="scheduled_arrival_to_reply", verified_hits=6, verified_misses=0,
                      unanswered=2, run_cpu_us=400, elapsed_us=100)
        stats = dict(received=8, completed=6, admitted=6, sent_frames=6, sent_bytes=6 * 141,
                     rejected_full=2, expired_on_arrival=0, framing_errors=0, io_errors=0, canceled=0)
        self.data = dict(rows=[client, phase.copy(), phase], cpu_pct=[40, 30, 10, 20, 35],
                         hello=dict(tuning=dict(queries=2)), server=dict(stats=stats))

    def test_hits_only_counts_payload_and_frame_separately(self):
        self.data["network"] = dict(tx_bytes=1_250_000, rx_bytes=250_000, duration_ns=100_000_000)
        row = summarize(self.data, 128, 0, 5, 12)
        self.assertEqual(row["verified_both_phases"], 6)
        self.assertEqual(row["timely"], 2)
        self.assertEqual(row["p99_us"], 2140)
        self.assertEqual(row["deadline_miss_pct"], 50)
        self.assertEqual(row["payload_mbps"], 0.002048)
        self.assertEqual((row["busiest_query_pct"], row["busiest_writer_pct"]), (30, 35))
        self.assertEqual((row["tx_mbps"], row["rx_mbps"]), (100, 20))

    def test_128_byte_test_rejects_wrong_payload_size(self):
        self.data["rows"][2]["useful_bytes"] = 2 * 141
        with self.assertRaisesRegex(ValueError, "timely value bytes"):
            summarize(self.data, 128, 0, 5, 12)

    def test_generator_placement_is_distinct_from_server_cpu_stats(self):
        self.data["generator_cpus"] = "1-3"
        row = summarize(self.data, 128, 0, 5, 12)
        self.assertEqual(row["generators"], 2)
        self.assertEqual(row["generator_cpus"], "1-3")
        self.assertEqual(row["receiver_cpu_pct"], 40)
        self.assertEqual((row["run_min_generator_sends"], row["run_max_generator_sends"]), (3, 5))

    def test_only_control_accepts_misses(self):
        self.data["rows"][0].update(verified_hits=5, verified_misses=1)
        self.data["rows"][1].update(hits=1, misses=1, useful_bytes=128)
        self.data["server"]["stats"]["sent_bytes"] -= 128
        with self.assertRaisesRegex(ValueError, "expected hits only"):
            summarize(self.data, 128, 0, 5, 12)
        row = summarize(self.data, 128, 20, 5, 12)
        self.assertNotIn("tx_mbps", row)

    def test_device_totals_cover_warmup_and_measurement(self):
        client = self.data["rows"][0]
        client.update(virtual_clients=4, devices=[
            dict(device="a", connections=2, sent=3, rx_bytes=400, tx_bytes=300),
            dict(device="b", connections=2, sent=5, rx_bytes=500, tx_bytes=450),
        ])
        row = summarize(self.data, 128, 0, 5, 12)
        self.assertEqual(row["generator_devices"], "a,b")
        self.assertEqual(row["run_device_0_sent"], 3)
        self.assertEqual(row["run_device_1_rx_bytes"], 500)
        client["devices"][1]["sent"] -= 1
        with self.assertRaisesRegex(ValueError, "device send count"):
            summarize(self.data, 128, 0, 5, 12)
