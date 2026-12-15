"""Regression tests for checksum verification and experimental summaries."""
import unittest

from benchmark import matrix, verify_upload
from plot_results import GROUP, percentile, summary


class BenchmarkTest(unittest.TestCase):
    def test_manifest_requires_order_size_and_two_distinct_copies(self):
        obj = {"object_id": "obj-abc", "size": 1_000_001, "checksum": "digest", "chunk_count": 2,
               "chunks": [{"size": 1_000_000, "index": 0, "replicas": ["w1", "w2"]},
                          {"size": 1, "index": 1, "replicas": ["w2", "w3"]}]}
        self.assertEqual((1_000_001, 2_000_002, True), verify_upload(1_000_001, "digest", 201, obj))
        obj["chunks"][0]["replicas"] = ["w1", "w2", "w2"]
        self.assertFalse(verify_upload(1_000_001, "digest", 201, obj)[2])
        obj["chunks"].reverse()
        self.assertFalse(verify_upload(1_000_001, "digest", 201, obj)[2])
        self.assertFalse(verify_upload(1_000_001, "digest", 503, None)[2])

    def test_summary_keeps_failed_requests_in_denominator(self):
        key = dict(zip(GROUP, ("raft", "baseline", "1", "1", "0", "0", "0", "upload"), strict=True))
        requests = [{**key, "success": "1", "latency_ms": "15"},
                    {**key, "success": "0", "latency_ms": "700"}]
        batches = [{**key, "goodput_mbps": "8", "requests": "1", "successful": "1",
                    "payload_bytes": "1000000", "replica_payload_bytes": "2000000",
                    "data_tx_bytes": "2100000", "raft_tx_bytes": "500", "tcp_retrans_segments": "2"},
                   {**key, "goodput_mbps": "0", "requests": "1", "successful": "0",
                    "payload_bytes": "0", "replica_payload_bytes": "0",
                    "data_tx_bytes": "45000", "raft_tx_bytes": "200", "tcp_retrans_segments": "1"}]
        actual, = summary(requests, batches)
        self.assertEqual(0.5, actual["success_rate"])
        self.assertEqual(15, actual["p95_latency_ms"])
        self.assertEqual(4, actual["median_goodput_mbps"])
        self.assertEqual(2, actual["replica_payload_factor"])
        self.assertEqual(3, actual["tcp_retrans_segments"])
        self.assertEqual(100, percentile([1, 5, 7, 12, 100], 0.95))

    def test_full_matrix_includes_proposed_extremes(self):
        cases = list(matrix("full"))
        self.assertEqual({(size, clients) for size in (1, 10, 100) for clients in (1, 4, 8)},
                         {(case.size_mb, case.clients) for case in cases if case.experiment == "baseline"})
        self.assertEqual({0, 10, 25, 50, 100}, {c.delay_ms for c in cases if c.experiment == "consensus"})
        self.assertEqual({0, 0.1, 1, 3, 5}, {c.loss_pct for c in cases if c.experiment == "loss"})
        self.assertEqual({10, 50, 100, 500}, {c.rate_mbit for c in cases if c.experiment == "bandwidth"})


if __name__ == "__main__":
    unittest.main()
