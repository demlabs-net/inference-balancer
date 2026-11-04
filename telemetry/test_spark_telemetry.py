#!/usr/bin/env python3
"""Offline parser tests for spark-telemetry.py (no Docker/Spark required)."""
import importlib.util
import pathlib
import unittest

ROOT = pathlib.Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("spark_telemetry", ROOT / "spark-telemetry.py")
assert spec and spec.loader
telemetry = importlib.util.module_from_spec(spec)
spec.loader.exec_module(telemetry)


class ParserTests(unittest.TestCase):
    def test_done_line(self):
        store = telemetry.Store()
        telemetry.parse_line(
            "2026-11-05T01:00:00.000000000Z [tensorfold] done chatcmpl-x "
            "prompt=17799 cached=16384 thinking=True effort=medium tokens=194 "
            "sha=abc finish=stop rounds=24 accepted=152/630 ttft=1.340 "
            "decode=4.809 elapsed=6.149 queued=0.000 tok/s=40.1 seed=1",
            store,
        )
        row = store.snapshot()[0]
        self.assertEqual(row["request_id"], "chatcmpl-x")
        self.assertEqual(row["prompt_tokens"], 17799)
        self.assertEqual(row["cached_tokens"], 16384)
        self.assertAlmostEqual(row["hit_rate"], 16384 / 17799)
        self.assertEqual(row["output_tokens"], 194)
        self.assertEqual(row["finish"], "stop")
        self.assertEqual(row["decode_tok_s"], 40.1)

    def test_ended_and_dedupe(self):
        store = telemetry.Store()
        line = (
            "2026-11-05T01:00:00Z [tensorfold] ended chatcmpl-y "
            "reason=client-left prompt=602 tokens=438 after=17.52s"
        )
        telemetry.parse_line(line, store)
        telemetry.parse_line(line, store)
        rows = store.snapshot()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["finish"], "client-left")
        self.assertIsNone(rows[0]["hit_rate"])
        self.assertIsNone(rows[0]["decode_tok_s"])

    def test_non_request_line_is_ignored(self):
        store = telemetry.Store()
        telemetry.parse_line("2026-11-05T01:00:00Z [tensorfold] GET /v1/models 200 -", store)
        self.assertEqual(store.snapshot(), [])


if __name__ == "__main__":
    unittest.main()
