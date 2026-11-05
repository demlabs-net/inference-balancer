#!/usr/bin/env python3
"""Offline parser tests for infernix-telemetry.py."""
import importlib.util
import pathlib
import unittest

ROOT = pathlib.Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("infernix_telemetry", ROOT / "infernix-telemetry.py")
assert spec and spec.loader
telemetry = importlib.util.module_from_spec(spec)
spec.loader.exec_module(telemetry)


class ParserTests(unittest.TestCase):
    def test_done_line(self):
        store = telemetry.Store()
        telemetry.parse_line(
            "2026-11-05T07:27:57.233Z 2026-11-05 07:27:57.233 INFO req#4 done | "
            "openai-chat | output limit | prompt 4,788 | output 128 | "
            "cache 0 (0.0%) | TTFT 2.5s | total 3.4s | queue 287 ms | "
            "prefill 2.79k tok/s | decode 157.4 tok/s | dflash2 accepted 79/88",
            store,
        )
        row = store.snapshot()[0]
        self.assertEqual(row["prompt_tokens"], 4788)
        self.assertEqual(row["output_tokens"], 128)
        self.assertEqual(row["finish"], "length")
        self.assertEqual(row["hit_rate"], 0.0)
        self.assertEqual(row["ttft_s"], 2.5)
        self.assertEqual(row["queued_s"], 0.287)
        self.assertEqual(row["decode_tok_s"], 157.4)

    def test_stop_and_dedupe(self):
        store = telemetry.Store()
        line = (
            "2026-11-05T07:33:56.365Z 2026-11-05 07:33:56.365 INFO req#8 done | "
            "openai-chat | stop token | prompt 4,818 | output 404 | "
            "cache 0 (0.0%) | TTFT 903 ms | total 2.7s | "
            "prefill 5.41k tok/s | decode 224.1 tok/s"
        )
        telemetry.parse_line(line, store)
        telemetry.parse_line(line, store)
        rows = store.snapshot()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["finish"], "stop")
        self.assertEqual(rows[0]["ttft_s"], 0.903)

    def test_ignores_non_request_lines(self):
        store = telemetry.Store()
        telemetry.parse_line("2026-11-05T07:00:00Z INFO listening on :8095", store)
        self.assertEqual(store.snapshot(), [])


if __name__ == "__main__":
    unittest.main()
