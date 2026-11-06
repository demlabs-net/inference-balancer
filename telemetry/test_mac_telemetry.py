"""Offline tests for mac-telemetry.py (no Mac, no oMLX, no network)."""
import importlib.util
import pathlib
import unittest

HERE = pathlib.Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("mac_telemetry", HERE / "mac-telemetry.py")
mac = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mac)

CHAT = (
    "2026-11-06 14:22:33,236 - omlx.server - INFO - Chat completion: "
    "model=Qwen3.8-Flash-Next-Uncensored-oQ4e-100K-MTP, 1,998 tokens in 55.78s "
    "(46.2 tok/s), prompt: 98,830, finish_reason=stop, max_tokens=32768, "
    "request_max_tokens=None, stream_model_ttft=12.52s, stream_visible_ttft=12.52s"
)
RESTORE = (
    "2026-11-06 14:22:32,498 - omlx.scheduler - INFO - Prefix cache restore for "
    "b10f0ae1-8630-41a1-b317-85da7c47ec43: source=paged cached=96,256 suffix=2,574 "
    "blocks=47 lookup=4.762ms reconstruct=1791.534ms promote=True"
)


class ParserTests(unittest.TestCase):
    def test_cold_prompt_is_zero_hit_not_missing(self):
        store = mac.Store()
        mac.parse_line(CHAT, store)
        record = store.snapshot()[0]
        self.assertEqual(record["prompt_tokens"], 98830)
        self.assertEqual(record["output_tokens"], 1998)
        self.assertEqual(record["cached_tokens"], 0)
        self.assertEqual(record["hit_rate"], 0.0)
        self.assertEqual(record["finish"], "stop")
        self.assertAlmostEqual(record["decode_tok_s"], 46.2)
        self.assertAlmostEqual(record["ttft_s"], 12.52)
        self.assertAlmostEqual(record["prefill_tok_s"], 98830 / 12.52, places=1)

    def test_restore_is_claimed_by_matching_prompt_size(self):
        store = mac.Store()
        mac.parse_line(RESTORE, store)
        mac.parse_line(CHAT, store)
        record = store.snapshot()[0]
        self.assertEqual(record["cached_tokens"], 96256)
        self.assertAlmostEqual(record["hit_rate"], 96256 / 98830, places=4)

    def test_a_restore_is_claimed_once(self):
        store = mac.Store()
        mac.parse_line(RESTORE, store)
        mac.parse_line(CHAT, store)
        # A second, different request with the same prompt size must not reuse
        # the restore the first one already claimed.
        mac.parse_line(CHAT.replace("1,998 tokens", "1,990 tokens"), store)
        newest, older = store.snapshot()  # newest first
        self.assertEqual(older["cached_tokens"], 96256)
        self.assertEqual(newest["cached_tokens"], 0)

    def test_totals_accumulate_once_per_request(self):
        store = mac.Store()
        mac.parse_line(CHAT, store)
        mac.parse_line(CHAT, store)  # the same line duplicated by the log tee
        self.assertEqual(store.totals(), {"requests": 1, "output_tokens": 1998})

    def test_model_memory_is_read_for_the_hw_payload(self):
        store = mac.Store()
        mac.parse_line(
            "2026-11-06 14:17:00,000 - omlx.engine_pool - INFO - [prefill-eviction] "
            "model_memory=75.12GB phys_footprint=76.55GB", store)
        self.assertAlmostEqual(store.model_memory(), 75.12)

    def test_unrelated_lines_are_ignored(self):
        store = mac.Store()
        mac.parse_line("2026-11-06 14:17:00,000 - omlx.server - INFO - ready", store)
        self.assertEqual(store.snapshot(), [])
        self.assertEqual(store.totals(), {"requests": 0, "output_tokens": 0})


if __name__ == "__main__":
    unittest.main()
