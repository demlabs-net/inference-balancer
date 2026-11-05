# Atlant: DFlash2 + k8v4 + larger prefill (2026-11-05)

Engine: Strata 0.1.56, Qwen3.8-Flash-Next abliterated IQ3_S, 2×RTX 4090,
layer split 22, 2 slots. All numbers are direct-engine runs with unique prompts,
`temperature=0`, 128 output tokens; warm runs use two rounds.

## Final configuration

- DFlash2 pack `qwen3.8-flash-next-dflash2.q4_0-selq4.pack` (324 MiB,
  sha256 `4a42b982…ee93ecd`), `--draft-fallback none` (the MTP layer is not loaded).
- `--spec 6`, `--draft-conf 0.70`.
- `--kv k8v4`, `--kv-resident 262144`.
- `--prefill auto:32768`; the engine caps the chunk at 24064 tokens on this
  two-card split (CUDA1 expert-cache limit).
- `--batch 2 --batch-groups 2`, `--vram-reserve-later-mib 1412`.
- The per-slot DFlash2 path (`--batch-groups 1`) was measured but lost on
  aggregate throughput, so the pipelined two-group batch is retained.

## Warm A/B

| Prompt | MTP, c1 | DFlash2, c1 | MTP, c2 | DFlash2, c2 | MTP agg | DFlash2 agg |
|---|---:|---:|---:|---:|---:|---:|
| ~19K | 81.5 | **136.6** | 38.6 | **42.4** | 11.0 | **15.1** |
| ~38K | 114.3 | **138.6** | 37.0 | **39.6** | 6.3 | **9.7** |

DFlash2 cuts TTFT at ~38K from 19.5 s to 12.3 s (single request) and from
29.0 s to 18.6 s with two clients.

One-round ~60K check with the final config: c1 72.0 tok/s (TTFT 20.9 s),
c2 35.2 tok/s (TTFT 25.0 s, aggregate 7.3 tok/s).

## Selection notes

- DFlash2 with `--batch-groups 1` (one drafter per batch slot) reached
  57.6 tok/s at 19K solo but only 8.5 aggregate at two clients; `--batch-groups 2`
  kept DFlash2 on the solo path and restored the batched aggregate.
- `--draft-conf 0.50` did not beat 0.70 on the selected slot count.
- `--batch-mtp` and `--spec-min-p` do not apply while DFlash2 runs with
  `--draft-fallback none`; the MTP layer is absent.
- Prefill chunks above 8192 are not bit-exact on CUDA; DFlash2 itself only
  changes speed because every draft is verified.

Raw runs: `atlant-baseline-mtp-r2.json`, `atlant-dflash2-prefill32k-r2.json`,
`atlant-dflash2-final-60k.json` and the intermediate `atlant-dflash2-*.json`
files in this directory.
