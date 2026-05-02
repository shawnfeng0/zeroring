# Profiling Notes Index

This directory stores profiling records used to justify performance-related code
changes. Keep each entry date-stamped and self-contained.

## Entries

- `v3_spsc_hotspots_20260502.md`
  - Benchmark target: `bench/v3_spsc_optimizer_bench.cpp`
  - Focus: `spsc_fixed` batch-path hotspots and rationale for hot-path edits
  - Evidence artifacts referenced: `/tmp/zeroring_v3spsc.trace`,
    `/tmp/zeroring_sample.txt` (ephemeral)

## Recommended format for new entries

1. Tool availability and environment.
2. Exact commands used to build/profile.
3. Evidence excerpts (call graph / exported tables).
4. "Change -> Why" mapping with file/symbol references.
5. Validation and known risks.

## Naming convention

Use `<area>_<topic>_YYYYMMDD.md`, for example:

- `v3_spsc_hotspots_20260502.md`
- `slotmq_wrap_hotspots_20260510.md`

