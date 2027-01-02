# Batch-cached decimal merge cursors and direct EOF merges

**Keep both changes.** Selecting typed Arrow column readers once per spill page and writing spill/output columns directly without nullable builders (**D**, `e400c5d`) cut bounded SF 0.25 complete session time by **25.3% / 26.3%** on four-core Q20, **32.2%** on one-core Q20, and **6.3% / 8.3%** on four-core Q17 while retaining every byte of the narrower-column spill savings. Merging all remaining runs directly at end of input once they fit within the eight-reader cap (**E**, `d48f499`) eliminated Q17's fifth intermediate merge pass, cutting Q17 intermediate writes by **14.7%** (`2,609,248 → 2,225,024` bytes), total Q17 writes from **14.61 to 14.24 MiB** (`55 → 54` runs), and worker allocation by **0.6–0.7%** with peak live spill unchanged (`4.64 MiB`) and the 864-key recurring-key fixture still at zero spills. Against the original wider-column baseline **A** (`2b201d2`), 40-action four-core Q20 sessions on **E** finished **9.58%** faster (`11.35 → 10.26 s`, paired `−8.05%, −11.10%`) with **11.75%** less worker CPU (`16.54 → 14.59 s`), **21.38%** faster first actions, **6.41%** less GC allocation, and **19.95%** shorter GC pauses.

## Builds and method

| Wheel | Revision | Purpose | Linux x64 Release SHA-256 |
| --- | --- | --- | --- |
| A | `2b201d2` | Wider spill columns (prior baseline) | `2c516b9352736f6153ab85e2cbda099d2f05a57a25a448cdd200a36859716d98` |
| B | `b40d8e4` | Narrower spill columns (handoff baseline) | `dc1acd084698ac9ba6cb5e365764f3fb36c8e951b3bd0676095a408c8755747e` |
| D | `e400c5d` | Batch-cached `RunCursor`, inline merges, direct `BuildColumn` | `98605b5cef5cc245d1ca6df4f98284cd9176845d8da6f283fa286b7648c8f0d5` |
| E | `d48f499` | D plus direct EOF multi-level merge within `FanIn = 8` | `12c43cec3b28d6257bd17de735acf16aca30f069668cef7108089fa86689e31c` |

Rebuilding A and B from clean source archives with the pinned SDK (`11.0.100`, .NET `11.0.0`, package `0.100.0`, Python `3.12.3`, `build 1.6.1`, `setuptools 84.2.1`) reproduced their [recorded digests](decimal-run-widths.md#builds-and-method) bit-for-bit. An independent clean rebuild of **E** matched `12c43cec3b28d6257bd17de735acf16aca30f069668cef7108089fa86689e31c` bit-for-bit.

All data tests used PyArrow `26.0.1`, DuckDB `2.0.0` with `duckdb-extension-tpch 2.0.0`, generated Parquet inputs (`1,499,579` lineitem rows at SF 0.25 and `600,572` at SF 0.1), loopback-only isolation (`scripts/iceberg/offline.sh`), private executable tmpfs scratch, and `scripts/ci/watch_resources.py` (`40 GiB` RAM / `18 GiB` disk reserves, `250 ms` sampling). Bounded four-core runs used four execution workers, four Parquet readers, 8,192-row batches, 32,768 state rows, 64 MiB tracked memory and 1 GiB live spill; one-core bounded runs used one reader; serial runs used one core with spill disabled. Every paired comparison alternated `L, R, R, L` on distinct physical cores on a shared host; we report both pairs (`R1 vs L1`, `R2 vs L2`) alongside same-build variation (`L2 vs L1`, `R2 vs R1`). Spill bytes measure logical Arrow IPC writes on tmpfs; physical SSD throughput remains unmeasured.

## Reproducing the prior Q20 observation

Before editing the engine, we ran three 320-action four-core Q20 diagnostics (`1` cold + `39` warm actions per fresh and parse-prestarted worker across four legs, averaging fresh and prestarted session totals per leg) on four physical cores: `A → B` (`reproduce`), `B → A` (`reverse`), and an unchanged-wheel control (`B` vs a second independent installation `B2`).

| 40-action Q20 (avg fresh & prestarted) | `reproduce` A → B | `reverse` B → A | `ctrl` B → B2 (identical) |
| --- | ---: | ---: | ---: |
| Session elapsed, s | 11.10 → 10.59 (−4.59%) | 11.11 → 11.47 (+3.28%) | 11.43 → 12.34 (+7.94%) |
| Paired elapsed changes | −2.61%, −6.56% | +7.48%, −0.48% | +2.83%, +13.15% |
| Same-build elapsed changes | +0.76%, −3.33% | +11.59%, +3.32% | −1.68%, +8.20% |
| Worker CPU, s | 15.65 → 15.38 (−1.71%) | 16.30 → 16.48 (+1.12%) | 16.28 → 17.60 (+8.09%) |
| First action, ms | 425.3 → 405.5 (−4.66%) | 416.2 → 434.5 (+4.42%) | 429.7 → 447.8 (+4.23%) |
| Warm median, ms | 272.1 → 239.9 (−11.87%) | 246.4 → 241.0 (−2.21%) | 240.4 → 278.3 (+15.76%) |
| Worker GC allocation, MiB | 1,641.1 → 1,545.2 (−5.84%) | 1,545.6 → 1,640.8 (+6.16%) | 1,545.2 → 1,545.4 (+0.01%) |
| Worker GC pause, ms | 791.8 → 695.0 (−12.22%) | 767.9 → 846.8 (+10.28%) | 773.3 → 836.3 (+8.15%) |
| Worker JIT compile, ms | 3,905 → 3,875 (−0.77%) | 4,243 → 4,434 (+4.49%) | 4,149 → 5,020 (+21.01%) |
| Peak worker RSS (`VmHWM`), MiB | 283.1 → 284.5 (+0.50%) | 278.3 → 288.5 (+3.67%) | 282.6 → 290.1 (+2.68%) |

All 960 actions matched DuckDB, agreed on input hashes and output schemas, and left zero spill files. The earlier `+6.4%` elapsed / `+7.1%` CPU slowdown on **B** did not reproduce: **B** averaged faster than **A** in both orders while keeping deterministic allocation (`−5.8%`) and GC pause (`−9%` to `−12%`) reductions, and identical **B** installations varied by `+7.94%` elapsed / `+8.09%` CPU under shared host load (load average 13–19), driven largely by a `+21.0%` JIT compilation swing (`4,149 → 5,020 ms`, up to `5,604 ms` on leg 3).

## Exclusive stage attribution on A and B

To locate real engine costs for both Q20 and Q17 without shipping instrumentation, we built temporary Release CLIs for **A** and **B** in scratch with stopwatch stage counters inside [DecimalGroupRuns](../../src/RePark/Operators/Aggregates/DecimalGroupRuns.cs) and [DecimalGroupPages](../../src/RePark/Operators/Aggregates/DecimalGroupPages.cs) (`1` cold + `6` warm + `1` profile per query at SF 0.25 bounded; warm medians across the 6 warm calls below, excluding yield wait).

| Exclusive warm stage median, ms | A Q20 | B Q20 | A Q17 | B Q17 |
| --- | ---: | ---: | ---: | ---: |
| Input accumulation (`accum`) | 18.58 | 15.07 | 59.82 | 88.61 |
| Buffer compaction (`Compact`) | 38.09 | 34.43 | 79.01 | 69.12 |
| `MeasureBounds` | 1.08 | 1.02 | 16.92 | 15.00 |
| Initial `WriteRun` — `BuildColumn` | 28.47 | 26.53 | 50.31 | 92.87 |
| Initial `WriteRun` — IPC write | 5.34 | 3.00 | 12.82 | 10.56 |
| Intermediate merges — IPC load | — | — | 9.23 | 4.90 |
| Intermediate merges — `MergeCounts` loop | — | — | 185.23 | 72.00 |
| Intermediate merges — `BuildColumn` | — | — | 11.52 | 21.13 |
| Intermediate merges — IPC write | — | — | 5.69 | 4.51 |
| Final merge — IPC load | 3.76 | 1.48 | 1.92 | 1.63 |
| Final merge — `MergePairs` / `MergeCounts` loop | 30.94 | 23.12 | 29.84 | 10.70 |
| Final merge — `BuildColumn` | 21.40 | 17.44 | 5.29 | 4.84 |

On **B**, Arrow IPC I/O totaled only `4.48 ms` on Q20 and `21.60 ms` on Q17. By contrast, `BuildColumn` and the merge loops (`MergePairs` / `MergeCounts`, which repeatedly called `RecordBatch.Column`, `IntegerKey` type tests, nullable `GetValue`, `KeyOrder` virtual comparisons, and 192-bit additions per row) accounted for **`67.09 ms`** on Q20 and **`201.54 ms`** on Q17.

### Q17 intermediate consolidation trace on B

Q17 produced `34` initial decimal runs (`1,373,564` overflow rows, `11,033,600` bytes) and `5` intermediate decimal runs (`2,609,248` bytes) before its final merge (`5` inputs, `215,147 → 45,904` rows, `108 → 6` pages, `17.51 ms`):

| Pass on B | Kind (depth) | Inputs | Rows in → out | Pages in → out | Bytes read → written | Live coexistence, B | Warm median, ms (`load / loop / build / ipc`) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| #1 | carry (0) | 8 | 217,784 → 45,862 | 112 → 23 | 2,642,944 → 556,208 | 3,199,152 | 21.38 (`1.27 / 15.44 / 4.95 / 1.02`) |
| #2 | carry (0) | 8 | 217,743 → 45,867 | 112 → 23 | 2,642,560 → 556,208 | 3,754,976 | 20.98 (`1.24 / 15.62 / 4.94 / 1.00`) |
| #3 | carry (0) | 8 | 217,691 → 45,880 | 112 → 23 | 2,641,600 → 556,400 | 4,310,416 | 21.45 (`1.10 / 18.38 / 3.79 / 1.01`) |
| #4 | carry (0) | 8 | 217,718 → 45,868 | 112 → 23 | 2,641,792 → 556,208 | 4,866,816 | 21.41 (`1.03 / 18.36 / 3.30 / 1.02`) |
| #5 | tail (0) | 2 | 38,279 → 31,670 | 20 → 16 | 464,704 → 384,224 | 3,073,952 | 5.35 (`0.17 / 2.76 / 2.54 / 0.43`) |

With `FanIn = 8` and `34` initial runs, at least `ceil((34 − 8) / 7) = 4` carries are mathematically required. Passes #1–#4 each collapsed ~218k rows into ~45.9k distinct keys (`4.75×` size reduction). Pass #5 was unnecessary: at EOF `levels[0]` held `1` run, `levels[1]` held `4` carries, and `tail` was `1` run (`6 ≤ 8`), yet the level-by-level EOF loop rewrote `384,224` bytes before merging `5` runs instead of merging all `6` directly.

## Experiment 1: Batch-cached cursors and direct column builders (D, `e400c5d`)

[DecimalGroupPages](../../src/RePark/Operators/Aggregates/DecimalGroupPages.cs) and [DecimalGroupRuns](../../src/RePark/Operators/Aggregates/DecimalGroupRuns.cs) were updated to:

- Cache typed Arrow column arrays (`Int32Array`/`Int64Array`) and `NullCount == 0` flags once per 2,048-row page inside `RunCursor`, clearing references before every reload and on disposal.
- Replace `PriorityQueue` virtual comparisons in `MergePairs` with an inline min-heap over cursor indices, replace `DecimalPairKey` scans in `MergeCounts` with primitive `(state, key)` arrays (null sorting first), and accumulate up to eight compact `Int32` partial sums in a local `Int64` before combining with any narrow/wide 192-bit partials.
- Hoist column kind and width out of `BuildColumn` and fill typed `Int32Array`, `Int64Array` and little-endian `Decimal128Array` value buffers directly, allocating a validity bitmap lazily only when a null occurs (retaining `checked` narrowing, overflow checks, and big-endian fallback).

| B vs D at SF 0.25 bounded | Session, s (paired; same-build) | Warm, ms (paired) | First, ms | CPU, ms | Alloc, MiB | GC, ms | RSS, MiB | Spill runs / wr / pk |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| `focus-D` B → D, Q20 (4c, 8w) | 2.83 → 2.12 (−25.3%; −21.3%, −29.4%; −4.0%, −13.9%) | 296.2 → 214.9 (−27.5%; −24.7%, −30.7%) | 427.8 → 382.1 | 506.6 → 430.5 | 38.37 → 38.11 | 25.4 → 21.8 | 251.9 → 253.0 | 24 / 6.61 / 6.21 |
| `focus-D` B → D, Q17 (4c, 8w) | 7.48 → 7.01 (−6.3%; −12.5%, +0.2%; −4.0%, +9.9%) | 782.6 → 721.4 (−7.8%; −10.3%, −5.6%) | 965.0 → 755.4 | 812.1 → 695.4 | 91.32 → 90.10 | 60.5 → 49.3 | 305.0 → 294.8 | 55 / 14.61 / 4.64 |
| `swapped-D` D → B, Q17 (4c, 12w) | 8.29 → 9.04 (D −8.3%; B +15.8%, +2.8%; +8.7%, −3.6%) | 561.3 → 518.0 (B −7.7%; −9.8%, −5.7%) | 670.0 → 865.6 | 604.8 → 690.4 | 90.10 → 91.12 | 48.4 → 57.0 | 306.3 → 306.7 | 55 / 14.61 / 4.64 |
| `swapped-D` D → B, Q20 (4c, 12w) | 3.55 → 4.82 (D −26.3%; B +39.8%, +31.3%; −4.4%, −10.2%) | 240.7 → 368.3 (D −34.6%; B +45.1%, +62.3%) | 352.8 → 410.2 | 587.4 → 354.3 | 38.12 → 38.37 | 28.4 → 26.5 | 252.3 → 273.1 | 24 / 6.61 / 6.21 |
| `single-D` B → D, Q20 (1c, 30w) | 8.51 → 5.77 (−32.2%; −33.4%, −30.9%; −2.4%, +1.2%) | 214.0 → 159.4 (−25.5%; −26.0%, −25.1%) | 378.3 → 315.3 | 319.6 → 259.2 | 31.74 → 31.48 | 16.7 → 17.2 | 160.7 → 160.8 | 24 / 6.61 / 6.21 |

In `q20_sessions candidate` (`B → D`, 320 actions on 4 cores under host load 22), first actions fell **18.55%** (`441.3 → 359.5 ms`, paired `−20.2%, −17.1%`), warm calls 1–13 fell **22.16%** (`358.9 → 279.4 ms`), JIT compilation fell **12.04%** (`3,880 → 3,413 ms`, methods `4,474 → 3,550`), CPU fell **2.43%** (`15.77 → 15.38 s`), total session fell **1.13%** (`10.77 → 10.65 s`, with PGO recompilation shifting from calls 1–13 to calls 14–26), allocation fell **0.59%**, and GC pause fell **2.90%**. **Decision:** accept **D** for consistent complete-session wins in both orders on Q20 and Q17, a 32.2% one-core session win, lower first-action and allocation costs, and preserved spill savings.

## Experiment 2: Direct EOF multi-level merge within `FanIn` (E, `d48f499`)

At EOF, [DecimalGroupRuns](../../src/RePark/Operators/Aggregates/DecimalGroupRuns.cs) now counts remaining runs across all levels plus `tail`. Once `remaining <= FanIn` (8), it merges all remaining runs directly into the output instead of consolidating a partial lower level first. When `remaining > FanIn`, it consolidates from the lowest nonempty level until the count fits within eight readers, preserving the reader cap, memory reservations, and input deletion only after output completes.

- **864-key recurring-key fixture on E:** Verified exact keys, sums and counts across 10 timed actions (`149.3 ms` first, `49.6 ms` warm median, `0.82 s` total) and 3 profiles with **`0` spill runs**, **`0` spill bytes**, `166,944` bytes peak tracked memory and `0.21 MiB` worker allocation.
- **Independent comparison (`D ↔ E` at SF 0.25 bounded):**
  - Q17 spill runs dropped **`55 → 54`** (intermediate decimal merges **`5 → 4`**), total writes fell **`14.61 → 14.24 MiB`** (`15,323,016 → 14,935,552` bytes vs B, `−387,464` bytes), peak live spill held at **`4.64 MiB`** (`4,866,816 → 4,866,024` bytes), worker allocation fell **`90.08 → 89.52 MiB`** (`−0.62%` in `focus-E`, `−0.70%` in `swapped-E`), and peak tracked state rose `+0.19 MiB` (`12.41 → 12.60 MiB`, `13,008,624 → 13,207,792` bytes) for the sixth final merge reader.
  - Q17 complete sessions moved `7.01 → 6.69 s` (`−4.65%`, paired `+2.9%, −11.6%`) in `focus-E` and `8.65 → 8.74 s` (`+1.04%`, paired `+1.0%, +1.1%` within `4.0%` same-build variation) in `swapped-E`. Q20 complete sessions reversed across orders (`+4.91%` in `focus-E`, `−4.51%` in `swapped-E`) with identical Q20 spill/alloc/state.
  - **Decision:** accept **E** as a deterministic Q17 spill-run, rewrite and allocation reduction (not a standalone latency claim over D; report the `+1.0%` reverse-order session difference separately).

### Combined impact: B ↔ E at SF 0.25 and A → E Q20 recovery

| Comparison (SF 0.25 bounded) | Session, s (paired; same-build) | Warm, ms (paired) | First, ms | CPU, ms / s | Alloc, MiB | GC, ms | Spill runs / wr / pk |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| `focus-BE` B → E, Q20 (4c, 8w) | 5.45 → 4.18 (−23.3%; −25.3%, −21.3%; −1.8%, +3.4%) | 610.7 → 428.6 (−29.8%; −30.9%, −28.7%) | 679.7 → 743.0 | 644.6 → 619.1 ms | 38.41 → 38.13 | 45.0 → 34.5 | 24 / 6.61 / 6.21 |
| `focus-BE` B → E, Q17 (4c, 8w) | 11.48 → 10.13 (−11.8%; −14.1%, −9.4%; −5.4%, −0.3%) | 1,156.0 → 1,103.8 (−4.5%; −4.4%, −4.7%) | 1,641.7 → 1,288.2 | 1,429.3 → 1,400.1 ms | 91.11 → 89.51 | 116.0 → 102.3 | 55→54 / 14.61→14.24 / 4.64 |
| `swapped-BE` E → B, Q17 (4c, 12w) | 13.71 → 15.06 (E −8.9%; B +11.1%, +8.5%; +0.3%, −2.0%) | 938.0 → 900.7 (B −4.0%; −9.8%, +2.6%) | 1,224.3 → 1,752.3 | 1,151.2 → 1,199.3 ms | 89.49 → 91.17 | 108.8 → 111.4 | 54→55 / 14.24→14.61 / 4.64 |
| `swapped-BE` E → B, Q20 (4c, 12w) | 6.17 → 7.25 (E −14.9%; B +8.6%, +26.7%; −2.6%, +13.7%) | 473.6 → 536.4 (E −11.7%; B −2.4%, +29.7%) | 638.5 → 829.3 | 712.3 → 541.0 ms | 38.12 → 38.37 | 44.0 → 45.6 | 24 / 6.61 / 6.21 |
| `recovery` A → E, Q20 (4c, 40 actions) | 11.35 → 10.26 (−9.58%; −8.05%, −11.10%; −0.19%, −3.50%) | 264.9 → 238.6 (−9.93%; −4.49%, −15.00%) | 463.9 → 364.8 (−21.4%) | 16.54 → 14.59 s (−11.8%) | 1,640.7 → 1,535.6 (−6.41%) | 844.8 → 676.3 (−20.0%) | 24 / 8.99→6.61 / 8.59→6.21 |

In `recovery` (`A → E`), Q20 warm calls 1–13 fell **25.04%** (`355.6 → 266.6 ms`), JIT compile fell **19.05%** (`4,183 → 3,386 ms`), and peak worker RSS fell **3.47%** (`293.2 → 283.1 MiB`). Note `focus-BE` and `swapped-BE` ran while shared-host load rose toward 41 on those cores, elevating absolute times symmetrically for both builds while preserving clean paired ratios.

## Regression controls at SF 0.1 (B vs E)

| Matrix (SF 0.1) | CPUs | Session sum, s (paired; same-build) | Warm sum, ms (paired) | First sum, ms | CPU sum, ms | Alloc, MiB | Max RSS, MiB | Written, MiB |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| `ctrl-repeat` B → E (Q7,15,17,18,20) | 17,20,25,29 | 5.26 → 5.39 (+2.3%; +3.0%, +1.6%; +8.7%, +7.2%) | 516.8 → 559.6 (+8.3%; +3.7%, +12.6%) | 1,390 → 1,335 | 935 → 922 | 54.84 → 54.93 | 223.9 → 218.7 | 5.93 → 5.93 |
| `ctrl-cpu` B → E (Q19,11,9,4) | 17,20,25,29 | 4.22 → 4.06 (−3.7%; −6.3%, −1.0%; −4.5%, +0.9%) | 382.8 → 350.6 (−8.4%; −13.1%, −3.4%) | 1,035 → 1,092 | 501 → 502 | 55.30 → 55.08 | 252.6 → 246.5 | 10.10 → 10.10 |
| `ctrl-startup` E → B (serial Q20,18,3) | 17 | 1.27 → 1.15 (B −9.7%; −19.9%, +2.9%; −20.3%, +2.4%) | 135.7 → 123.2 (B −9.3%; −20.0%, +4.3%) | 716 → 643 | 136 → 125 | 51.59 → 51.59 | 162.5 → 179.0 | 0 → 0 |
| `ctrl-startup-rev` B → E (serial Q3,18,20) | 2 (idle) | 1.25 → 1.30 (+4.0%; +4.1%, +3.8%; +1.8%, +1.6%) | 135.8 → 140.9 (+3.8%; +3.3%, +4.3%) | 700 → 729 | 136 → 140 | 51.61 → 51.59 | 155.9 → 167.0 | 0 → 0 |
| `ctrl-all-serial` B → E (22 queries) | 17 | 9.74 → 7.81 (−19.8%; +0.7%, −31.4%; +77.1%, +20.6%) | 1,517 → 1,176 (−22.5%; −0.6%, −34.0%) | 6,708 → 5,460 | 1,491 → 1,202 | 189.87 → 189.54 | 164.1 → 160.2 | 0 → 0 |
| `ctrl-all-bounded` B → E (22 queries) | 17,20,25,29 | 15.88 → 16.59 (+4.5%; +2.1%, +6.8%; +6.6%, +11.6%) | 3,382 → 3,589 (+6.1%; +3.9%, +8.1%) | 9,114 → 9,415 | 4,408 → 4,710 | 273.15 → 272.56 | 222.8 → 236.5 | 27.99 → 27.99 |
| `ctrl-all-bounded-quiet` E → B (22 queries) | 2,8,9,10 (idle) | 8.11 → 8.28 (E −2.0%; B −1.9%, +6.2%; −4.9%, +2.8%) | 1,487 → 1,537 (E −3.2%; B −0.1%, +6.9%) | 5,140 → 5,206 | 2,182 → 2,237 | 273.61 → 273.51 | 225.9 → 224.9 | 27.99 → 27.99 |
| `ctrl-outliers-rev` E → B (Q17,5,10,11) | 2,8,9,10 (idle) | 4.14 → 4.17 (E −0.9%; B +7.6%, −5.2%; +8.7%, −4.3%) | 380.7 → 384.9 (E −1.1%; B +11.8%, −8.4%) | 971 → 994 | 619 → 709 | 46.71 → 46.64 | 246.8 → 277.6 | 0 → 0 |

- **Named controls:** Q19 CPU was flat (`113.8 → 114.7 ms`, `+0.86%`; warm `−2.44%`). Q7 (`−0.68%` session, `−9.33%` CPU), Q15 (`−0.17%` session, `−15.85%` CPU) and Q4 (`−1.62%` session, `+2.00%` warm within `11–14%` variation) showed no regression. Q9 (`−9.16%` session, `−16.38%` warm, `−3.39%` CPU, RSS `252.6 → 246.5 MiB`) and Q21 (`−5.93%` session, `−10.19%` CPU, RSS `180.8 → 175.5 MiB`) improved on **E**. Even at SF 0.1, bounded Q20 (19 runs) sped up **19.0%–23.8%** on **E** (`ctrl-all-bounded-quiet` warm `E 78.0` vs `B 102.3 ms`, CPU `E 98.8` vs `B 142.9 ms`).
- **Outlier repeats:** During `ctrl-repeat` and `ctrl-all-bounded` on cores `17,20,25,29`, concurrent host work drove those cores to ~82% busy, producing zero-spill warm spikes on SF 0.1 Q17, Q5, Q10 and Q11. Repeating them in reverse order (`ctrl-outliers-rev`) and repeating the full 22-query bounded suite (`ctrl-all-bounded-quiet`) on idle physical cores `2,8,9,10` eliminated the spikes (`SUM(4)` E faster by `0.9%` session / `1.1%` warm / `12.7%` CPU; `SUM(22)` E faster by `2.0%` session / `3.2%` warm / `2.5%` CPU).
- **Serial startup control (`ctrl-startup-rev`):** On idle core `2`, zero-spill serial Q3, Q18 and Q20 showed `+3.8%` to `+4.0%` on **E** (`+1.6%` to `+1.8%` same-build variation; identical `51.6 MiB` allocation and `0` spills), while `ctrl-all-serial` favored **E** and `ctrl-startup` had mixed pairs (`−19.9%, +2.9%`). Because none of those serial queries invoke `DecimalGroupRuns`, retain serial Q3/Q18/Q20 on a dedicated quiet host to isolate layout/JIT noise.

## Verification, limits and next unresolved cost

- **Benchmark checks:** 15 matrices verified **3,340 timed calls** against DuckDB and **612 separate profiles**; 5 four-core Q20 action diagnostics verified another **1,600 calls**; the recurring-key fixture verified 10 calls and 3 profiles with zero spills. Every profile ended with zero tracked state and zero live spill. Across all 48 resource-supervisor-guarded runs (`250 ms` sampling), peak sampled process-tree RSS was **772.6 MiB** (`0.755 GiB`), available RAM stayed above **74.39 GiB**, tmpfs free space stayed above **59.26 GiB**, and checkout free space stayed above **425.97 GiB**.
- **Test suites on E (`d48f499`):** Locked restore (`dotnet restore RePark.slnx --locked-mode`), zero-warning Release build of `RePark.slnx` and `RePark.Connect`, **4,207 / 4,207** Release .NET tests passed (`RePark.Ta.Tests` 13, `RePark.Iceberg.Tests` 1,343, `RePark.Tests` 2,851 including all 57 `PairDecimalGroupTests` covering bit-boundary lazy validity, multi-page cursor reloads, mixed compact/narrow/wide signed sums, `remaining = 3 / 8 / 9` EOF boundaries and hard disk quotas). Installed-wheel Python tests on **E** passed `scripts/iceberg/check_install.py`, `examples/revenue_pipeline.py`, **487 / 487** in `tests/benchmarks`, and **369 passed, 2 skipped** across `tests/spark`, native Iceberg and TA-Lib suites.
- **Next unresolved cost:** With `BuildColumn` and the merge loops reduced on both Q20 and Q17, the largest remaining exclusive costs inside `DecimalGroupRuns` are **input-batch accumulation (`accumMs`: `88.6 ms` on Q17, `15.1 ms` on Q20)** — which still performs per-row `IntegerKey` type tests and `DecimalMath.Read` slicing across 1.37M Q17 rows — and **in-buffer compaction (`compactMs`: `69.1 ms` on Q17 range passes, `34.4 ms` on Q20 `Span.Sort`)**. Hoisting non-null key/decimal spans once per input batch in `DecimalGroupRuns.Read` (mirroring `IntegerPairDecimalGroups`) is the clearest next isolated experiment.

## Reproduction

Follow the [RAM-backed setup](ram-backed-analytical-checks.md#reproduce-safely-on-linux) through `run_checked`, build clean [Release wheels](decimal-spill-sort-startup.md#reproduction) for `2b201d2` (`A`), `b40d8e4` (`B`), `e400c5d` (`D`) and `d48f499` (`E`) using the pinned SDK (`11.0.100`), install into separate Python 3.12 environments on tmpfs (plus a second independent installation of wheel `B` as `B2` for the unchanged-wheel control), select four idle physical cores in `cpus`, and define `q20_sessions`, `matrix` and `bounded` as in [analytical-execution-handoff.md](../../docs/analytical-execution-handoff.md).

```bash
q20_sessions reproduce "$A" "$B"
q20_sessions reverse "$B" "$A"
q20_sessions ctrl "$B" "$B2"
q20_sessions candidate "$B" "$D"
matrix focus-D "$B" "$D" .25 1 8 3 "${bounded[@]}" --queries 20,17 --schema-timings
matrix swapped-D "$D" "$B" .25 1 12 3 "${bounded[@]}" --queries 17,20 --schema-timings
matrix single-D "$B" "$D" .25 1 30 3 --mode bounded --queries 20 --schema-timings
matrix focus-E "$D" "$E" .25 1 8 3 "${bounded[@]}" --queries 20,17 --schema-timings
matrix swapped-E "$E" "$D" .25 1 12 3 "${bounded[@]}" --queries 17,20 --schema-timings
q20_sessions recovery "$A" "$E"
matrix focus-BE "$B" "$E" .25 1 8 3 "${bounded[@]}" --queries 20,17 --schema-timings
matrix swapped-BE "$E" "$B" .25 1 12 3 "${bounded[@]}" --queries 17,20 --schema-timings
matrix repeat "$B" "$E" .1 3 7 2 "${bounded[@]}" --queries 7,15,17,18,20 --schema-timings
matrix cpu "$B" "$E" .1 2 8 3 "${bounded[@]}" --queries 19,11,9,4
matrix startup "$E" "$B" .1 7 4 3 --mode serial --queries 20,18,3 --schema-timings
matrix startup-rev "$B" "$E" .1 7 4 3 --mode serial --queries 3,18,20 --schema-timings
matrix all-serial "$B" "$E" .1 1 2 1 --mode serial
matrix all-bounded "$B" "$E" .1 1 2 1 "${bounded[@]}"
matrix all-bounded-quiet "$E" "$B" .1 1 2 1 "${bounded[@]}"
matrix outliers-rev "$E" "$B" .1 2 8 2 "${bounded[@]}" --queries 17,5,10,11 --schema-timings
```
