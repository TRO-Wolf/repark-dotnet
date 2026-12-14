# Isolating spilled left join replay

**Keep the existing engine.** A separate left join iterator cut Q13 warm latency by 42.8–48.1% on two scales under tight limits. It avoided the Q9 slowdown observed with [two earlier designs](indexed-left-replay.md). Default Q5 took 1.32–2.11 ms longer on two cores, with all eight matched invocation pairs slower. That regression stopped the experiment.

## What changed

Prototype D reused the integer payload index for a spilled left join with one integer key and one integer payload. A new iterator emitted a nullable row reference for each match or miss. It reused the existing output writer and left the inner probe loop intact. Both paths called the same extracted payload builder. Admission, fallback, buffer reuse rules and spill limits stayed in place.

The installed candidate passed 78 targeted .NET tests and 32 Python replay tests. A separate oracle matched the original in 28 generated cases covering null keys and payloads, misses, duplicate multiplicity and order, empty input, spill, block fallback, limits and disposal. A [matrix](tpch.md) check on all 22 queries with spill off, one cold action and two warm actions verified both invocation pairs. This exercised the driver and answer checks. A full timing comparison would require clearing the individual regressions first.

## Short sessions

Each cell with two results gives A–D–D–A followed by D–A–A–D. A/A repeats the order with the original wheel on both sides. Percentages are changes in median warm time relative to A. Negative means faster. Each invocation opened the indicated number of sessions with one cold and one warm collection each. Each side pools two invocations. The last column counts slower pairs out of four.

| Query | Limits | Scale | CPU | Sessions | A/A | A/D | Warm ms A → D | Slower pairs |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q9 | Tight | 0.1 | 16 | 6 | +0.34% / +0.28% | −0.72% / −0.98% | 249.81 → 248.01 / 251.05 → 248.60 | 1 |
| Q13 | Tight | 0.1 | 12 | 5 | +0.49% / +2.38% | −43.89% / −42.83% | 202.93 → 113.87 / 202.41 → 115.72 | 0 |
| Q13 | Tight | 0.1 | 30 | 5 | +2.40% / +1.06% | −43.58% / −43.50% | 203.75 → 114.95 / 203.02 → 114.70 | 0 |
| Q13 | Tight | 0.15 | 12 | 4 | +8.82% / +8.19% | −44.23% / −47.70% | 317.65 → 177.16 / 317.54 → 166.06 | 0 |
| Q13 | Tight | 0.15 | 30 | 4 | +4.31% / +2.66% | −48.06% / −47.90% | 319.97 → 166.20 / 318.83 → 166.11 | 0 |
| Q5 | Default | 0.1 | 4 | 6 | +1.43% / +0.16% | +2.04% / +1.47% | 89.94 → 91.78 / 89.93 → 91.25 | 4 |
| Q5 | Default | 0.1 | 12 | 8 | −0.16% / +0.13% | +2.35% / +1.58% | 89.88 → 91.99 / 89.89 → 91.32 | 4 |

Q13's index counters were positive only on D in these comparisons. Its reduction in first-pull latency accounted for almost the entire warm gain. At scale 0.1 the first order on CPU 12 went from 202.51 to 113.49 ms for first pull and 349.81 to 259.27 ms for the cold action. Python conversion changed by less than 0.01 ms. The independent worker profile showed the following changes.

| Q13 scale | Worker GC allocation, MB | Tracked peak, MiB | Spill written, bytes |
| --- | --- | --- | --- |
| 0.1 | 59.42 → 28.90 | 9.71 → 7.80 | 2,524,832 on both |
| 0.15 | 84.44 → 38.17 | 12.67 → 9.88 | 3,785,920 on both |

Across the included Q13 index runs, worker GC pause time fell by 15–35 ms and CPU time fell by 84–155 ms. The changes in worker peak working set ranged from −12.6 to +2.3 MiB. Sampled process-tree RSS for the whole invocation, including the reference engine, changed by −2.2 to +1.4 MiB. A smaller tracked peak did not guarantee lower resident memory.

Default Q5 used no indexed rows and did no spilling. The increase appeared in first pull. Worker CPU rose by 0.73–3.88 ms, allocation changed by less than 0.04 MB, and tracked peaks were identical. Cold time fell on CPU 4 and rose on CPU 12. These observations establish a reason to hold D without identifying a cause.

Other controls at scale 0.1 used six sessions, except four for Q13 with batch probes disabled. The CPU IDs follow order where they differ.

| Control | CPU | A/A | A/D | Slower pairs |
| --- | --- | --- | --- | --- |
| Default Q2 | 11 / 22 | −0.20% / +1.05% | +1.10% / −0.11% | 2 |
| Tight Q2 | 30 / 4 | −0.65% / −2.17% | +1.04% / +1.13% | 3 |
| Tight Q4 | 22 / 4 | +2.82% / −1.94% | −0.81% / −3.68% | 0 |
| Tight Q5 | 11 / 22 | +2.58% / −0.86% | +2.89% / +0.90% | 4 |
| Tight Q8 | 22 / 11 | +2.13% / +1.01% | −0.70% / +0.77% | 2 |
| Tight Q13 without batch probes | 12 | +2.25% / +0.77% | +0.90% / +2.51% | 4 |

## Does Q5 slow down in a longer session?

The result depended on run order. Each invocation now ran two sessions of one cold action and 30 warm actions. The session total is the median of four sums per side, excluding view registration. The warm median pools 120 actions per side. The compiler settings are diagnostics only.

| Q5 runtime | CPU | A/A session total | A/D session total | A/D first warm | A/D warm median |
| --- | --- | --- | --- | --- | --- |
| Default | 6 | −0.43% / +0.37% | +1.81% / −1.09% | +1.86% / −0.95% | +1.63% / −0.10% |
| Tiering off | 11 / 6 | +0.33% / +0.24% | −1.72% / +0.74% | −0.40% / −0.38% | −1.12% / +0.86% |
| Tiering off, engine excluded from ReadyToRun | 11 | +0.52% / −0.39% | +0.71% / −0.50% | +0.01% / −0.34% | −0.03% / −0.77% |

The next comparison should separate the change to the shared payload builder from the new iterator. Compare a rebuild of A, extraction alone and a separate left implementation on a quiet host. Check default Q5 and tight Q9 before expanding to Q13. Keep both session lengths and report every order.

## Reproduce the measurements

Follow the [installed wheel and isolation commands](indexed-left-replay.md#reproduce) on Linux x86-64. This run used a Threadripper 3970X, .NET SDK 11.0.100, CPython 3.12, PyArrow 26.0.1, DuckDB 2.0.0 and its matching extension. Pin one hardware thread per job. Use one worker, one Parquet reader and one reference thread. Set the query, scale and session count from the tables. The default limits were 256 MiB and 1,000,000 rows. Tight limits were 64 MiB and 32,768 rows. Both allowed 1 GiB of spill. Use `--no-batch-join-probe` for the Q13 bypass.

| Installed Linux wheel | SHA-256 |
| --- | --- |
| Baseline A | `6e113469931a4b4b3eb63af0cac7dff78deae2895b4dde3998c9a14662ab90fd` |
| Experimental D | `4cace2d69da4ee3b3f338a5e45c24a8d2dd76428428f5569d453214090b4b243` |

The baseline engine matches `d594ef0`. The prototype was a local modification of `84061c6` with unchanged runtime dependencies. Only the baseline is available from the checkout. Use the [repeated action driver](tpch.md) at `393dc58` with `--runs 2 --warm-repeats 30 --phase-timings` for long sessions. The short runs used the original single-repeat default. For the two diagnostic rows set `DOTNET_TieredCompilation=0` inside the isolated command. Add `DOTNET_ReadyToRunExcludeList=QEngine` for the final row.

We compared normalized answers, schemas, input hashes, limits and path counters. Tracked memory and spill returned to zero. All runs used generated Parquet, loopback only, and 16 GiB RAM and 20 GiB disk reserves. Iceberg endurance ran on separate cores on the same host.

The first unchanged Q9 comparison had one pair differing by 54% with 45.9% activity on the sibling hardware thread. We screened for sibling activity below 10% in every invocation of both quartets and repeated the full comparison after a noisy observation. Of 42 short comparisons, 28 met that condition. The tables pair both orders on the same CPU where possible. Two additional qualifying reverse orders on other cores measured −0.79% for Q9 and −43.66% for Q13 at scale 0.1. Six of seven long comparisons passed the screen. The excluded reverse order with tiering off had 25.7% sibling activity. These are shared-host observations. A release decision would also need a quiet repeat and a full suite comparison.
