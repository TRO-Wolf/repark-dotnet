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

The [follow-up comparison](#isolating-the-q5-change-across-builds) separates the shared payload builder from the new iterator and includes a fresh rebuild of A.

## Reproduce the measurements

Follow the [installed wheel and isolation commands](indexed-left-replay.md#reproduce) on Linux x86-64. This run used a Threadripper 3970X, .NET SDK 11.0.100, CPython 3.12, PyArrow 26.0.1, DuckDB 2.0.0 and its matching extension. Pin one hardware thread per job. Use one worker, one Parquet reader and one reference thread. Set the query, scale and session count from the tables. The default limits were 256 MiB and 1,000,000 rows. Tight limits were 64 MiB and 32,768 rows. Both allowed 1 GiB of spill. Use `--no-batch-join-probe` for the Q13 bypass.

| Installed Linux wheel | SHA-256 |
| --- | --- |
| Baseline A | `6e113469931a4b4b3eb63af0cac7dff78deae2895b4dde3998c9a14662ab90fd` |
| Experimental D | `4cace2d69da4ee3b3f338a5e45c24a8d2dd76428428f5569d453214090b4b243` |

The baseline engine matches `d594ef0`. The prototype was a local modification of `84061c6` with unchanged runtime dependencies. Only the baseline is available from the checkout. Use the [repeated action driver](tpch.md) at `393dc58` with `--runs 2 --warm-repeats 30 --phase-timings` for long sessions. The short runs used the original single-repeat default. For the two diagnostic rows set `DOTNET_TieredCompilation=0` inside the isolated command. Add `DOTNET_ReadyToRunExcludeList=QEngine` for the final row.

We compared normalized answers, schemas, input hashes, limits and path counters. Tracked memory and spill returned to zero. All runs used generated Parquet, loopback only, and 16 GiB RAM and 20 GiB disk reserves. Iceberg endurance ran on separate cores on the same host.

The first unchanged Q9 comparison had one pair differing by 54% with 45.9% activity on the sibling hardware thread. We screened for sibling activity below 10% in every invocation of both quartets and repeated the full comparison after a noisy observation. Of 42 short comparisons, 28 met that condition. The tables pair both orders on the same CPU where possible. Two additional qualifying reverse orders on other cores measured −0.79% for Q9 and −43.66% for Q13 at scale 0.1. Six of seven long comparisons passed the screen. The excluded reverse order with tiering off had 25.7% sibling activity. These are shared-host observations. A release decision would also need a quiet repeat and a full suite comparison.

## Isolating the Q5 change across builds

**The Q5 cause remains open.** An unchanged source rebuild moved Q5 by more than either experiment that isolated one change. That makes a speed comparison against only one build of each source insufficient to distinguish an implementation cost from build variation or host load.

This follow-up used the procedure above with the driver at `3fbd9f2`, the same A and D wheels and three new installed Linux wheels. R rebuilt the baseline without changing runtime source. E applied only D's extraction of the shared payload builder. F left the inner join source intact and gave the isolated left iterator a private copy of the builder. F was a diagnostic, and duplicating the builder would create ongoing maintenance work. Each new build passed 78 native tests, 32 installed replay tests and the 28-case oracle.

| Build | SHA-256 |
| --- | --- |
| R | `2fe3fb7c2e0cf693955ae4d40c072ee63ee1158ffc8e2092dec9ec9662afa585` |
| E | `61a7e91f77ca009d6256a6fa7f78e2f697f1b297a2b67f7bc26a125d639b4c3a` |
| F | `358d933475d30622640a47104ba8ca1e411054f2a3dc95fea5ed966b7556b91c` |

The short comparisons used five sessions per invocation at SF 0.1. Each column shows the two orders as above. The unchanged A/A comparison ran separately for each order and build. The last column counts slower Q5 pairs out of four.

| Build | Default Q5 control | Default Q5 change | Tight Q9 control | Tight Q9 change | Slower Q5 pairs |
| --- | --- | --- | --- | --- | --- |
| R | +0.22% / −0.05% | −1.47% / −2.77% | +3.54% / −1.17% | −0.38% / −1.34% | 0 |
| E | −0.49% / −0.06% | +1.61% / −1.44% | −1.57% / +1.06% | −1.77% / −2.37% | 1 |
| F | −3.15% / +2.59% | +1.93% / +0.17% | −0.10% / −1.49% | +0.48% / −0.03% | 2 |
| D | +0.11% / −0.77% | +1.62% / +0.43% | +0.07% / +0.28% | −0.99% / −0.61% | 3 |

Q5 again used no indexed rows or spill. R and A had different native executable digests despite matching engine, build script and SDK inputs. One Q5 invocation pair on R changed by −10.35%. E changed direction. F stayed inside its A/A movement in both orders. D was slower in both orders but exceeded its control only in the first. The earlier eight slower pairs remain relevant.

F reduced tight Q13 warm latency from 207.92 to 113.50 ms and 203.96 to 112.12 ms (−45.41% / −45.03%). A/A moved −0.42% / −0.02%. Cold latency fell by 27.7% / 25.9%. Worker allocation went from 59.42 to 28.90 MB, tracked memory from 9.71 to 7.80 MiB and worker pause time from 26–28 to 10–11 ms. Spill stayed at 2.41 MiB written. Sampled process-tree RSS changed by less than 0.5 MiB in either direction.

Of 29 matched short comparisons, 18 passed the same sibling activity screen. One excluded Q9 order on F had an A/A change of −28.75% with 52.4% sibling activity. Only three of twelve 31-action comparisons met the screen. R's pooled warm median changed by −2.95% / −1.44%, with session totals changing by −9.04% / −2.79%. Only the reverse order survived for D, with a +1.27% warm change and +0.87% session total. No long comparison for E or F met the screen. Other local jobs shared this host. These data cannot establish steady-state improvements.

Keep the current execution code. For the next decision, compare independent rebuilds of both sides under quiet conditions before attributing small changes to a source edit. Check generated answers and collect first-pull, GC, RSS and spill evidence for each build. No candidate here has a release-wide performance result.
