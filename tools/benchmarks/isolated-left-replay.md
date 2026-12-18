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

## Independent rebuilds and longer sessions

**Keep the existing join implementation.** The isolated iterator improved tight Q13, but default Q5 slowed in both long-session orders. Tight Q9 showed large within-session swings even when both sides used identical code.

On December 14, 2026 we built A and F twice each using the source at `3fbd9f2` and the same local F patch described above. Each build used a fresh staging directory, locked dependencies, the Release Linux x86-64 settings above, five logical processors and `SOURCE_DATE_EPOCH=1797206400`. A diagnostic hook recorded digests after publish. Within each variant all 396 captured build artifacts matched across rebuilds, and the two wheels matched byte for byte. This result applies only to these four builds. It does not explain the earlier A/R binary difference.

| Build pair | Installed wheel SHA-256 |
| --- | --- |
| A1 and A2 | `32547e6549afe9e0df904e47c250b17fa0ccd8ac614e2b4be396849f7ed415e6` |
| F1 and F2 | `e586c925c2f4ca2110e89af30a826bb9de7714b22863016213288d8535c442b9` |

Each wheel passed the independent 28-case oracle and 32 installed replay tests. Follow [the reproduction steps](#reproduce-the-measurements) with the SF 0.1 driver at `3fbd9f2`, one pinned thread, one reader, one worker and `--phase-timings`. Set `--runs 5 --warm-repeats 1` for short sessions and `--runs 2 --warm-repeats 30` for long sessions. Run Q5 with defaults and Q9 and Q13 with `--max-memory-bytes 67108864 --max-state-rows 32768`. Repeat each quartet in reverse order. Short comparisons ran both build pairs in each order. Long comparisons used the first pair for ABBA and the second for BAAB. The A1/A2 control used the same CPU and order as its comparisons. Other tests shared the machine.

Inputs, SQL, schemas, typed answers and limits matched. Every profile released its tracked memory and spill. Indexed build rows were zero for Q5 and 230,000 for Q9 on both variants. Only F indexed Q13, with 148,318 rows. The screen excluded any comparison in which sibling activity reached 10% in either quartet. Each table entry below gives warm median changes for ABBA and BAAB, respectively. Positive numbers mean slower execution.

| Short sessions | A1/A2 control | A1/F1 | A2/F2 |
| --- | --- | --- | --- |
| Q5 | +0.82% / −0.03% | +0.35% / +4.47% | +1.64% / −1.02% |
| Q9 | −0.19% / −1.60% | +2.08% / +0.46% | +0.80% / +2.11% |
| Q13 | −0.62% / +0.76% | excluded / −45.77% | −45.03% / −47.55% |

The excluded Q13 comparison measured −44.48% at 19.8% sibling activity. Q9 slowed in seven of eight invocation pairs, at worst by 6.81%. Five of eight Q5 pairs slowed, at worst by 4.39%. These are the medians of qualifying quartet medians. Worker CPU and GC refer to the profiled action. RSS is the sampled child-tree peak including the benchmark process.

| Query | Warm ms | Cold ms | Warm first pull ms | Worker CPU ms | Allocated MB | Pause ms | RSS MiB | Tracked peak MiB | Spill written MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q5 | 90.53 → 91.40 | 268.50 → 274.20 | 90.06 → 90.90 | 90.80 → 94.06 | 7.47 → 7.47 | 10.47 → 11.08 | 559.52 → 560.51 | 3.22 → 3.22 | 0 → 0 |
| Q9 | 252.94 → 256.58 | 422.43 → 428.61 | 252.27 → 255.92 | 251.95 → 255.21 | 40.25 → 40.30 | 15.94 → 16.29 | 561.36 → 561.10 | 3.57 → 3.57 | 10.12 → 10.12 |
| Q13 | 206.15 → 112.36 | 351.67 → 258.29 | 205.68 → 111.91 | 206.01 → 113.09 | 59.42 → 28.90 | 26.02 → 10.36 | 561.08 → 561.00 | 9.71 → 7.80 | 2.41 → 2.41 |

Warm Python conversion medians were 0.07, 0.35 and 0.06 ms respectively on both sides. The Q13 savings occurred almost entirely before the first batch.

| Long sessions | Control warm | F warm | F total for one cold and 30 warm actions |
| --- | --- | --- | --- |
| Q5 | +0.88% / −0.03% | +1.61% / +3.59% | +1.64% / +5.29% |
| Q9 | −7.63% / excluded | +5.71% / excluded | +7.60% / excluded |
| Q13 | +0.05% / +0.30% | −46.46% / −48.15% | −45.59% / −48.82% |

Q9's qualifying long order had paired changes of +56.20% and −17.59%. The reverse order had 13.3% sibling activity on the control and one pair doubled in duration. Its excluded pooled change was +35.86%. No steady-state Q9 inference is justified.

### Q9 within a session

A follow-up used **only the unchanged A wheel**. Repeat the long Q9 command above, setting `DOTNET_TieredCompilation=0` inside the loopback wrapper for B only. Each row pools four sessions per setting. The early and late columns are medians across warm actions 1–10 and 21–30. Both orders passed the sibling screen.

| Order | Early ms, default → off | Late ms, default → off | Cold ms, default → off | Session seconds, default → off |
| --- | --- | --- | --- | --- |
| ABBA | 249.32 → 246.40 | 524.01 → 245.68 | 422.69 → 428.51 | 10.97 → 7.85 |
| BAAB | 255.87 → 257.71 | 460.04 → 263.34 | 428.03 → 715.25 | 14.31 → 8.86 |

The late slowdown diminished in both orders. Cold time increased by 287 ms in the second order. Profiled allocation differed by at most 0.12 MB, spill stayed at 10.12 MiB, and sampled tree RSS ranged from 559 to 563 MiB. Keep runtime defaults. Capture runtime compilation events and per-action CPU on a quiet host to distinguish background compilation from generated code and scheduling costs. Compare Q5 and Q13 alongside Q9 before proposing any runtime change.

## Reusing an integral join key

**Keep the current row copy.** With a 64 MiB limit and 32,768 state rows, spilled Q13 reads a boxed key and can read the same column again to copy a row. Our local prototype reused the existing box for one non-null Int32 or Int64 key. Both [partition staging](../../src/QEngine/Operators/Joins/JoinPartitions.cs) and [spill replay](../../src/QEngine/Operators/Joins/JoinSpill.cs) passed the column ordinal to the copy. Other key shapes kept the original path. Accounting still charged the full row and key.

The goal was to save at least 3 MiB of managed allocation per profiled action at SF 0.1 and to scale that saving with input size. At SF 0.1 the earlier diagnostic counted 148,318 replay rows and 32,769 staging calls. Avoiding a 24-byte box on every call would save about 4.14 MiB. That prediction held only on the smaller input.

We used the [installed wheel setup](#reproduce-the-measurements) above with default runtime settings. The A wheel used `74a0909`. B used the same engine source at `c0b7379` with just the local change described here. The two 0.88.0 Linux x86-64 wheel SHA-256 values were `a0b851776567347abc4b5dac34d5eab2082148011982bdd80145602e88e75791` and `24d889202ccf7a3bc7d7d404a823c892a4b74665222fe0b26150731495436699`.

Run the [driver](tpch.py) from `f4ce616` with `--queries 13 --runs 1 --warm-repeats 3 --phase-timings --duckdb-threads 1 --execution-parallelism 1 --parquet-parallelism 1 --max-memory-bytes 67108864 --max-state-rows 32768`. Set `--scale-factor 0.1` on CPU 7 and `--scale-factor 0.25` on CPU 6. At each scale run four groups of fresh workers in sequence. Start with an unchanged A/A control in ABBA order, compare A/B in ABBA and BAAB order, then repeat the unchanged control in BAAB order. Collect the profile separately after the timed calls.

The inputs contained 15,000 customers and 150,000 orders at SF 0.1, then 37,500 customers and 375,000 orders at SF 0.25. All 16 invocations at each scale agreed on input hashes, limits, schemas and typed answers, including 37 and 39 output rows respectively. The allocation columns below show the change in median whole-worker bytes per profile, based on two processes per side in each order. The paired range covers both individual A/B changes.

| SF | Order | Unchanged control | Prototype | Paired range |
| --- | --- | ---: | ---: | ---: |
| 0.1 | ABBA | +26,756 | −4,346,480 | −4,346,696 to −4,346,264 |
| 0.1 | BAAB | −4,640 | −4,348,468 | −4,350,672 to −4,346,264 |
| 0.25 | ABBA | −2,592 | −1,683,644 | −1,687,824 to −1,679,464 |
| 0.25 | BAAB | +1,704 | −1,675,396 | −1,678,960 to −1,671,832 |

Every pair saved more than the control variation. The larger input saved only 1.60 MiB per action. Arrow probe rows rose from 15,000 to 370,919. The change only helps where the engine copies a row containing an already boxed key. The [per-customer count](../../src/QEngine/Operators/Aggregates/StatefulOrderedAggregate.cs) became the largest source of allocation at SF 0.25.

The resource table pools 12 baseline workers including unchanged controls and four prototype workers per scale. Allocation and GC counts are medians from the separate profile. Worker peak spans the process lifetime. Tree RSS includes input generation and the reference engine. Sizes are MiB.

| SF | Build | Worker allocation | Join allocation on driving thread | Gen 0 / 1 / 2 collections | Worker peak range | Sampled tree RSS range |
| --- | --- | ---: | ---: | --- | --- | --- |
| 0.1 | A | 56.67 | 47.12 | 9 / 5 / 3 | 124.6–146.1 | 555.7–562.4 |
| 0.1 | B | 52.53 | 42.98 | 8 / 5 / 3 | 133.3–152.4 | 549.5–562.1 |
| 0.25 | A | 302.45 | 65.55 | 45 / 24 / 19 | 123.6–145.3 | 634.8–641.7 |
| 0.25 | B | 300.85 | 63.94 | 46.5 / 26 / 19.5 | 137.8–143.1 | 638.1–639.1 |

At SF 0.1 both builds peaked at 9.71 MiB tracked state and 2.41 MiB live spill, writing 2.41 MiB in 16 runs. At SF 0.25 both peaked at 8.16 MiB tracked state and 9.84 MiB live spill, writing 26.01 MiB in 38 runs. All tracked resources returned to zero. These measurements do not establish a lower working set.

The inner aggregate produced one row per customer. Its exclusive allocation on the driving thread grew from 6.78 MiB to **230.00 MiB** on A. This accounted for about 76% of the larger worker total. At SF 0.1 the [run reducer](../../src/QEngine/Operators/Aggregates/PartialAggregate.cs) combined 132,479 rows into 12,952 partials. At SF 0.25 the aggregate counters recorded 349,759 overflow rows and zero partials. B showed the same change in execution. The sum of all exclusive operator allocations differed from the worker total by less than 35 KiB in every profile. Test whether the [integer pair sorter](../../src/QEngine/Operators/Distinct/IntegerPairSort.cs) can reduce allocation for the uncombined count while preserving nulls, duplicates, group order and limits.

**Latency remains unqualified.** Both cores exceeded the 5% load screen before the run. Sibling activity reached 16.8% in one SF 0.1 group. SF 0.25 warm changes ranged from −29.5% to +22.4% across the four pairs, and an unchanged pair slowed by 28.6%. Cold medians moved in opposite directions between orders at that scale. Warm first pull accounted for nearly all the variation. Median Python conversion stayed below 0.08 ms.

The prototype passed 524 focused .NET tests. Both installed builds agreed on 28 generated replay cases with 104,388 result rows and four quota refusals. Across the 22 default queries at SF 0.1, one cold and one warm action per query matched all 5,684 rows. Neither build spilled and both peaked at 68.86 MiB tracked state. Single profile comparisons on default Q1, Q5 and Q13 showed at most 0.01 MiB difference in worker allocation. Tight Q9 differed by 0.13 MiB. These controls provide no reason to change the default join.

## Typed sorting for uncombined counts

The [ordered aggregate](../../src/QEngine/Operators/Aggregates/StatefulOrderedAggregate.cs) receives all 349,759 joined rows at SF 0.25 when partial aggregation produces no reductions. Our local prototype passed one integer key and one integer `COUNT(column)` argument to the existing [integer pair sort](../../src/QEngine/Operators/Distinct/IntegerPairSort.cs) when its normal width and limit checks passed. Ordering ties by the argument preserves the count. Only the original key defines group boundaries. Null arguments contribute zero, including for a group with no non-null values. Partial counts already reduced to a sum, other aggregates and unsupported inputs keep the general path.

We targeted at least 100 MiB less managed allocation per profiled worker action with no increase in tracked peak state or spill traffic. Both installed Linux x86-64 0.88.0 wheels used engine revision `aad60f9`. A used the unchanged source with wheel SHA-256 `93d28c93df399b908a4c1658e1e3634fe958f9a58b8503f9150517c29f9c1302`. B added only the local sort selection and tests, with wheel SHA-256 `48a20196f38d8a03e84456fc17ffea60022c3a494a0de394dfdddd5a4e8a453f`.

Use the [integral key experiment](#reusing-an-integral-join-key) command with the driver at `b59743a`, SF 0.25 and CPU 6. In each of 16 fresh single-worker invocations run one cold and three warm actions followed by a separate profile. Run A/A in ABBA order, A/B in ABBA and BAAB orders, then A/A in BAAB order. The 12 baseline and four prototype workers include the unchanged controls.

Every invocation returned the same 39 typed rows with matching inputs and limits. The pair sorter processed 39 rows in A and 349,798 in B. The table shows the range across individual profiles. Allocation attributed to the customer count covers the driving thread. Worker allocation covers the entire managed process during that separate profile. Worker peak memory covers the lifetime of that worker. Sampled tree RSS also includes input generation and the reference engine.

| Measure | A | B |
| --- | ---: | ---: |
| Customer count self allocation, MiB | 230.003–230.018 | 49.015–49.018 |
| Worker allocation, MiB | 302.449–302.495 | 121.395–121.404 |
| Gen 0 / 1 / 2 collections | 44–46 / 24–26 / 19 | 21–22 / 13–16 / 13 |
| GC pause, ms | 109.43–129.82 | 34.10–40.03 |
| Peak tracked state, MiB | 8.161 | 7.500 |
| Peak live spill, MiB | 9.843 | 7.936 |
| Spill written, MiB | 26.009 | 14.113 |
| Spill runs | 38 | 30 |
| Worker peak, MiB | 120.83–141.41 | 110.87–130.45 |
| Sampled tree RSS, MiB | 626.09–735.52 | 604.96–634.45 |

**The allocation and spill targets held.** Every B profile saved over 181 MiB of worker allocation and wrote 45.7% fewer bytes. Tracked state and live spill returned to zero. The process memory ranges overlap.

**Exclude these timings from the release decision.** The physical core reached 15.1% activity before testing, above the 5% limit. Sibling activity during execution peaked at 7.4%. Warm medians with identical builds moved by −2.8% in ABBA and +12.2% in BAAB, with one unchanged pair up 34.5%. These timings record the observed trade-off for the memory experiment.

| Order | Warm ms A → B | Delta ms | Ratio | Cold ms A → B | First pull ms A → B |
| --- | ---: | ---: | ---: | ---: | ---: |
| ABBA | 1,330.60 → 591.00 | −739.60 | 0.444 | 1,485.43 → 778.71 | 1,330.09 → 590.58 |
| BAAB | 1,408.82 → 580.64 | −828.18 | 0.412 | 1,470.03 → 751.05 | 1,408.46 → 580.19 |

Warm Python conversion took 0.07 ms on both sides. The four warm pairs fell by 54.4–64.5%. Short sessions with one cold and three warm actions had medians of 5.93 → 2.67 seconds and 6.68 → 2.69 seconds. Recheck both orders and controls on a quiet core, then check Q9, Q5 and smaller Q13 sessions before considering a change to the engine.

The prototype passed 2,163 .NET tests, including early disposal, cancellation, spill refusal and partial aggregation. Both installed wheels passed 32 generated cases covering all four Int32 and Int64 key and argument combinations with nulls, duplicates, skew, multiple runs and four quota refusals. Their default SF 0.1 runs matched all 5,684 rows across 22 queries, with one cold and one warm action per query. Neither spilled. On tight SF 0.1 Q13, both builds combined 132,479 input rows and sorted just 37 integer pairs. A single profile per build measured 56.67 and 56.72 MiB of worker allocation there.

### Q13 across state limits

**The benefit followed the input to the sort.** Matching the 37,500 customer rows with a 37,500-row limit did not switch the plan. Under both adjacent limits the baseline sent 345,716 rows into the ordered reduction without combining them. At 65,536 the partial reducer combined 341,263 input rows into 33,404. Both wheels then took the same path. [Join replay](../../src/QEngine/Operators/Joins/JoinSpill.cs) checks the number of build rows in each partition and its estimated bytes against the available budget.

Use the [same two wheels](#typed-sorting-for-uncombined-counts), generated SF 0.25 inputs and one worker, reader and DuckDB thread. Run the driver at `f53aafb` on CPU 13 with `--queries 13 --runs 1 --warm-repeats 1 --profile-repeats 2 --phase-timings --max-memory-bytes 67108864`. Set `--max-state-rows` and the process order as shown. Each process ran one cold and one warm action before two separate profiles. All 16 processes agreed on all 39 typed result rows. Each of the 32 profiles ended with zero tracked state and spill.

The target was at least 40% less worker allocation when the prototype sorted over 300,000 extra integer pairs, with no resource regression on the partial reduction path. The table reports medians over four profiles per wheel and limit. Sizes are MiB.

| Row limit | Order | Extra typed rows in B | Worker allocation A → B | Reduction | Tracked peak A → B | Peak live spill A → B | Spill written A → B | Runs A → B |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 16,384 | ABBA | 365,771 | 352.69 → 119.48 | 66.12% | 6.27 → 5.18 | 9.84 → 7.35 | 32.38 → 14.47 | 62 → 43 |
| 37,499 | BAAB | 345,716 | 310.10 → 128.84 | 58.45% | 8.81 → 8.44 | 10.19 → 8.01 | 25.39 → 14.03 | 34 → 28 |
| 37,500 | ABBA | 345,716 | 310.11 → 128.83 | 58.46% | 8.81 → 8.44 | 10.19 → 8.01 | 25.39 → 14.03 | 34 → 28 |
| 65,536 | BAAB | 0 | 136.52 → 136.52 | 0.00% | 19.04 → 19.04 | 6.02 → 6.02 | 6.02 → 6.02 | 16 → 16 |

At the three lower limits the baseline recorded 22 generation 2 collections per profile and the prototype recorded 13–15. At 65,536 both recorded 10. The highest observed worker peak at 65,536 rose from 153.46 to 155.52 MiB. With only two workers per build we cannot rule out a small increase. At 16,384, peak worker memory rose from 121.94 to 125.43 MiB and the largest tree RSS sample rose from 637.64 to 736.94 MiB. Separate generation and reference-engine memory from the measured query before attributing the tree difference to the sorter.

The initial CPU screen reached 14.1% busy, above the 5% limit. Exclude timings and retain the existing implementation. On a quiet host, test the interval between 37,500 and 65,536 rows with both orders and unchanged controls. Include smaller counts and the other join workloads.

### Q13 memory by phase

**Input generation set the peak in all eight fresh processes.** Repeating the 16,384-row case above in both ABBA and BAAB order produced the following minimum, median and maximum peaks in MiB across four processes per wheel. The two query phases include the Python driver and each engine's children. The worker row uses the maximum reported by either native profile in each process.

| Measurement | A | B |
| --- | ---: | ---: |
| Sampled tree during generation | 732.82 / 733.96 / 737.04 | 730.90 / 733.23 / 735.15 |
| Sampled tree during DuckDB | 286.55 / 288.07 / 288.49 | 281.02 / 287.51 / 288.34 |
| Sampled tree during QEngine | 364.31 / 370.15 / 378.04 | 369.80 / 369.90 / 373.99 |
| Driver high-water mark after generation | 733.20 / 733.30 / 733.40 | 732.36 / 732.51 / 732.91 |
| Native worker peak | 122.04 / 126.95 / 133.92 | 124.98 / 125.22 / 129.20 |

To reproduce the measurement, keep the preceding command and wheels. Set the [supervisor](../../scripts/ci/watch_resources.py) interval to 0.1 seconds. Record UTC with Python's `time.time_ns()` around each whole call to `generate`, `duckdb_query` and `qengine_query` in the [driver](tpch.py). Assign each timeline sample to its enclosing interval and check that the largest sample across all intervals and gaps matches the supervisor peak. On Linux record `resource.getrusage(resource.RUSAGE_SELF).ru_maxrss` at the same boundaries. This cumulative driver measure includes in-process DuckDB work and excludes the .NET child. It never rose above the generation mark during either query in these runs.

All 39 ordered rows matched in each process. Each of the 16 profiles released all tracked state and spill. Median worker allocation stayed at 352.70 MiB for A and 119.48 MiB for B. The earlier 99.30 MiB difference in sampled tree peaks did not repeat. The earlier run lacked phase boundaries, so its cause remains unresolved. Use per-phase samples alongside whole-tree peaks for future comparisons. This check provides no timing evidence for changing the runtime.

### Rechecking the count sort on CPU 9

The [sort-only builds](#typed-sorting-for-uncombined-counts) ran on a second physical core with the same 64 MiB and 32,768 rows at SF 0.25. Use the same procedure with driver `cb1c1e9`, CPU 9, `--memory-phases`, one cold and three warm actions, then a separate profile. Sample every 0.1 seconds with 18 GiB RAM and 20 GiB disk reserved. Each row reports four fresh workers. Sessions sum the four timed actions per process, excluding the profile.

| Group | Peak sibling | Cold ms | Warm ms | Warm Δ ms | Ratio | Session seconds | Warm pair changes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Unchanged ABBA | 1.54% | 1465.99 → 1439.36 | 1359.85 → 1277.29 | -82.56 | 0.939 | 6.56 → 5.49 | -6.1% / -6.1% |
| Candidate ABBA | 10.42% | 1454.89 → 761.18 | 1360.53 → 580.55 | -779.98 | 0.427 | 6.32 → 2.63 | -58.5% / -55.6% |
| Candidate BAAB | 12.88% | 1488.99 → 735.72 | 1638.98 → 575.09 | -1063.89 | 0.351 | 6.52 → 2.46 | -66.9% / -63.0% |
| Unchanged BAAB | 6.59% | 1463.72 → 1665.91 | 1379.32 → 2478.84 | +1099.53 | 1.797 | 6.78 → 8.40 | +86.8% / +73.5% |

**Keep the sort experimental.** The highest load on either hardware thread was 2.6% during four five-second checks before execution. Sibling activity reached 10.42% during ABBA and 12.88% during BAAB. Both exceeded the 10% limit. The unchanged BAAB comparison also moved by 79.7%, more than the 64.9% candidate change in that order. Median warm first pull took 1359.66 → 580.21, 1638.61 → 574.69 ms in ABBA and BAAB respectively. Python conversion took 0.06 → 0.06, 0.07 → 0.07 ms.

All 16 workers matched the 39 ordered rows. The 349,759 overflow rows went through the typed count sort only on the candidate. For the 12 baseline and four candidate profiles, median worker allocation was 302.45 → 121.40 MiB and generation 2 collections fell from 19 to 13. Median GC pause time totaled 118.05 → 32.28 ms. Tracked peak state was 8.16 → 7.50 MiB and live spill peaked at 9.84 → 7.94 MiB. The baseline wrote 38 runs and the candidate wrote 30, with 26.01 → 14.11 MiB written. All tracked resources returned to zero.

Worker lifetime peaks ranged from 122.66–143.43 → 111.38–130.40 MiB, with sampled tree peaks of 367.46–388.64 → 355.88–374.06 MiB during QEngine calls. Complete tree peaks reached 737.87 → 737.82 MiB including generation. Retain the smaller Q13, Q5 and Q9 controls for the next isolated comparison.

### Counting runs after the typed sort

**Keep the original reducer.** After the [typed sort](#typed-sorting-for-uncombined-counts), a second prototype counted contiguous equal keys, summed the validity bits in each run and used the [integer distinct count reducer's output page](../../src/QEngine/Operators/Distinct/DistinctCount.Integer.cs). It still counted duplicates. An active group with no present values emitted zero, including when the group spanned pages. We wanted another 8 MiB reduction in both worker allocation and exclusive allocation for the customer count, with no increase in tracked peak state or spill.

We compared the sort-only wheel above (now A) with the added reducer (B, Linux x86-64 0.88.0 SHA-256 `0d42ccd956d114615240944fa90aca598cbec9be22a0d4b377e8788b6ad07087`). Both used engine revision `aad60f9`. Use the [state limit procedure](#q13-across-state-limits) with driver `ab01b58`, CPU 17, SF 0.25, 64 MiB and both ABBA and BAAB at each limit. Include `--memory-phases` and sample the [process tree](../../scripts/tpch_memory.py) every 0.1 seconds. Each fresh process ran one cold action, one warm action and two separate profiles. This was an allocation experiment. It did not include A/A timing controls.

| State rows | Worker allocation A → B | Customer count A → B | Tracked peak | Live spill peak | Written | Spill runs |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 32,768 | 121.399 → 127.526 | 49.015 → 55.147 | 7.500 | 7.936 | 14.113 | 30 |
| 65,536 | 136.524 → 136.523 | 18.054 → 18.055 | 19.042 | 6.018 | 6.018 | 16 |

Sizes are MiB, with eight profiles per build at each limit. The two allocation columns give medians. The customer count measures the driving thread only. The remaining columns matched across builds. All 16 processes agreed on the 39 ordered rows and every profile released its tracked memory and spill.

- **32,768 rows.** All four process pairs allocated 6.10–6.16 MiB more per worker action on B. Generation 2 collections rose from 12–13 to 14–16 per profile. Median GC pauses totaled 36.19 → 37.16 ms. The output page can reserve 8,192 group slots even when only a fraction of the 8,192 input rows finish a group. It releases that buffer before advancing the merge. Measure the occupied slots before revisiting this design.
- **65,536 rows.** Partial aggregation processed 341,263 input rows. Neither prototype changed the customer count on this path. Paired worker allocation differences stayed below 0.011 MiB. Median GC pauses totaled 221.34 → 206.35 ms.
- **Process memory.** Generation set every tree peak. Median tree peaks during QEngine calls went from 366.22 to 369.06 MiB at the lower limit and 393.73 to 394.99 MiB at the higher one. The highest worker peaks rose from 130.18 to 132.56 MiB and from 152.78 to 157.28 MiB respectively.

The second prototype passed 166 focused native tests. All 32 installed cases matched the original engine and the sort-only prototype, including four spill quota refusals. The simpler sort-only prototype remains the candidate for controlled timing checks.
