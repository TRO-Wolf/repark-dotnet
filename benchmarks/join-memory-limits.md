# When Q9 and Q10 spill

**Q9 first spilled the orders table at 192 MiB in this sweep.** At 128 MiB the partsupp table also spilled. Q10 kept the 37,500-row customer input in memory through 128 MiB and spilled it at 64 MiB even with a million-row allowance. Raising the row cap alone would leave that spill in place.

These are observations at the tested limits. Other operators can already hold memory when a build starts. Input shape, batch boundaries, projected columns and retained parent buffers all affect admission.

## Memory and disk

We used the installed engine from `4342653` with the same engine sources at `d594ef0`. The generated scale factor (SF) 0.25 inputs included 1,499,579 line items. We set one worker, one Parquet reader and one DuckDB thread. Each run allowed 1 GiB of spill. The first four limits used 1,000,000 state rows. The last row per query held memory at 64 MiB and reduced the cap to 32,768. The [session-length comparison](q10-session-length.md) examines Q10 without spilling at the default 256 MiB limit.

Each cell with two values reports the first and second pass separately. The second pass reversed the order of the four memory budgets. Each pass used two baseline invocations with three sessions per invocation. Times include Python collection. These tables use only unmodified engine results. Buffered rows count completed in-memory builds, including small dimensions. Tracked peak is the engine's high-water mark across operators. Disk peak can be lower than cumulative writes as the engine releases completed partitions.

| Query | Limit MiB | Warm ms | First pull ms | Cold ms | Buffered rows | Indexed replay rows | Tracked MiB | Written MiB | Peak disk MiB | Spill runs |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q9 | 256 | 457.44 / 453.22 | 456.72 / 452.49 | 617.73 / 619.57 | 580,178 | 0 | 83.51 / 83.51 | 0.00 / 0.00 | 0.00 / 0.00 | 0 |
| Q9 | 192 | 529.87 / 535.43 | 529.19 / 534.74 | 703.33 / 716.01 | 205,178 | 375,000 | 32.57 / 32.57 | 12.28 / 12.28 | 12.28 / 12.28 | 16 |
| Q9 | 128 | 614.05 / 609.58 | 613.36 / 608.94 | 790.44 / 776.13 | 5,178 | 575,000 | 7.45 / 7.46 | 25.12 / 25.12 | 17.99 / 17.96 | 32 |
| Q9 | 64 | 605.94 / 608.58 | 605.25 / 607.92 | 775.53 / 782.15 | 5,178 | 575,000 | 7.01 / 7.01 | 25.12 / 25.12 | 17.99 / 17.99 | 32 |
| Q9 | 64, row cap | 615.26 / 641.75 | 614.61 / 641.14 | 782.21 / 794.86 | 5,178 | 575,000 | 5.14 / 5.16 | 25.29 / 25.29 | 18.08 / 18.05 | 48 |
| Q10 | 256 | 425.36 / 426.62 | 424.85 / 426.09 | 611.09 / 612.53 | 51,742 | 0 | 33.96 / 33.96 | 0.00 / 0.00 | 0.00 / 0.00 | 0 |
| Q10 | 192 | 418.04 / 430.04 | 417.47 / 429.47 | 611.31 / 615.20 | 51,742 | 0 | 33.96 / 33.96 | 0.00 / 0.00 | 0.00 / 0.00 | 0 |
| Q10 | 128 | 423.67 / 430.27 | 423.10 / 429.72 | 611.47 / 607.98 | 51,742 | 0 | 33.96 / 33.96 | 0.00 / 0.00 | 0.00 / 0.00 | 0 |
| Q10 | 64 | 599.38 / 624.91 | 598.76 / 624.24 | 794.84 / 814.96 | 14,242 | 0 | 17.92 / 17.92 | 7.63 / 7.63 | 7.63 / 7.63 | 16 |
| Q10 | 64, row cap | 631.45 / 635.26 | 630.89 / 634.69 | 834.18 / 837.40 | 14,242 | 0 | 20.57 / 20.57 | 7.63 / 7.63 | 7.63 / 7.63 | 16 |

## Where the budget goes

In a separate diagnostic build we recorded the Arrow prefix reservation including owner and list overhead, then the index reservation for the corresponding full build or largest partition. A prefix ending before the input finishes will be replayed into staging. Its reservation and the later partition index need not coexist. For the customer table the ordinary scalar partition figure includes copied rows. These are budget charges, independent of measured process RSS.

| Input | MiB | Prefix rows | Prefix MiB | Final build | Partitions | Index or state MiB |
| --- | --- | --- | --- | --- | --- | --- |
| orders | 256 | 375,000 | 4.35 | Resident payload | — | 45.78 |
| orders | 192 | 286,720 | 3.32 | Indexed replay | 8 | 5.72 |
| orders | 128 | 188,416 | 2.18 | Indexed replay | 8 | 5.72 |
| orders | 64 | 90,112 | 1.04 | Indexed replay | 8 | 5.72 |
| orders | 64, row cap | 32,768 | 0.38 | Indexed replay | 16 | 2.86 |
| partsupp | 256 | 200,000 | 6.14 | Resident payload | — | 24.42 |
| partsupp | 192 | 200,000 | 6.14 | Resident payload | — | 24.42 |
| partsupp | 128 | 163,840 | 5.03 | Indexed replay | 8 | 3.09 |
| partsupp | 64 | 81,920 | 2.52 | Indexed replay | 8 | 3.09 |
| partsupp | 64, row cap | 32,768 | 1.01 | Indexed replay | 8 | 3.08 |
| customer | 256 | 37,500 | 6.27 | Resident hash | — | 10.30 |
| customer | 192 | 37,500 | 6.27 | Resident hash | — | 10.30 |
| customer | 128 | 37,500 | 6.27 | Resident hash | — | 10.30 |
| customer | 64 | 24,576 | 4.11 | Scalar replay | 8 | 3.77 |
| customer | 64, row cap | 24,576 | 4.11 | Scalar replay | 8 | 3.77 |

The [buffered build](../src/QEngine/Operators/BufferedJoin.cs) checks the index and retained Arrow owners against one fifth of the memory available to that build. At 256 MiB the orders index cost 48,002,048 bytes and its prefix another 4,557,408. At 192 MiB those two reservations alone exceed one fifth of the entire query limit. With a 32,768-row cap, changing from eight to sixteen [orders partitions](adaptive-join-partitions.md) let each partition fit ordinary replay while cutting the largest order index from 5.72 MiB to 2.86 MiB.

## Q9 probe accounting

At SF 0.1 the diagnostic build spent 24.4 ms building the two large hash indexes and allocated about 29 MB on the driving thread for that work. Key lookup took 10.8 ms. Calculating the estimated probe row size at 160,800 output positions took 56.5 ms. Empty timing scopes alone took 7.8 ms across the same number of calls. At SF 0.25 the row-size calculation took 141.6 ms over 398,160 positions, with 20.0 ms in the separate empty-scope control. Timing individual rows distorts this workload. These durations cannot be subtracted from uninstrumented execution time to predict savings.

We tested two local variations using [the existing fixed-row check](../src/QEngine/Arrow/RetainedSize.cs) and continuing to reserve each emitted match. The first calculated the charge once per eligible hash input batch. At SF 0.25 it covered three of the five joins. The second calculated it on the first match of an empty output selection in [the shared writer](../src/QEngine/Operators/JoinProbe.cs), covering both hash and indexed replay.

The acceptance rule required each warm reduction to exceed its matched same-wheel movement in both execution orders, at both scales, on two physical cores. We held both variants out of the engine.

| Variant | SF | Warm reductions | Exceeded control | Largest same-wheel movement |
| --- | --- | --- | --- | --- |
| Hash input | 0.1 | 2.05–8.27% | 2 of 4 | 2.82% |
| Hash input | 0.25 | 2.14–8.25% | 3 of 4 | 2.64% |
| Output selection | 0.1 | 3.50–10.19% | 3 of 4 | 5.00% |
| Output selection | 0.25 | 7.20–10.86% | 4 of 4 | 1.62% |

The second variant reduced warm time in all eight comparisons. Its smallest improvement at SF 0.1 was 3.50% against 3.86% movement on the same wheel, with one invocation pair 0.95% slower. Sixty generated checks matched the baseline on output and accounting. The timing evidence still missed the predeclared criterion.

### Mixed probe rows on December 14, 2026

**The prototype skipped about 92% of top-level size calculations on Q9.** We tested whether the [join output buffer](../src/QEngine/Operators/JoinProbe.cs) could reuse the constant part of a row's charge when other columns still varied. For each new selection it computed the fixed portion once, then used a 64-bit mask to visit the remaining columns on every match. Each plan held two 64-bit integers and no Arrow references. Columns with nulls, nested values and variable-width arrays kept their per-row charges. Batches wider than 64 columns used the general calculation. The reservation still happened on every match.

The baseline used `67c46c0`. We built two isolated variants from the same engine source, one for timing and a separate build that recalculated the [general row charge](../src/QEngine/Arrow/RetainedSize.cs) at every output position and failed on any byte difference. The latter also counted calls to `RetainedSize.Value` made directly by the row calculation. Counts exclude recursion inside a nested value, build-side payloads and the diagnostic comparison itself. Candidate counts include the one-time charge calculation for each fixed column.

| Linux 0.88.0 wheel | SHA-256 |
| --- | --- |
| Baseline | `6cb217bf09fffd17268ae1447bd1c1e435aa468305c560163bcbcb3a635128f0` |
| Candidate | `d60fc14acb0b1bcfafcda7deadad02da3be1a3453104cc07952b3189401d8de8` |
| Diagnostic | `35eb3c3cec3cd30285c9d197a2713fe7c0f652854eef3c1cadb0b2f7336d5371` |

Use the [single-worker Q9 procedure](q9-runtime.md#reproduce) with one cold action, one warm action and one separate profile. Use 64 MiB and 32,768 state rows for Q9 and Q13 and the default limits for Q5 and Q1. Each row below sums the diagnostic counts across those three executions on the same generated input. Mixed rows have both fixed and varying columns.

| Query | Scale | Probe output positions | Mixed rows | General calls | Candidate calls | Reduction |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q9 | 0.1 | 482,400 | 289,440 | 3,666,240 | 296,928 | 91.90% |
| Q9 | 0.25 | 1,194,480 | 716,688 | 9,078,048 | 739,320 | 91.86% |
| Q13 | 0.1 | 459,954 | 0 | 459,954 | 48 | 99.99% |
| Q5 | 0.1 | 229,971 | 59,439 | 1,328,172 | 65,877 | 95.04% |

All 2,366,805 charges matched. Q1 at SF 0.1 verified the path with no join output. The baseline, candidate and diagnostic wheels agreed on typed results, query controls and spill run counts for all five workloads. The isolated Release build passed 291 tests including wide and sliced inputs, nulls, decimals, nested structures, cancellation and spill. Peak memory and spill bytes varied across Q9 processes, including runs of the unchanged wheel. The comparison within each diagnostic worker checks the same row on both paths.

We also compared all 22 queries at SF 0.1 with the default limits, a single worker and one warm repeat. All three wheels returned the same 5,684 rows across the suite, peaked at 72,205,917 tracked bytes and wrote no spill files. The diagnostic wheel verified another 1,904,982 charges across 20 workers that used the probe buffer. This pass checked correctness only.

For timing, restore the [30 warm actions](q9-runtime.md#reproduce) at SF 0.1 on one logical CPU. Keep the runtime defaults and omit diagnostic hooks. Run the unchanged wheel on both sides of the first and last sequences. In the middle two, A is the baseline and B is the candidate. The warm median pools 60 actions per side. The [session total](tpch.md#timing-and-evidence) is the median of two sums per side, each including one cold and 30 warm actions.

| Builds | Order | Warm A / B ms | Change ms | Ratio | Session A / B s | Paired warm changes | Peak sibling activity |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Control | ABBA | 290.21 / 347.38 | +57.17 | 1.197 | 11.22 / 12.32 | -6.85%, +30.06% | 40.05% |
| Candidate | ABBA | 421.53 / 380.91 | -40.62 | 0.904 | 13.59 / 12.87 | -17.32%, +24.41% | 73.35% |
| Candidate | BAAB | 380.01 / 302.08 | -77.94 | 0.795 | 13.85 / 9.77 | -22.53%, -23.80% | 51.38% |
| Control | BAAB | 280.37 / 314.07 | +33.70 | 1.120 | 11.20 / 12.66 | -11.46%, +14.78% | 6.14% |

All 16 Q9 timing invocations passed result verification. ABBA reduced warm time by 9.64%, below the control movement of 19.70%, and one pair regressed by 24.41%. BAAB reduced warm time by 20.51% against 12.02% control movement. Neither candidate order passed the [sibling activity screen](q9-runtime.md#uninstrumented-session-comparisons). Across all 16 runs the separate Q9 profiles reported 3.54–3.62 MiB peak tracked state, about 10.12 MiB written in 32 spill runs and 38.27–38.51 MiB worker allocations. Peak live spill was 6.92–7.32 MiB. The supervisor sampled process-tree RSS peaks of 463.54–562.11 MiB including the driver and reference engine.

Keep the original calculation. This experiment establishes fewer calls and equal charges on the tested inputs. Reconsider the prototype only if warm and session gains exceed control movement in both orders on quiet cores at both scales. Check the remaining queries for regressions before adoption.

## Reproduce the budget sweep

Use the [installed-wheel procedure and resource limits](resident-dimension-joins.md#reproduce) with the wheel labeled B there. Its SHA-256 is `6e113469931a4b4b3eb63af0cac7dff78deae2895b4dde3998c9a14662ab90fd`. Set `--scale-factor 0.25 --queries 9,10 --runs 3 --phase-timings`. Keep the processor count, execution parallelism, Parquet parallelism and DuckDB threads at one. Multiply each MiB limit by 1,048,576 for `--max-memory-bytes` and set `--max-state-rows` to the cap above. Use the same pinned physical core for both passes and check the generated input hashes and DuckDB results.

For the diagnostic breakdown, sample the prefix account after the build reader stops and before replay. Capture the existing [payload estimate](../src/QEngine/Operators/IndexedJoinReplay.cs) on successful admission, and the reservation just after each partition index is built in the [replay loop](../src/QEngine/Operators/JoinSpill.cs). Keep these measurements separate from timed runs. The two discarded probe experiments used default limits, with five sessions per invocation at SF 0.1 and four at SF 0.25. Their estimates and timing probes are absent from release builds.
