# Decimal readers, first actions and compact count pages

This follows the [ordered join and page study](ordered-join-and-decimal-pages.md). The targets were the Q6 delay before the first batch, Q9 GC pauses, Q18 and Q21 cold starts and Q17 spill CPU. Keep the reader for lower GC cost and earlier results, the compilation changes for first actions and the packed pages for lower allocation and spill volume. The CPU impact at scale needs further isolation. Reader counts, query limits, SQL semantics and Python APIs stay unchanged.

## Parquet reads

We first checked whether the two earlier regressions would repeat. O is the revision before the ordered join work. A is the baseline for this study. In the new O/A comparison, Q6 warm time moved 23.23 → 22.77 ms (+2.9% / −6.7% by order), against +3.6% / +16.8% with O/O. That did not reproduce the prior consistent loss. Q9 median pauses rose 3.54 → 4.73 ms (+31.1% / +33.6%), against −1.7% / +5.3% for A/A. Its median Gen 2 count doubled from three to six despite the lower allocation peak. Q6 and Q9 both imported Parquet decimal arrays repeatedly.

The [fixed-width reader](../../src/RePark/Storage/Parquet/ParquetFixedWidthRead.cs) uses ParquetSharp physical columns for eligible local parallel projections. It expands packed optional values, sign-extends the unscaled Int64 amounts backwards in place and copies each column into a separately owned Arrow buffer. A validity bitmap separates a missing value from a zero. The original precision and scale travel with the column. The [operator guide](../../docs/operations.md#measure-parquet-pulls-and-waits) describes the restrictions and `parquetDecimalRows`. Q6 read 600,572 physical rows on this path at SF 0.1. Q9 read 680,572 across two inputs.

### Isolating the reader

B changes only the reader. Times below are ms. The warm first pull includes all work through the first batch. Changes compare warm elapsed within the forward and reverse orders.

| A/B | Warm | Warm change | A/A change | First pull | CPU | GC pause | Gen 2 collections |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Q6 bounded, cores 16–19 | 21.59 → 18.30 | −17.2% / −13.1% | +0.0% / −1.8% | 21.33 → 18.04 | 37.25 → 32.83 | 3.39 → 0.00 | 2 → 0 |
| Q6 bounded, cores 8–11 | 22.10 → 18.63 | −9.2% / −21.9% | −2.1% / −3.7% | 21.83 → 18.38 | 37.81 → 33.73 | 3.49 → 0.00 | 3 → 0 |
| Q9 parallel, spill off | 52.13 → 45.75 | −9.1% / −15.2% | +0.7% / −7.6% | 51.64 → 45.28 | 101.90 → 91.39 | 4.18 → 1.20 | 5 → 0 |

On 16–19, Q6 summed decoder time fell 22.41 → 14.36 ms and driver wait fell 6.74 → 4.11 ms. Warm median absolute deviation rose 1.29 → 1.44 ms. On 8–11 wait fell 7.40 → 5.24 ms and Q4 warm time split −3.1% / +6.3%. Q9 decoder time barely moved (42.65 → 42.51 ms), wait fell 8.86 → 8.08 ms and warm deviation fell 3.42 → 2.09 ms. Median GC pause fell 71.2% / 70.7% on Q9. The GC and reader intervals can overlap. Zero denotes a zero median. Cold action means in table order were 158.29 → 157.67, 159.04 → 168.75 and 223.06 → 227.31 ms.

Q6 peak tracked memory rose from 0.03 to 0.60 MiB. Peak queued payload stayed at 3.25 MiB and worker RSS fell 207 → 182 MiB on 16–19. Q9 tracked memory rose 38.10 → 38.73 MiB with 2.25 MiB queued and RSS 310 → 272 MiB. A separate bounded comparison measured Q9 warm 125.61 → 81.76 ms, CPU 192.92 → 139.43 ms and pauses 16.83 → 2.07 ms with unchanged spill bytes. That comparison had no matching A/A. Q18 and Q21 moved in opposite directions by order there.

### Temporary buffers

The first version added a new 128 KiB builder per full decimal lane. U reuses up to four of them per process. The driver clears them after joining the reader jobs. Live reservations are unchanged from B. The idle payload limit is 512 KiB in addition to the runtime pool. At SF 0.1 with bounded spill, B/U median worker allocation fell from 0.75 to 0.25 MiB on Q6, 12.57 to 11.70 MiB on Q9 and 2.86 to 2.36 MiB on Q17. Q9 warm time split −17.5% / +5.0%. Warm Q6 rose 7.3% / 8.3% against −3.0% / −10.4% for B/B. Warm Q17 rose 6.7% / 11.6% against +1.8% / +2.6%.

The longer B/U repeat on 8–11 measured Q6 warm 19.37 → 20.51 ms (+4.7% / +7.0% against −7.2% / −20.1% for B/B). CPU fell 37.04 → 32.18 ms and allocation 0.75 → 0.24 MiB. Q17 timing split +0.5% / −3.8%. Reuse saves about half a MiB per full-width scan at a cost of roughly 1–1.5 ms of Q6 warm latency versus new builders. Measure the builder clear and queue handoff separately before changing the retention policy.

We also tried extending B to aligned groups in coalesced scans (D). At SF 0.5 Q17 GC pause fell 17.83 → 10.54 ms but CPU rose 7.0% / 12.0% against −10.6% / −29.1% in B/B. Tracked state rose 4.90 → 5.47 MiB. At SF 0.25 Q17 CPU fell 5.9% / 7.3%, while Q18 warm time rose 9.9% / 18.4% and Q9 rose 41.1% / 39.4%. Q9's allocation hardly moved. The host was shared, so these differences cannot establish the cause of each loss. We dropped D. Coalesced groups keep the native stream reader.

## First actions

ReadyToRun publication left five methods on the first-action compilation path. In an untimed JIT diagnostic the fresh and prestarted Q18 sessions both compiled `CompositeGroupTable.AddBatch`, `FindOrInsert` and `GatherJoinStringsIds` with full optimization. Q21 compiled `StringGroupTable.ResolveGroupIds` and `MetricState.AddBatchMapped`. C removes only their `AggressiveOptimization` attributes. The repeated diagnostic no longer listed those methods. Across four separate primed runtime sessions per query, average first-action JIT time fell 49.3 → 26.4 ms on Q18 and 65.5 → 51.2 ms on Q21. Worker compilation totals can include concurrent work.

These A/C comparisons average twelve workers per side and mode. Times are ms. A prestarted session creates the worker before measurement. The interval from schema to first pull excludes time spent obtaining the schema.

| Query | First action | By order | A/A by order | Through schema | Schema to first pull | Warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q18 serial fresh | 210.9 → 194.2 | −7.5% / −8.4% | −4.3% / +1.3% | 77.7 → 78.6 | 132.0 → 114.4 | 45.1 → 44.8 |
| Q18 serial prestarted | 164.9 → 150.2 | −10.0% / −7.8% | −0.5% / 0.0% | 32.1 → 32.7 | 132.0 → 116.5 | 44.3 → 46.4 |
| Q21 bounded fresh | 257.2 → 244.2 | −4.7% / −5.4% | +0.3% / −2.5% | 72.8 → 73.2 | 183.4 → 170.0 | 77.0 → 76.7 |
| Q21 bounded prestarted | 222.6 → 214.1 | −1.2% / −6.5% | +1.8% / −2.3% | 32.8 → 33.5 | 189.1 → 180.0 | 76.9 → 78.1 |

In the 40-call Q18 check, fresh startup improved 209.5 → 193.3 ms but subsequent medians rose 42.1 → 43.7 ms. The prestarted median fell 42.7 → 41.9 ms. Across 36 warm Q21 actions the fresh median moved 88.7 → 87.8 ms and prestarted 91.1 → 92.0 ms. Q21 prestarted first action split by order. In the parallel A/C matrix, Q18 CPU rose 83.75 → 96.64 ms despite flat warm time (41.91 → 41.90 ms). Retain the first-action improvement and recheck longer-session CPU.

## Q17 spill pages

P changes only initial runs with packed key, count and sum. A 4,096-row page fits the existing maximum reader frame and uses fewer IPC headers. Keep every other page limit, including merge staging. The [tests](../../tests/RePark.Tests/DecimalSpillPageTests.cs) inspect private IPC batches, compare wide and compact counts, check nullable sums and enforce a spill quota one byte below the measured peak.

| Scale | Runs | Bytes written | Peak live bytes | Tracked bytes | Worker allocation MiB | CPU ms | Warm ms |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 0.25 | 37 | 9,879,792 → 9,825,312 | 3,700,680 → 3,687,240 | 5,123,136 | 40.28 → 39.74 | 445.96 → 424.98 | 215.73 → 214.77 |
| 0.5 | 115 | 34,026,272 → 33,882,032 | 8,170,488 → 8,158,968 | 5,141,536 | 85.61 → 84.19 | 1188.49 → 939.25 | 485.28 → 458.30 |

A/P worker CPU split +6.3% / −20.6% at SF 0.25, against +22.5% / +1.4% for A/A. At SF 0.5 CPU moved −3.4% / −22.5% against −9.3% / −17.3%. Warm time moved −2.1% / −8.7% against −2.1% / −6.4%. Scan pipeline self time rose 18.3% / 8.7% at that scale. Keep the measurable reduction in spill and allocation. The four-reader result does not isolate a CPU improvement from changing scheduling and load.

With one lane and one reader at SF 0.25, P measured 493.46 → 514.88 ms of worker CPU (−1.6% / −4.6% versus +3.2% / +25.6% in A/A). Warm time was 482.07 → 490.64 ms. This keeps the new parallel decimal reader out of the test. Both sides used 35 runs. Bytes written fell from 10,160,424 to 10,108,344. Individual CPU samples ranged from about 398 to 1,198 ms. The pooled median rose even though each order’s median fell. The single-reader test leaves the CPU effect unresolved.

## Combined engine

E brings together the pooled decimal reader, startup changes and packed pages. Times are ms. Focused runs at SF 0.1 use the matched A/A controls for their placement. At SF 0.5 the control is the earlier four-lane A/A on the same cores. Warm changes below refer to elapsed time.

| A/E | Warm | Change by order | A/A by order | Warm first pull | Worker CPU | GC pause | Allocated MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Bounded Q6 | 22.35 → 19.08 | −12.1% / −17.3% | −11.3% / −6.4% | 22.07 → 18.81 | 40.28 → 32.89 | 3.69 → 0.00 | 0.28 → 0.24 |
| Bounded Q9 | 118.88 → 88.10 | −26.7% / −25.0% | −10.6% / −1.6% | 118.09 → 87.44 | 186.86 → 160.15 | 15.34 → 2.06 | 11.75 → 11.70 |
| Bounded Q17 | 49.58 → 47.27 | −5.5% / −3.8% | +7.9% / +4.6% | 49.30 → 46.99 | 101.82 → 77.39 | 9.24 → 3.92 | 2.39 → 2.36 |
| Parallel Q9 | 52.39 → 59.09 | −4.9% / +30.7% | +0.7% / −7.6% | 51.87 → 58.57 | 123.65 → 104.59 | 5.13 → 1.27 | 5.81 → 5.67 |
| Parallel repeat Q9 | 74.73 → 54.95 | −38.4% / −15.2% | −22.3% / +23.5% | 74.17 → 54.45 | 116.88 → 98.87 | 5.31 → 1.24 | 5.81 → 5.67 |
| Bounded SF 0.5 Q17 | 468.53 → 442.05 | −6.9% / −4.3% | −7.2% / +5.8% | 468.23 → 441.76 | 1248.15 → 931.04 | 35.72 → 16.88 | 85.53 → 83.72 |

The bounded Q6 and Q9 warm improvements exceeded control variation in both orders. Q6 wait fell 6.58 → 4.99 ms, and Q9 wait fell 8.18 → 6.50 ms. The bounded cold actions rose 158.52 → 166.86 ms on Q6 and 257.38 → 262.36 ms on Q9. In the first parallel Q9 check, the warm cost split despite lower pauses in both orders. The largest worker allocation in that check fell 5.92 → 5.71 MiB over 64 profiles per side.

At SF 0.5, Q17 total worker CPU moved −29.2% / −15.9% against −0.4% / +5.8% in the earlier A/A. Reader wait rose 46.57 → 56.18 ms. Total worker CPU includes parallel scans, GC, joins and aggregation. The reduction cannot be assigned entirely to spill processing.

### New worker checks

| A/E | First action | Change by order | A/A by order | Through schema | Schema to first pull | Warm | Peak RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Q6 fresh | 167.41 → 167.45 | +0.1% / −0.0% | −2.4% / +6.3% | 110.41 → 111.58 | 55.94 → 54.83 | 23.29 → 19.19 | 174.24 → 152.35 |
| Q6 prestarted | 124.07 → 123.37 | +1.1% / −2.2% | −6.4% / +3.8% | 70.25 → 69.47 | 53.14 → 53.28 | 22.96 → 19.69 | 170.57 → 151.59 |
| Q18 fresh | 229.47 → 211.52 | −9.0% / −6.6% | −4.3% / +1.3% | 86.09 → 87.77 | 142.22 → 122.40 | 48.16 → 50.22 | 176.62 → 175.48 |
| Q18 prestarted | 186.83 → 162.35 | −8.8% / −17.2% | −0.5% / −0.0% | 37.18 → 38.97 | 148.60 → 122.40 | 48.25 → 48.40 | 164.85 → 166.84 |
| Q21 fresh | 273.43 → 261.12 | −1.6% / −7.3% | +0.3% / −2.5% | 77.96 → 77.80 | 194.47 → 182.28 | 80.84 → 79.03 | 188.92 → 181.37 |
| Q21 prestarted | 225.39 → 218.68 | −1.3% / −4.6% | +1.8% / −2.3% | 34.15 → 34.86 | 190.52 → 183.16 | 80.77 → 78.99 | 179.99 → 177.48 |

The separate Q6 first actions were nearly flat. The measured Q6 gains came on repeated pulls. The Q18 and Q21 fresh gains again came after schema delivery. Q21's smaller prestarted change was within the control variation in one order.

### Full 22-query sweep

Each cell sums the per-query timing means or profile medians at SF 0.1. Cold schema and first pull are cumulative. Python conversion is a separate cold interval. Times are ms.

| Mode | Cold | Schema | First pull | Python | Warm | CPU | GC pause | Allocated MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Serial | 4697.52 → 4461.97 | 2425.39 → 2378.03 | 4675.69 → 4441.35 | 5.71 → 5.74 | 1004.07 → 1012.85 | 1009.56 → 1000.41 | 70.45 → 68.84 | 153.77 → 153.68 |
| Parallel | 4503.28 → 4331.94 | 2191.26 → 2200.63 | 4474.48 → 4304.13 | 5.96 → 6.19 | 791.28 → 760.56 | 1331.78 → 1277.23 | 74.67 → 54.63 | 143.27 → 142.99 |
| Bounded | 4706.38 → 4640.07 | 2170.53 → 2226.03 | 4677.16 → 4611.29 | 6.09 → 6.22 | 1176.95 → 1130.76 | 1929.29 → 1774.30 | 133.06 → 93.38 | 151.49 → 150.91 |

Warm sums rose 0.9% serial and fell 3.9% in both four-lane modes. In serial, parallel and bounded order, maximum worker RSS was 177 → 166, 233 → 231 and 249 → 228 MiB. Sampled child trees peaked at 632, 637 and 645 MiB. Peak tracked memory held at 58.46 MiB in both resident modes and 8.45 MiB bounded. Peak queued payload fell 10.04 → 9.41 MiB parallel and stayed at 3.25 MiB bounded. Resident modes stayed spill-free. The bounded total stayed at 20,470,104 bytes written and 4.93 MiB peak live spill.

### Checking individual regressions

We repeated queries that slowed in both orders and included Q4 and Q21. Repeats use the same configuration with new sessions and more samples. Compare warm ms and percent change by order.

| Mode | Query | Sweep | Repeat | Repeat by order | A/A by order |
| --- | --- | --- | --- | --- | --- |
| Serial | Q2 | 19.95 → 20.47 | 18.08 → 18.33 | +6.0% / −3.1% | +10.4% / +4.3% |
| Serial | Q6 | 27.47 → 29.54 | 26.94 → 27.01 | +3.7% / −3.0% | +9.4% / −5.3% |
| Serial | Q7 | 46.18 → 46.88 | 49.74 → 45.00 | −13.8% / −4.6% | +0.6% / +35.6% |
| Serial | Q11 | 29.16 → 29.50 | 28.98 → 26.54 | −12.2% / −4.4% | +9.0% / −3.4% |
| Serial | Q13 | 49.69 → 61.22 | 50.49 → 47.13 | −7.9% / −5.5% | +8.0% / −4.4% |
| Serial | Q15 | 25.30 → 26.33 | 24.96 → 23.83 | −6.2% / −2.8% | +0.7% / +5.8% |
| Serial | Q18 | 49.31 → 52.02 | 46.28 → 46.27 | +3.9% / −3.8% | +18.4% / −2.9% |
| Parallel | Q4 | 21.01 → 23.28 | 20.53 → 18.94 | +6.1% / −19.3% | +11.7% / −1.4% |
| Parallel | Q8 | 36.79 → 39.80 | 36.85 → 37.89 | +4.4% / +1.1% | +5.7% / +1.6% |
| Parallel | Q21 | 54.43 → 61.81 | 53.15 → 67.49 | +53.2% / −0.6% | −4.6% / −0.4% |
| Bounded | Q2 | 56.42 → 69.77 | 72.61 → 78.27 | +36.4% / −17.5% | −13.6% / −18.7% |
| Bounded | Q10 | 78.35 → 96.39 | 119.51 → 92.26 | −38.4% / −2.4% | −25.9% / +69.5% |
| Bounded | Q16 | 51.96 → 57.94 | 66.88 → 73.68 | +1.0% / +20.7% | −14.4% / −38.7% |
| Bounded | Q21 | 81.44 → 83.43 | 80.37 → 86.85 | +6.6% / +9.5% | +2.0% / +1.3% |
| Bounded longer | Q16 | 51.96 → 57.94 | 86.26 → 93.20 | +9.6% / +6.7% | −9.4% / +9.6% |
| Bounded longer | Q21 | 81.44 → 83.43 | 95.91 → 96.96 | −0.3% / +2.5% | +4.2% / +8.8% |

The serial Q6 and Q18 losses split by order on repeat. The parallel Q8 increases were within the control changes in both orders. Parallel Q21 remains variable. The longer bounded Q21 check split by order, with both changes smaller than the A/A variation. Separate the startup benefit from mid-session throughput in the next comparison.

Bounded Q16 slowed in both orders in all three comparisons. Its longer run used 97.69 → 96.71 ms median worker CPU and 8.15 MiB allocated on both builds. Median pauses rose 5.19 → 6.60 ms. The A/A elapsed results also moved by about 9% in opposite directions. Repeat Q16 on a quieter host and separate reader scheduling, GC and distinct-count work before changing execution limits.

## Reproduce

Follow the [RAM-backed setup](ram-backed-analytical-checks.md#reproduce-safely-on-linux) with the [previous input hashes and build procedure](ordered-join-and-decimal-pages.md#reproduce). Use the pinned .NET 11.0.100 SDK, locked dependencies, Python 3.12 and installed 0.100.0 Linux x86-64 Release wheels. The shared Threadripper 3970X host used PyArrow 26.0.1 and DuckDB 2.0.0 with the matching generator, a single generator thread and 32,768-row Snappy groups. Generated SF 0.1, 0.25 and 0.5 inputs contained 600,572, 1,499,579 and 2,999,671 line items. No live data or hosted benchmarks.

| Label | Engine change | Wheel SHA-256 |
| --- | --- | --- |
| O | c2ef8f2 | `6a85f84790241e58300999768c553ba08613992ee2890a6bd930ab42c24c6b9c` |
| A | 2f059ff | `a55fb17a8814aa88d5d364e001b050c61c6fc2e7709848aa6924e47db65e889a` |
| B | A plus the direct decimal reader, before builder reuse and the new counter | `b8d52f4410632c607fea015284d786f81feccf364a06e4c0e07097ba7fcfc525` |
| U | eb7d22b | `1a2db57a0c658868c429ef3eb244a668a56651920b386c98b67ca031b7e5a2df` |
| C | A with only the five attribute removals from 12294ea | `569c0de0e74bf1b17cf74f38d985ee9bcfe61c9c193fff29d56f3bbc962ad0ce` |
| D | B plus the discarded coalesced experiment and internal decimal counter | `c374c6fb46c3c0069f0de8ba8f28a80387075e3cb99e12549c898718fcb27c27` |
| P | A with only the spill page change from daeb8f7 | `b2f7777a01dd4b7d9f6015a8280f9764ae91aa2dac514b7621762f856230f13e` |
| E | daeb8f7, combined | `0cc0e7f1e5225ccad6c06e695cff9763e0e05315f3a78cbcc9e0a43edec164a9` |

For B, start at U and remove the builder channel and borrowed list. Create the aligned builder per lane, release only the scratch account on disposal and omit `parquetDecimalRows`. D was a local diagnostic build. It also allowed individual physical reads across a multi-group job only when all interior group boundaries fell on complete logical batches. The packaged engine excludes that experiment.

Run X Y Y X and swap the interpreter paths for Y X X Y. Reverse explicit query lists for the second order and retain default order for the full sweeps. Controls use two installs of the same wheel. Use one cold action per leg, 8,192-row batches and separate untimed profiles. Compare outputs with DuckDB. Verify input hashes, SQL, schema, result counts and released query budgets. Use the linked setup through the definition of `run_checked`, increasing the free RAM threshold to 60 GiB and both storage thresholds to 32 GiB. Set `A` and `E` to the absolute paths of the installed Python interpreters and choose a unique `tag` for each command. Run from the repository root.

```bash
run_checked "$tag" python3 -m tools.benchmarks.run_tpch_matrix \
  --baseline "$A" --candidate "$E" --cpus 16 17 18 19 --scale-factor .1 \
  --duckdb-threads 1 --runs 1 --warm-repeats 14 --profile-repeats 6 \
  --schema-timings --output-dir "$scratch/$tag" \
  --mode parallel-spill --spill bounded --queries 6,9,17
```

Bounded uses four lanes and four readers with 64 MiB of state, 32,768 rows and 1 GiB spill. For one reader also set `--execution-parallelism 1 --parquet-parallelism 1`. Serial and parallel use `--mode serial` or `--mode parallel` with one or four lanes and readers, 256 MiB, one million state rows and no spill. The following list gives the forward query order and warm/profile repetitions per leg.

| Pair | Queries | Mode | CPUs | SF | Warm / profiles |
| --- | --- | --- | --- | --- | --- |
| O/A, A/B | 6 | Bounded | 16–19 | 0.1 | 32 / 8 |
| O/A, A/B | 9 | Parallel | 24–27 | 0.1 | 10 / 32 |
| A/B | 6,4 | Bounded | 8–11 | 0.1 | 24 / 8 |
| A/B | 6,9,17,18,21 | Bounded | 24–27 | 0.1 | 8 / 4 |
| B/U | 6,9,17 then 6,17 | Bounded | 16–19 then 8–11 | 0.1 | 12 / 7 then 24 / 5 |
| B/D | 17,18,9 | Bounded | 24–27 | 0.25 | 6 / 3 |
| A/B, B/D, A/E | 17 | Bounded | 20–23 | 0.5 | 4 / 3 |
| A/P | 17 | Bounded | 8–11 | 0.25 then 0.5 | 5 / 3 then 4 / 3 |
| A/P | 17 | Bounded, one reader | 30 | 0.25 | 5 / 3 |
| A/C | 9,18,21 then separate 9,18,21,1 | Serial then parallel | 29 then 12–15 | 0.1 | 10 / 3 then 9 / 4 |
| A/E | All 22 | Serial, parallel, bounded | 28, 24–27, 20–23 respectively | 0.1 | 3 / 1 |
| A/E | 6,9,17 | Bounded | 16–19 | 0.1 | 14 / 6 |
| A/E | 9 | Parallel | 24–27 | 0.1 | 12 / 16 then 22 / 10 |
| A/E | 2,6,7,11,13,15,18 | Serial | 28 | 0.1 | 8 / 2 |
| A/E | 4,8,21 | Parallel | 12–15 | 0.1 | 8 / 2 |
| A/E | 2,10,16,21 | Bounded | 16–19 | 0.1 | 8 / 2 |
| A/E | 16,21 | Bounded | 12–15 | 0.1 | 16 / 4 |

Matrix action times average four per-session medians per side. For the separate startup checks we averaged the first actions and the within-worker warm medians across workers in each mode. Variation is the mean of the within-session median absolute deviations. Each percentage uses its own order's baseline. Profile entries use pooled medians, except maxima for memory, queue and peak spill. Worker CPU and GC metrics cover the process. Operator self times cover the driving thread. Decoder times sum parallel work. Tests and benchmarks overlapped on disjoint CPU sets. The short sweep and isolated A/C matrices have no paired A/A control. Treat the comparisons as local diagnostics.

For startup, alternate the same eight legs with fresh output paths and two worker modes. Use A/C and A/E with A/A controls on CPU 29 for serial Q18 and 12–15 for bounded Q21. Use A/E and A/A on CPUs 8–11 with five warm actions for Q6. Q18 uses one processor, `--no-spill`, one reader and the serial limits. For longer A/C sessions run once per leg with 40 warm calls on CPU 29 for Q18 and 36 calls on 28–31 for Q21.

```bash
run_checked "$tag" taskset -c 12-15 env DOTNET_PROCESSOR_COUNT=4 "$A" \
  -m tools.benchmarks.tpch_cold_actions --query 21 --scale-factor .1 \
  --runs 3 --warm-repeats 4 --batch-size 8192 --max-memory-bytes 67108864 \
  --max-state-rows 32768 --max-spill-bytes 1073741824 \
  --execution-parallelism 4 --parquet-parallelism 4 --worker-totals \
  --worker-residency --schema-timings --output "$scratch/$tag.json"
```

For the separate A and C compilation diagnostics, use `--runs 4 --warm-repeats 6 --worker-runtime-deltas`. For method names use one run with no warm calls, only schema timings, `DOTNET_JitDisasmSummary=1` and a distinct `DOTNET_JitStdOutFile` per invocation. Both trace queries used CPUs 12–15 with four processors. Q18 used serial query limits.

## Verification

The final Release build passed 4,519 .NET tests, including the [decimal reader cases](../../tests/RePark.Tests/ParquetDecimalReadTests.cs) for signed values, nulls, fallback, retained slices, cancellation and concurrent reuse. The installed wheel passed all 2,789 Python tests. Both suites had zero skips. All three 22-query sweeps matched the reference. In disposable Iceberg catalogs, four cross-build append and read checks, four reservation and conflict checks and three interrupted merges passed. The merges covered spill, Parquet output and lost acknowledgement.

Builds, installs, test data, spill and reports used a temporary RAM filesystem. The [supervisor](../../scripts/ci/watch_resources.py) sampled every 250 ms with 60 GiB RAM and 32 GiB free-space floors. Across supervised work, available RAM stayed above 95 GiB. Free space stayed above 57 GiB on the RAM filesystem and 645 GiB on the checkout volume. Peak sampled child-tree RSS was 4,091 MiB. Host swap-out counters rose during the final checks. Those counters are system-wide and cannot identify the writer. These measurements do not qualify storage durability or establish zero physical writes.
