# Ordered join buffers, sorted counts and decimal pages

This study follows the [resident scan changes](resident-parquet-selection.md#checking-individual-regressions). It uses generated TPC-H queries on a shared machine. The targets were fewer large worker allocations on resident Q9, less time counting sorted pairs on bounded Q21 and fewer fresh pages on resident Q18. Keep the three changes for those specific effects. The results do not establish a general latency improvement. Keep worker, reader, memory and spill defaults unchanged.

## Q9 ordered indexes

On four lanes with spill off at SF 0.1, five of 63 repeat profiles in a single baseline session allocated 4,198,008–4,206,096 bytes building the order index and 1,215,104 bytes building the pair index. Typical values were 3,616 and 2,584 bytes. These diagnostic counts came from `GC.GetAllocatedBytesForCurrentThread()` around index construction in a local build. Timed comparisons used uninstrumented installed wheels.

The [four slots](../../src/RePark/Operators/Joins/OrderedJoinBuffers.cs) let a later query rent the same size class on another thread. They retain at most 6.3125 MiB of idle payload across all queries in the process. Each build still reserves its index and initializes the active range. The secondary keys are cleared on return. Concurrent misses can rent from the shared pool.

| Four lanes, SF 0.1 | Profiles above 9 MiB | Max MiB | Mean MiB | Warm ms | Warm change by order |
| --- | --- | --- | --- | --- | --- |
| A/A, Q9 alone | 14/160 → 13/160 | 11.10 → 11.12 | 6.23 → 6.20 | 52.89 → 52.37 | −1.1% / −0.9% |
| A/B, Q9 alone | 11/160 → 0/160 | 11.09 → 5.97 | 6.14 → 5.82 | 51.63 → 54.21 | +10.1% / +0.3% |
| A/B, three queries | 2/48 → 0/48 | 11.08 → 5.92 | 6.00 → 5.80 | 55.31 → 58.59 | +12.0% / −0.9% |
| A/A, paired with Q18 | 11/112 → 5/112 | 11.09 → 11.07 | 6.30 → 6.01 | 61.65 → 58.84 | +5.4% / −14.7% |
| A/E, paired with Q18 | 5/112 → 0/112 | 11.10 → 5.98 | 6.01 → 5.81 | 52.30 → 56.51 | +14.8% / +1.2% |

The 9 MiB cut separates the two observed allocation levels at this scale. The A/B median barely moved (5.78 → 5.81 MiB). Mean allocation fell 6.8% and 3.7% by order against +1.0% and −2.0% in the control. Warm median absolute deviation rose from 2.24 to 4.03 ms, median Gen 2 collections from four to six and GC pause time from 3.81 to 4.71 ms. Median worker CPU was 116.10 → 116.21 ms. Peak tracked state stayed at 38.10 MiB and maximum worker RSS was 326 → 302 MiB. A/E CPU in the two-query run rose from 108.78 to 122.70 ms. Treat latency as a cost to monitor.

At SF 0.25 the order index needs a 2,097,152-element bucket, above the retention limit. A/B maximum allocation was 28.01 → 25.67 MiB with a 17.50 → 17.49 MiB median. Warm time moved +0.3% and −10.0%. Larger spikes remain. Increasing the limit would retain another large array in each worker.

### Spill and long sessions

A/B on a bounded worker produced these warm windows. Entries are means of per-session medians in ms, except the last row which averages totals in seconds. CPU uses worker process counters with 10 ms resolution. The resident order and pair indexes above do not cover the large partition replay work.

| Calls | Fresh elapsed | Fresh CPU | Prestarted elapsed | Prestarted CPU |
| --- | --- | --- | --- | --- |
| 1–24 | 113.88 → 115.17 | 180.00 → 186.25 | 117.21 → 122.04 | 187.50 → 196.25 |
| 25–48 | 118.84 → 106.17 | 190.00 → 186.25 | 119.17 → 104.89 | 201.25 → 175.00 |
| 49–96 | 88.52 → 82.32 | 153.75 → 143.75 | 80.34 → 80.82 | 145.00 → 142.50 |
| All 96, s | 10.03 → 9.32 | 17.06 → 16.43 | 9.89 → 9.44 | 16.83 → 16.40 |

Prestarted elapsed on calls 25–48 changed −20.7% / −1.2% versus +7.2% / +10.6% in A/A. Schema-to-first-batch time accounted for most of that movement (104.54 → 90.32 ms). CPU changed −23.0% / −1.4%. The order effect and different execution path prevent attributing those movements to the slots.

## Q21 sorted pairs

The [integer reducer](../../src/RePark/Operators/Distinct/DistinctCount.Integer.cs) checks the first pair of a run through the general reducer. Within a null-free run with one grouping column it counts adjacent changes in the other column. The full group still passes through the count predicate and membership check. Tests force nullable pages, both orientations and key widths, overlapping duplicates, spill and retries after a full output batch.

| B/C bounded | Count self ms | Change by order | B/B by order | Whole warm ms | CPU ms |
| --- | --- | --- | --- | --- | --- |
| SF 0.1 | 40.63 → 36.72 | −5.6% / −11.2% | +9.0% / −2.2% | 86.42 → 87.51 | 160.61 → 144.92 |
| SF 0.1 repeat | 40.40 → 36.27 | −11.3% / −8.6% | −3.5% / +0.5% | 83.61 → 81.35 | 151.75 → 143.01 |
| SF 0.25 | 93.78 → 88.17 | +0.5% / −4.5% | +1.5% / −2.2% | 291.16 → 296.93 | 523.35 → 512.34 |

The repeated small run beat same-wheel variation in both orders for summed `filteredDistinctCount` self time. Whole warm time moved −4.1% / −1.4% against −3.1% / +3.1%. Allocation stayed at 15.82 MiB, with 20 runs and 8,338,304 bytes written. At SF 0.25 both sides used 56 runs and wrote 25,806,688 bytes. Whole warm time split +12.1% / −8.2%. Keep startup and the larger gather cost open.

## Q18 decimal groups

A single-processor diagnostic session accumulated 150,000 groups in 147 pages. Ten of eleven repeats allocated 5,606,064 bytes during page rentals, equivalent to 114 fresh pages with array headers. The [fixed-page pool](../../src/RePark/Operators/Aggregates/DecimalGroups.cs) keeps up to 170 pages of 1,024 rows at 48 bytes per row. The two new caches together can hold 14.28125 MiB of idle array payload per process outside live query accounting. These arrays can stay resident until process exit. Actual incremental RSS depends on reuse, concurrent rentals and runtime pool trimming.

| B/D at SF 0.1 | Worker MiB | Tracked MiB | Peak RSS MiB | Cold ms | Warm ms | CPU ms |
| --- | --- | --- | --- | --- | --- | --- |
| Serial | 22.95 → 17.60 | 50.41 → 50.41 | 167 → 160 | 271.20 → 357.67 | 48.47 → 46.96 | 46.73 → 47.02 |
| Four lanes | 18.69 → 17.85 | 50.74 → 50.74 | 200 → 190 | 385.38 → 429.72 | 54.71 → 51.27 | 91.54 → 79.46 |

Serial allocation fell 23.3% in each order. Four-lane allocation fell 4.5% / 4.6%. The B/B controls stayed within 0.1%. Serial warm changes were −2.0% / −4.2% with a mean of session median absolute deviations of 4.39 → 4.27 ms. Serial GC pause fell 1.67 → 1.22 ms. Four-lane warm changes were −1.9% / −11.1%, with Q21 in the same runs up 9.7% / 0.1%. The first pull accounted for almost all of the cold increases in the table. The earlier A/B four-lane run also showed a Q18 warm loss (42.86 → 50.68 ms, +21.2% / +15.4% against +5.8% / +30.6% in A/A). Use fresh-worker repeats to check startup separately.

## First actions

Each row averages twelve new workers per side. Prestarted workers start before timing. Schema and first batch are separate intervals here. The last column measures each worker’s median subsequent action. Q18 is serial, Q21 uses four lanes and bounded spill. Times are ms.

| A/E | First action | Through schema | Schema to first batch | Warm |
| --- | --- | --- | --- | --- |
| Q18 fresh | 322.08 → 333.04 | 105.36 → 101.92 | 215.33 → 228.84 | 57.40 → 57.30 |
| Q18 prestarted | 309.52 → 273.98 | 53.45 → 66.82 | 255.19 → 205.94 | 56.41 → 52.54 |
| Q18 fresh repeat | 226.73 → 231.56 | 88.43 → 83.24 | 137.04 → 147.18 | 48.55 → 47.33 |
| Q18 prestarted repeat | 177.91 → 181.94 | 36.96 → 38.32 | 140.03 → 142.83 | 48.76 → 47.36 |
| Q21 fresh | 445.69 → 419.90 | 103.95 → 100.75 | 340.59 → 317.99 | 115.17 → 116.41 |
| Q21 prestarted | 405.19 → 356.65 | 41.60 → 48.87 | 362.76 → 306.92 | 126.65 → 110.37 |

The original Q18 fresh A/A comparison moved +50.0% / +1.6%. After the full Python suite exited, the A/E repeat moved +3.8% / +0.5% against −0.7% / +12.9% in a new A/A. The fresh schema-to-first-batch interval rose in both orders on both A/E runs. Separate first-use page creation from scan and join time before changing the pool size. Peak worker RSS in the repeat was 178 → 168 MiB in both modes.

The Q21 A/E measurements overlapped heavier host load than their A/A controls (265.55 → 257.48 ms fresh and 225.06 → 223.16 ms prestarted). A separate A/C placement measured 263.08 → 266.45 ms fresh and 228.51 → 229.50 ms prestarted. Count self time improved in the focused warm profiles but the startup effect remains unresolved.

## All 22 queries

Each entry sums the query means for action timings or the query profile medians for CPU, GC pause and allocation. The schema and first pull columns are cumulative from action start. Python is the separate cold conversion cost. Times are ms.

| A/E, SF 0.1 | Cold | Schema | First pull | Python | Warm | CPU | GC pause | MiB allocated |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Serial | 5615.69 → 5737.16 | 2648.92 → 2672.17 | 5595.30 → 5714.50 | 6.07 → 5.99 | 1110.36 → 1122.65 | 1012.95 → 1053.47 | 71.76 → 75.28 | 159.21 → 153.73 |
| Parallel | 5593.27 → 5848.94 | 2396.39 → 2405.55 | 5564.68 → 5819.70 | 6.31 → 6.45 | 1014.93 → 1048.75 | 1491.35 → 1584.07 | 78.23 → 80.87 | 151.62 → 142.87 |
| Bounded | 6111.28 → 5941.84 | 2418.94 → 2353.96 | 6081.93 → 5912.37 | 6.54 → 6.47 | 1470.55 → 1406.20 | 2025.28 → 1949.48 | 147.35 → 143.83 | 151.28 → 150.89 |

Warm sums rose 1.1% serial and 3.3% parallel and fell 4.4% bounded. Peak tracked state held at 58.46 MiB without spill and 8.45 MiB bounded. The largest queued Parquet payload rose 9.41 → 10.04 MiB parallel and held at 3.25 MiB bounded. Worker RSS maxima in MiB were 165 → 165 serial, 238 → 244 parallel and 216 → 222 bounded. Sampled child trees peaked at 621, 633 and 648 MiB. The bounded sweep retained 56 runs, 20,470,104 bytes written and 4.93 MiB peak spill. Both resident modes stayed spill-free.

### Checking warm regressions

Repeat all queries that slowed in both orders in the short sweep, plus parallel Q9. The middle columns show warm ms and changes by order on longer repeats. The controls use the same baseline wheel in both positions. A positive change means slower.

| Mode | Query | Sweep ms | Repeat ms | Repeat by order | A/A by order |
| --- | --- | --- | --- | --- | --- |
| Serial | Q1 | 69.25 → 70.81 | 73.47 → 64.91 | +1.8% / −21.8% | +4.0% / −1.2% |
| Serial | Q3 | 41.63 → 57.87 | 42.40 → 37.00 | +1.8% / −23.7% | +9.3% / −7.3% |
| Serial | Q6 | 31.24 → 35.20 | 29.64 → 26.07 | −15.7% / −8.1% | +2.7% / −13.5% |
| Serial | Q12 | 48.65 → 51.61 | 45.98 → 45.53 | −0.3% / −1.7% | −6.1% / −1.9% |
| Serial | Q14 | 41.70 → 44.46 | 39.62 → 34.39 | −2.5% / −21.9% | −4.5% / +4.7% |
| Serial | Q18 | 52.83 → 60.59 | 47.75 → 43.90 | −10.3% / −5.8% | −9.6% / −1.2% |
| Serial | Q19 | 67.19 → 69.00 | 64.11 → 63.96 | −2.3% / +1.8% | −6.8% / +8.7% |
| Parallel | Q4 | 23.63 → 41.77 | 20.24 → 21.78 | −7.7% / +26.4% | +5.2% / −4.2% |
| Parallel | Q5 | 37.48 → 52.67 | 28.27 → 41.65 | −8.6% / +107.1% | +14.2% / +2.1% |
| Parallel | Q6 | 29.06 → 41.61 | 23.34 → 21.80 | −6.7% / −6.5% | +4.5% / −17.5% |
| Parallel | Q9 | 77.80 → 61.71 | 58.41 → 54.44 | −18.3% / +7.3% | +14.3% / −20.4% |
| Parallel | Q12 | 36.95 → 40.55 | 32.54 → 31.15 | −3.6% / −4.9% | −3.7% / +7.6% |
| Parallel | Q13 | 44.00 → 47.20 | 42.36 → 37.01 | +2.0% / −23.4% | −16.9% / −8.9% |
| Parallel | Q16 | 18.77 → 23.82 | 16.36 → 19.87 | +26.4% / +17.3% | −6.3% / −3.1% |
| Parallel | Q18 | 44.25 → 50.47 | 43.09 → 42.07 | −0.3% / −4.4% | +16.3% / −42.2% |
| Bounded | Q6 | 37.79 → 51.37 | 24.28 → 28.51 | +1.7% / +31.0% | −12.8% / −5.8% |
| Bounded | Q7 | 45.08 → 47.97 | 41.80 → 37.66 | −1.7% / −17.2% | −16.7% / −13.7% |
| Bounded | Q12 | 49.56 → 58.90 | 41.70 → 41.06 | −1.2% / −1.8% | +9.6% / −9.2% |
| Bounded | Q19 | 56.31 → 61.21 | 55.14 → 51.78 | +0.9% / −13.1% | +9.9% / +7.6% |

Q5 was particularly sensitive to order. Serial Q18, parallel Q6 and bounded Q7 reversed direction in both orders. The table excludes one-order losses such as parallel Q3 (+102.1% / −17.4%) and bounded Q20 (−17.5% / +80.1%). The following longer checks target the remaining consistent losses, plus Q4 and Q9.

| Mode and CPUs | Query | Warm ms | A/E by order | A/A by order | CPU ms | Warm first pull ms |
| --- | --- | --- | --- | --- | --- | --- |
| Parallel 12–15 | Q9 | 53.62 → 56.33 | +0.1% / +10.9% | +18.9% / −14.8% | 98.01 → 105.82 | 53.11 → 55.83 |
| Parallel 8–11 | Q16 | 20.08 → 17.17 | +1.8% / −30.5% | −19.2% / +18.5% | 29.49 → 27.25 | 18.58 → 15.68 |
| Parallel 8–11 | Q4 | 19.84 → 24.41 | +25.6% / +20.4% | +32.0% / +5.1% | 49.36 → 48.47 | 19.67 → 24.23 |
| Bounded 16–19 | Q6 | 21.55 → 24.06 | +16.0% / +7.1% | −8.3% / −2.0% | 41.69 → 42.37 | 21.27 → 23.78 |
| Bounded 8–11 | Q6 | 24.32 → 26.06 | +1.3% / +14.2% | −5.3% / −10.1% | 40.78 → 43.26 | 24.03 → 25.80 |

Q9 allocations over 9 MiB again fell from 3/64 to 0/64. Pauses rose 3.59 → 4.49 ms and median Gen 2 collections rose from three to six. Measure the cost of clearing secondary keys and retaining arrays against the reduction in allocation spikes. Q16 split on the new cores. On that placement Q4 scan self time rose 13.1% / 12.7% despite flat allocation. Q6 showed only projection and scan stages. On CPUs 16–19 its first pull accounted for the full warm loss. On CPUs 8–11 the first pull rose 1.77 ms, with scan self time split +30.4% / −2.5% and worker allocation flat at 0.28 MiB. Both placements warrant a reader wait-time check before changing scan code.

## Larger spill cases

| Pair, SF 0.5 | Query | Warm ms | By order | A/A by order | CPU ms | CPU by order | A/A CPU by order |
| --- | --- | --- | --- | --- | --- | --- | --- |
| A/B | Q9 | 614.81 → 708.62 | +18.4% / +12.0% | −2.1% / +12.0% | 1107.92 → 1073.51 | −2.2% / −1.6% | −4.3% / +5.6% |
| A/B | Q17 | 484.98 → 506.50 | +1.9% / +7.0% | +6.1% / −2.3% | 1222.97 → 1461.64 | +16.7% / +33.9% | −10.3% / −7.8% |
| A/E | Q9 | 664.50 → 618.75 | −8.7% / −5.1% | −9.1% / −3.5% | 1118.84 → 1094.43 | −0.1% / −2.5% | −1.8% / +14.2% |
| A/E | Q17 | 503.26 → 497.28 | +7.5% / −9.9% | +3.2% / −23.0% | 1288.53 → 1439.33 | +3.3% / +14.0% | +5.9% / −2.7% |
| A/E isolated | Q17 | 466.56 → 452.45 | −2.9% / −3.2% | −2.4% / +2.1% | 1402.09 → 1346.05 | +2.7% / −9.7% | +6.8% / −1.1% |

Q9 retained 48 runs and 25,816,000 bytes written. Its initial slowdown reversed in the combined build, with substantial control variation. Q17 retained 115 runs and 34,026,272 bytes written. Q17 join-chain self time on CPUs 20–23 rose 169.56 → 196.99 ms for A/B and 178.23 → 190.98 ms for A/E. Its summed scan time rose 431.17 → 536.36 ms for A/B but split by order for A/E. In isolation on CPUs 24–27, Q17 elapsed fell in both orders while CPU split by order. Hold the query mix fixed across core sets and separate page decoding from merge and join work at this scale.

## Reproduce

Follow the [RAM-backed setup](ram-backed-analytical-checks.md#reproduce-safely-on-linux) and [offline wheel workflow](count-key-and-replay-buffers.md#verification-and-reproduction). Build with the pinned .NET 11.0.100 SDK, locked dependencies and `python scripts/build_wheel.py --no-isolation`. Use separate installed 0.100.0 Linux x86-64 Release wheels. The original A wheel also matches the [previous candidate](resident-parquet-selection.md#how-to-reproduce). B and C were measured before removal of an unused namespace import. To reproduce D apply the decimal-only commit to B.

| Interpreter | Engine | Wheel SHA-256 |
| --- | --- | --- |
| A | `c2ef8f2` | `6a85f84790241e58300999768c553ba08613992ee2890a6bd930ab42c24c6b9c` |
| B | `90a11e4`, ordered buffers | `79010b4ffac90efc2ef5659d9d7aa544f59fa7b17f694cf79dacef55a18e28cf` |
| C | `4e62de4`, B plus counts | `5a7153089c32fd9dfaaa27e76faf38ab7940b7dbec72e5a5405e03b1925996e0` |
| D | B plus `04c99ee` | `8194b609386b9a061dd0040549525466a2e8d7f7dbaaa734387e5b888b4f0ffa` |
| E | `04c99ee`, combined | `a55fb17a8814aa88d5d364e001b050c61c6fc2e7709848aa6924e47db65e889a` |

The shared host used a Threadripper 3970X, Python 3.12, PyArrow 26.0.1 and DuckDB 2.0.0 with its matching generator. The [input sizes and hashes](strided-replay-and-first-pull.md#verification-and-reproduction) cover 600,572, 1,499,579 and 2,999,671 line items at SF 0.1, 0.25 and 0.5. The generator used one thread and 32,768-row Snappy Parquet groups. Compare complete results against DuckDB, input hashes, SQL, output schema, row counts and released memory and spill. Exclude generation and profiles from action times.

Run each X/Y matrix as X Y Y X and swap the interpreters for Y X X Y. Reverse explicit query lists on the second run. Keep the usual order for all 22. Each leg has one cold action per query. Average four session medians per side for warm time. For each order report the relative change from X to Y. Use two installs of X as the control. Profiles use pooled medians unless marked mean or maximum. CPU and GC allocation cover the worker process. Operator self times cover the driving thread. RSS is the maximum reported worker high-water mark and includes memory outside the grant. Timings varied with host load. Several jobs overlapped on separate CPU sets.

Use 8,192 rows per batch and one reader per execution lane. Serial and parallel disable spill with 256 MiB and one million state rows. Bounded uses `--mode parallel-spill --spill bounded` with four lanes, 64 MiB, 32,768 state rows and 1 GiB of spill. Use the [supervised wrapper](overnight-reader-widths.md#reproduce) with 60 GiB available RAM and 32 GiB free per volume sampled every 250 ms. Set a fresh `tag` and output directory for each matrix.

```bash
run_checked "$tag" python3 -m tools.benchmarks.run_tpch_matrix \
  --baseline "$A" --candidate "$B" --cpus 20 21 22 23 --scale-factor .1 \
  --duckdb-threads 1 --runs 1 --warm-repeats 4 --profile-repeats 40 \
  --schema-timings --output-dir "$scratch/$tag" --mode parallel --queries 9
```

| Pair | Queries | Mode | CPUs | SF | Warm / profiles per leg |
| --- | --- | --- | --- | --- | --- |
| A/B | 9 alone and 9,18,21 separately | Parallel | 20–23 | 0.1 | 4 / 40 and 10 / 12 respectively |
| A/B | 9,18 | Parallel | 8–11 | 0.25 | 5 / 5 |
| B/C | 21 | Bounded | 12–15 | 0.1 | 16 / 6 then 16 / 10 |
| B/C | 21 | Bounded | 16–19 | 0.25 | 6 / 4 |
| B/D | 18 | Serial | 28 | 0.1 | 20 / 5 |
| B/D | 18,9,21 | Parallel | 16–19 | 0.1 | 12 / 4 |
| A/E | 9,18 then 9 alone | Parallel | 12–15 | 0.1 | 8 / 28 and 18 / 16 |
| A/B and A/E | 9,17 | Bounded | 20–23 | 0.5 | 4 / 3 |
| A/E | 17 | Bounded | 24–27 | 0.5 | 5 / 4 |
| A/E | All 22 | Serial, parallel, bounded | 28, 24–27, 16–19 respectively | 0.1 | 3 / 1, no A/A |
| A/E | 1,3,6,12,14,18,19 | Serial | 28 | 0.1 | 8 / 2 |
| A/E | 4,5,6,9,12,13,16,18 | Parallel | 24–27 | 0.1 | 8 / 2 |
| A/E | 6,7,12,19 | Bounded | 16–19 | 0.1 | 8 / 2 |
| A/E | 16,4 | Parallel | 8–11 | 0.1 | 24 / 8 |
| A/E | 6 | Bounded | 16–19 and 8–11 | 0.1 | 30 / 6 |

For worker actions use the same eight-leg sequence with a fresh tag per leg and A/A controls. Q9 used A/B on CPUs 24–27. For Q21 omit `--thread-scheduler` and use `--runs 3 --warm-repeats 4` with A/C on 8–11 and A/E on 12–15. The control was on 12–15. For Q18 use A/E twice on CPU 29 with `DOTNET_PROCESSOR_COUNT=1`, `--runs 3 --warm-repeats 6`, serial limits and `--no-spill`. Omit thread scheduling there too.

```bash
run_checked "$tag" taskset -c 24-27 env DOTNET_PROCESSOR_COUNT=4 "$A" \
  -m tools.benchmarks.tpch_cold_actions --query 9 --scale-factor .1 \
  --runs 1 --warm-repeats 96 --batch-size 8192 --max-memory-bytes 67108864 \
  --max-state-rows 32768 --max-spill-bytes 1073741824 \
  --execution-parallelism 4 --parquet-parallelism 4 --worker-totals \
  --worker-residency --schema-timings --thread-scheduler --output "$scratch/$tag.json"
```

## Verification and resource limits

The combined build passed 4,511 .NET tests and 2,789 Python tests. All three full matrices matched reference results in both orders. Profiles showed no outstanding query reservations. The offline Iceberg drills checked four cross-build replays of 25,003-row appends, four writer-loss and reservation cases and three interrupted MERGE phases (spill, Parquet and lost acknowledgement). The replay checks used disposable local tables and distinct bundled native hosts. They do not qualify physical storage failures or live catalogs.

Builds, installations, inputs, journals and spill used RAM-backed scratch. The supervisor observed at least 93 GiB of available RAM, 56 GiB free in scratch and 651 GiB free on the checkout volume. The largest sampled child tree was 4.77 GiB during the Python suite. The host recorded about 85 MiB of swap-out during the checks. The counter covers the entire host, so it cannot identify writes by the test jobs. No hosted benchmarks ran.
