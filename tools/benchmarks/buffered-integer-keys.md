# Buffering right builds that contain only an integer key

**Warm Q21 dropped from 240.01 to 166.87 ms (−30.5%) with one worker at SF 0.1 and default spill limits.** Managed allocations fell from 116.43 to 99.78 MB. Peak tracked state fell from 34.23 to 30.40 MiB.

## Which matches can use a buffer

In [Q21](tpch.py), two subqueries group orders and count suppliers. Each produces at most one row per order. The [compact set](../../docs/join-planning.md#unique-integer-keys) already handles these unique keys. The orders scan also returns only the key after filtering on status, but the planner has no proof that each key occurs once. Replacing this input with a set could silently lose matches.

An [inner join](../../src/QEngine/Operators/Joins/SpillInnerJoin.cs) that builds on the right can now retain these Int32 or Int64 keys in the [same buffer](buffered-inner-joins.md) used for narrow date and decimal payloads. The typed hash table stores all matches. Each duplicate repeats the full probe row. A null build key or a prefix too large for the allowance hands the retained batches and the live reader to ordinary staging. The build never restarts. This path requires spill, Arrow staging and the compact key option. A proven unique key still takes the set path.

## Focused comparisons

A is the [typed partial page build](typed-partial-pages.md). B adds buffering for integer keys without a payload. Both used installed Release wheels, generated Parquet data and both comparison orders. The default run used CPU 26 in A1, B1, B2, A2 order. The bounded run on the same core reversed the orders. Both used SF 0.1 with four cold and four warm samples per query per invocation. The larger comparison used the default limits, CPU 27, SF 0.25 and three samples of each action in B1, A1, A2, B2 order. All three allowed spill. The [mode guide](README.md#inner-joins-and-analytical-queries) gives the limits.

CPU selection used six three-second samples of both logical siblings per core, ranking cores by their average load plus half their busiest interval. Times in milliseconds include consuming Python results. Medians pool both invocations of each build. Pair columns show the warm change within each order. Sibling activity is the maximum across each set. The [timing guide](tpch.md#timing-and-evidence) describes the separate profiling and answer checks.

| Comparison | SF | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | 0.1 | 4 | 44.32 → 44.04 | -0.6% | +0.2% | -0.5% | 197.91 → 198.73 | 1.7% |
| Default | 0.1 | 9 | 213.51 → 207.84 | -2.7% | -5.4% | -0.2% | 367.15 → 364.45 | 1.7% |
| Default | 0.1 | 13 | 80.93 → 79.72 | -1.5% | -2.0% | -0.9% | 196.00 → 194.69 | 1.7% |
| Default | 0.1 | 18 | 154.34 → 153.64 | -0.4% | +1.1% | -3.2% | 326.63 → 326.62 | 1.7% |
| Default | 0.1 | 20 | 102.74 → 102.15 | -0.6% | +1.9% | -2.0% | 283.68 → 285.91 | 1.7% |
| Default | 0.1 | 21 | 240.01 → 166.87 | -30.5% | -29.0% | -31.3% | 405.09 → 343.95 | 1.7% |
| Default | 0.1 | 22 | 43.90 → 43.11 | -1.8% | -0.1% | -1.9% | 203.90 → 201.41 | 1.7% |
| Bounded | 0.1 | 4 | 100.87 → 100.07 | -0.8% | -0.5% | -1.3% | 259.29 → 262.73 | 2.0% |
| Bounded | 0.1 | 9 | 314.43 → 309.16 | -1.7% | -1.9% | -0.2% | 486.39 → 485.41 | 2.0% |
| Bounded | 0.1 | 13 | 207.85 → 204.02 | -1.8% | -3.2% | -1.0% | 352.16 → 346.83 | 2.0% |
| Bounded | 0.1 | 18 | 168.96 → 172.24 | +1.9% | +0.0% | +3.3% | 345.46 → 339.55 | 2.0% |
| Bounded | 0.1 | 20 | 165.00 → 162.65 | -1.4% | -1.3% | -1.9% | 351.24 → 348.56 | 2.0% |
| Bounded | 0.1 | 21 | 300.31 → 294.52 | -1.9% | -0.4% | -7.2% | 475.80 → 464.21 | 2.0% |
| Bounded | 0.1 | 22 | 43.24 → 43.24 | -0.0% | -2.9% | +2.6% | 202.84 → 199.48 | 2.0% |
| Larger | 0.25 | 9 | 1,263.55 → 1,241.52 | -1.7% | -1.9% | -2.2% | 1,451.61 → 1,418.19 | 3.2% |
| Larger | 0.25 | 20 | 233.13 → 233.10 | -0.0% | +0.9% | -2.1% | 437.24 → 437.48 | 3.2% |
| Larger | 0.25 | 21 | 601.93 → 599.15 | -0.5% | -1.1% | +0.8% | 775.64 → 776.92 | 3.2% |

Both orders improved on Q21 at default limits. Cold Q21 fell by 61.14 ms. Q9 took 2.7% less time warm and Q20 took 0.6% less, with mixed directions on Q20. The maximum sibling activity during this set was 1.7%.

Under a 64 MiB budget and 32,768-row state cap, Q21 improved 1.9% warm. Q18 took 1.9% longer warm, with the first pair nearly tied. Q18 did not use a key-only buffer.

At SF 0.25 the Q21 improvement narrowed to 0.5% with mixed directions and a slightly higher cold median. Q9 was 1.7% faster warm. Q20 differed by 0.03 ms.

## Join work

The tables include Q9, Q20, Q21 and any additional query whose buffered inner row count changed. The counts cover the whole query. Buffered counts rows kept for a typed inner build. Compact counts rows processed by compact membership builds. Probe counts rows examined in batches. A single value means all four profiles agreed. A slash separates invocations 1 and 2 if they differed within a build.

| Comparison | Q | Buffered | Compact | Probe | Spill runs |
| --- | ---: | ---: | ---: | ---: | ---: |
| Default | 9 | 230,000 → 231,075 | 0 | 128,640 | 0 |
| Default | 20 | 54,539 → 54,729 | 405 | 1,760 | 0 |
| Default | 21 | 0 → 72,884 | 162,314 | 397,561 | 0 |
| Bounded | 9 | 0 → 1,075 | 0 | 160,800 | 32 |
| Bounded | 20 | 0 → 190 | 405 | 1,525/1,524 → 1,532/1,526 | 19 |
| Bounded | 21 | 0 | 0 | 406,442 | 52 |
| Larger | 9 | 0 → 2,653 | 0 | 398,160 | 32 |
| Larger | 20 | 135,985 → 136,486 | 1,065 | 4,504 | 0 |
| Larger | 21 | 0 | 405,662 | 990,934 | 0 |
| spill | 3 | 0 → 3,111 | 0 | 3,321 | 0 |
| spill | 8 | 0 → 147 | 0 | 1,410 | 0 |
| spill | 9 | 230,000 → 231,075 | 0 | 128,640 | 0 |
| spill | 20 | 54,539 → 54,729 | 405 | 1,760 | 0 |
| spill | 21 | 0 → 72,884 | 162,314 | 397,561 | 0 |
| bounded | 3 | 0 → 3,111 | 0 | 3,321 | 0 |
| bounded | 8 | 0 → 147 | 0 | 1,410 | 0 |
| bounded | 9 | 0 → 1,075 | 0 | 160,800 | 32 |
| bounded | 20 | 0 → 190 | 405 | 1,527 → 1,523 | 19 |
| bounded | 21 | 0 | 0 | 406,442 | 52 |
| parallel-spill | 3 | 0 → 3,111 | 0 | 3,321 | 0 |
| parallel-spill | 8 | 0 → 147 | 0 | 1,410 | 0 |
| parallel-spill | 9 | 230,000 → 231,075 | 0 | 128,640 | 0 |
| parallel-spill | 20 | 54,539 → 54,729 | 405 | 1,760 | 0 |
| parallel-spill | 21 | 0 → 72,884 | 162,314 | 397,561 | 0 |
| parallel | 9 | 0 | 0 | 697,052 | 0 |
| parallel | 20 | 0 | 0 | 1,760 | 0 |
| parallel | 21 | 0 | 0 | 35,273 | 0 |
| Repeat spill | 3 | 0 → 3,111 | 0 | 3,321 | 0 |
| Repeat spill | 8 | 0 → 147 | 0 | 1,410 | 0 |
| Repeat spill | 9 | 230,000 → 231,075 | 0 | 128,640 | 0 |
| Repeat spill | 20 | 54,539 → 54,729 | 405 | 1,760 | 0 |
| Repeat spill | 21 | 0 → 72,884 | 162,314 | 397,561 | 0 |
| Repeat bounded | 3 | 0 → 3,111 | 0 | 3,321 | 0 |
| Repeat bounded | 8 | 0 → 147 | 0 | 1,410 | 0 |
| Repeat bounded | 9 | 0 → 1,075 | 0 | 160,800 | 32 |
| Repeat bounded | 20 | 0 → 190 | 405 | 1,528/1,527 → 1,525/1,525 | 19 |
| Repeat bounded | 21 | 0 | 0 | 406,442 | 52 |
| Repeat parallel-spill | 3 | 0 → 3,111 | 0 | 3,321 | 0 |
| Repeat parallel-spill | 8 | 0 → 147 | 0 | 1,410 | 0 |
| Repeat parallel-spill | 9 | 230,000 → 231,075 | 0 | 128,640 | 0 |
| Repeat parallel-spill | 20 | 54,539 → 54,729 | 405 | 1,760 | 0 |
| Repeat parallel-spill | 21 | 0 → 72,884 | 162,314 | 397,561 | 0 |
| Repeat parallel | 9 | 0 | 0 | 697,052 | 0 |
| Repeat parallel | 20 | 0 | 0 | 1,760 | 0 |
| Repeat parallel | 21 | 0 | 0 | 35,273 | 0 |

Join time sums exclusive work for join operators in a separate profile. Each value is the median of two profiles. Allocations are cumulative. Worker peak includes the runtime and libraries.

| Comparison | Q | Join ms | Allocated MB | Tracked peak MiB | Worker peak MiB | Written MB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | 9 | 127.16 → 128.74 | 39.99 → 39.82 | 68.95 → 68.91 | 161.34 → 149.60 | 0.00 → 0.00 |
| Default | 20 | 8.10 → 7.93 | 45.52 → 45.48 | 16.79 → 16.79 | 138.54 → 133.62 | 0.00 → 0.00 |
| Default | 21 | 101.04 → 40.56 | 116.43 → 99.78 | 34.23 → 30.40 | 181.93 → 158.04 | 0.00 → 0.00 |
| Bounded | 9 | 226.78 → 219.96 | 68.08 → 67.93 | 10.64 → 10.64 | 128.25 → 145.71 | 10.61 → 10.61 |
| Bounded | 20 | 54.86 → 54.19 | 40.86 → 40.77 | 13.15 → 13.15 | 124.51 → 123.03 | 3.54 → 3.54 |
| Bounded | 21 | 140.15 → 137.48 | 100.76 → 100.80 | 6.78 → 6.78 | 136.23 → 129.33 | 10.57 → 10.57 |
| Larger | 9 | 1,093.29 → 1,084.35 | 239.18 → 238.83 | 55.81 → 55.81 | 214.94 → 226.48 | 26.31 → 26.31 |
| Larger | 20 | 20.63 → 19.72 | 97.76 → 97.67 | 41.79 → 41.76 | 167.16 → 175.86 | 0.00 → 0.00 |
| Larger | 21 | 274.18 → 299.56 | 265.91 → 265.94 | 83.96 → 83.96 | 249.85 → 259.09 | 0.00 → 0.00 |
| spill | 3 | 32.15 → 35.63 | 25.10 → 24.50 | 8.36 → 8.20 | 122.83 → 129.93 | 0.00 → 0.00 |
| spill | 8 | 33.10 → 31.53 | 9.55 → 9.55 | 5.37 → 5.36 | 114.89 → 117.96 | 0.00 → 0.00 |
| spill | 9 | 125.85 → 125.24 | 39.96 → 39.79 | 68.95 → 68.91 | 153.86 → 152.68 | 0.00 → 0.00 |
| spill | 20 | 8.49 → 8.35 | 45.52 → 45.48 | 16.79 → 16.79 | 143.75 → 138.11 | 0.00 → 0.00 |
| spill | 21 | 96.99 → 39.20 | 116.43 → 99.81 | 34.23 → 30.40 | 192.68 → 161.53 | 0.00 → 0.00 |
| bounded | 3 | 45.50 → 42.42 | 25.11 → 24.50 | 8.36 → 8.20 | 131.18 → 121.10 | 0.00 → 0.00 |
| bounded | 8 | 38.90 → 34.98 | 9.56 → 9.53 | 5.37 → 5.36 | 116.44 → 137.47 | 0.00 → 0.00 |
| bounded | 9 | 230.36 → 246.71 | 68.11 → 67.77 | 10.64 → 10.64 | 148.76 → 141.44 | 10.61 → 10.61 |
| bounded | 20 | 53.71 → 57.06 | 40.86 → 40.74 | 13.15 → 13.15 | 127.79 → 130.33 | 3.54 → 3.54 |
| bounded | 21 | 138.69 → 141.37 | 100.79 → 100.77 | 6.78 → 6.78 | 130.26 → 133.27 | 10.57 → 10.57 |
| parallel-spill | 3 | 46.52 → 29.78 | 25.20 → 24.62 | 8.36 → 8.20 | 171.92 → 188.51 | 0.00 → 0.00 |
| parallel-spill | 8 | 33.76 → 41.39 | 9.70 → 9.65 | 26.40 → 26.39 | 197.96 → 193.93 | 0.00 → 0.00 |
| parallel-spill | 9 | 170.58 → 124.81 | 40.19 → 39.97 | 68.95 → 68.91 | 233.11 → 226.97 | 0.00 → 0.00 |
| parallel-spill | 20 | 9.09 → 7.91 | 45.62 → 45.60 | 16.79 → 16.79 | 185.64 → 194.43 | 0.00 → 0.00 |
| parallel-spill | 21 | 133.27 → 68.20 | 116.58 → 99.93 | 34.23 → 30.40 | 223.27 → 209.37 | 0.00 → 0.00 |
| parallel | 9 | 64.56 → 54.26 | 38.98 → 38.86 | 68.22 → 68.22 | 242.08 → 235.56 | 0.00 → 0.00 |
| parallel | 20 | 11.71 → 11.15 | 23.49 → 23.48 | 33.30 → 33.30 | 175.13 → 174.79 | 0.00 → 0.00 |
| parallel | 21 | 35.86 → 32.54 | 71.04 → 71.01 | 84.39 → 84.39 | 190.54 → 200.86 | 0.00 → 0.00 |
| Repeat spill | 3 | 34.71 → 35.32 | 25.10 → 24.52 | 8.36 → 8.20 | 132.08 → 126.09 | 0.00 → 0.00 |
| Repeat spill | 8 | 33.60 → 31.27 | 9.56 → 9.53 | 5.37 → 5.36 | 117.05 → 134.44 | 0.00 → 0.00 |
| Repeat spill | 9 | 142.99 → 126.31 | 39.95 → 39.79 | 68.95 → 68.91 | 162.47 → 149.02 | 0.00 → 0.00 |
| Repeat spill | 20 | 8.75 → 8.37 | 45.52 → 45.48 | 16.79 → 16.79 | 142.00 → 127.97 | 0.00 → 0.00 |
| Repeat spill | 21 | 102.26 → 42.56 | 116.44 → 99.79 | 34.23 → 30.40 | 181.52 → 157.70 | 0.00 → 0.00 |
| Repeat bounded | 3 | 37.92 → 31.20 | 25.10 → 24.50 | 8.36 → 8.20 | 133.33 → 125.73 | 0.00 → 0.00 |
| Repeat bounded | 8 | 38.15 → 25.03 | 9.55 → 9.53 | 5.37 → 5.36 | 125.82 → 129.24 | 0.00 → 0.00 |
| Repeat bounded | 9 | 231.30 → 240.08 | 68.04 → 67.87 | 10.64 → 10.64 | 146.96 → 140.29 | 10.61 → 10.61 |
| Repeat bounded | 20 | 51.95 → 53.09 | 40.84 → 40.77 | 13.15 → 13.15 | 127.68 → 125.69 | 3.54 → 3.54 |
| Repeat bounded | 21 | 146.59 → 141.45 | 100.76 → 100.77 | 6.78 → 6.78 | 126.54 → 124.68 | 10.57 → 10.57 |
| Repeat parallel-spill | 3 | 32.20 → 30.84 | 25.21 → 24.62 | 8.36 → 8.20 | 190.12 → 184.62 | 0.00 → 0.00 |
| Repeat parallel-spill | 8 | 29.89 → 34.19 | 9.68 → 9.70 | 26.40 → 26.39 | 187.93 → 187.00 | 0.00 → 0.00 |
| Repeat parallel-spill | 9 | 354.51 → 227.58 | 40.11 → 39.99 | 68.95 → 68.91 | 231.61 → 230.69 | 0.00 → 0.00 |
| Repeat parallel-spill | 20 | 9.90 → 9.10 | 45.67 → 45.63 | 16.79 → 16.79 | 194.28 → 183.93 | 0.00 → 0.00 |
| Repeat parallel-spill | 21 | 117.45 → 72.57 | 116.57 → 99.91 | 34.23 → 30.40 | 230.64 → 233.95 | 0.00 → 0.00 |
| Repeat parallel | 9 | 63.80 → 90.83 | 38.92 → 38.94 | 68.22 → 68.22 | 218.95 → 219.25 | 0.00 → 0.00 |
| Repeat parallel | 20 | 11.99 → 10.99 | 23.50 → 23.48 | 33.30 → 33.30 | 181.88 → 184.90 | 0.00 → 0.00 |
| Repeat parallel | 21 | 34.70 → 36.16 | 71.06 → 71.03 | 84.39 → 84.39 | 203.44 → 191.84 | 0.00 → 0.00 |

At default limits, Q21 buffered the 72,884 qualifying order keys. Both builds still put 162,314 keys in the two compact sets. The probe resolved 397,561 positions in batches on both builds. Join time fell from 101.04 to 40.56 ms, while peak worker memory fell from 181.93 to 158.04 MiB. Neither build wrote a spill run.

The existing date and decimal builds remained buffered in Q9 and Q20. The extra key-only builds added 1,075 and 190 rows respectively. Neither showed a large change in join time.

The tighter row cap prevented buffering the orders scan in Q21. Both builds wrote 52 runs and 10.57 MB, with peak tracked state of 6.78 MiB. B still buffered the smaller key-only inputs for Q9 and Q20. The tracked peaks were unchanged. Q9 peak working set rose from 128.25 to 145.71 MiB. The Q20 batch probe counts varied between invocations on both builds.

At SF 0.25 the 182,261 qualifying order keys in Q21 no longer fit the buffer allowance. The ordinary build finished without writing to disk. The two compact sets still held 405,662 keys in total. Q21 peak tracked memory stayed at 83.96 MiB. Join time in the separate profiles rose from 274.18 to 299.56 ms even though the warm median was nearly flat. The Q9 and Q20 buffers took 2,653 and 501 extra keys. Q9 still wrote 32 runs and 26.31 MB.

### Reference time

These warm medians use the same B1 and B2 invocations. The DuckDB reference runs first, in process with a 512 MB limit. The worker uses Spark SQL, a separate .NET process and a retained-state limit. Both consume Python results. Query formulations, process boundaries and budgets differ.

| Comparison | Q | QEngine B ms | DuckDB ms | B / DuckDB |
| --- | ---: | ---: | ---: | ---: |
| Default | 9 | 207.84 | 47.73 | 4.35× |
| Default | 20 | 102.15 | 24.50 | 4.17× |
| Default | 21 | 166.87 | 50.72 | 3.29× |
| Bounded | 9 | 309.16 | 47.80 | 6.47× |
| Bounded | 20 | 162.65 | 23.79 | 6.84× |
| Bounded | 21 | 294.52 | 51.97 | 5.67× |
| Larger | 9 | 1241.52 | 112.43 | 11.04× |
| Larger | 20 | 233.10 | 48.98 | 4.76× |
| Larger | 21 | 599.15 | 103.88 | 5.77× |
| spill | 3 | 97.75 | 30.06 | 3.25× |
| spill | 8 | 95.24 | 37.55 | 2.54× |
| spill | 9 | 208.21 | 49.26 | 4.23× |
| spill | 20 | 106.17 | 24.24 | 4.38× |
| spill | 21 | 166.95 | 53.78 | 3.10× |
| bounded | 3 | 97.03 | 29.73 | 3.26× |
| bounded | 8 | 95.52 | 38.34 | 2.49× |
| bounded | 9 | 339.98 | 50.56 | 6.72× |
| bounded | 20 | 168.50 | 24.16 | 6.97× |
| bounded | 21 | 302.48 | 53.51 | 5.65× |
| parallel-spill | 3 | 81.52 | 21.30 | 3.83× |
| parallel-spill | 8 | 76.09 | 21.24 | 3.58× |
| parallel-spill | 9 | 186.92 | 28.75 | 6.50× |
| parallel-spill | 20 | 92.16 | 15.04 | 6.13× |
| parallel-spill | 21 | 171.12 | 27.11 | 6.31× |
| parallel | 9 | 127.22 | 27.22 | 4.67× |
| parallel | 20 | 68.83 | 16.98 | 4.05× |
| parallel | 21 | 150.52 | 28.13 | 5.35× |
| Repeat spill | 3 | 90.57 | 30.21 | 3.00× |
| Repeat spill | 8 | 95.13 | 37.33 | 2.55× |
| Repeat spill | 9 | 209.57 | 48.93 | 4.28× |
| Repeat spill | 20 | 106.33 | 24.33 | 4.37× |
| Repeat spill | 21 | 165.60 | 52.35 | 3.16× |
| Repeat bounded | 3 | 93.35 | 29.63 | 3.15× |
| Repeat bounded | 8 | 91.17 | 37.44 | 2.44× |
| Repeat bounded | 9 | 310.85 | 48.02 | 6.47× |
| Repeat bounded | 20 | 162.44 | 25.84 | 6.29× |
| Repeat bounded | 21 | 296.68 | 51.94 | 5.71× |
| Repeat parallel-spill | 3 | 104.17 | 23.13 | 4.50× |
| Repeat parallel-spill | 8 | 100.75 | 25.12 | 4.01× |
| Repeat parallel-spill | 9 | 241.95 | 33.19 | 7.29× |
| Repeat parallel-spill | 20 | 115.38 | 15.87 | 7.27× |
| Repeat parallel-spill | 21 | 197.65 | 33.11 | 5.97× |
| Repeat parallel | 9 | 147.40 | 28.87 | 5.11× |
| Repeat parallel | 20 | 86.65 | 18.16 | 4.77× |
| Repeat parallel | 21 | 165.20 | 33.10 | 4.99× |

## All 22 queries

Each mode ran A1, B1, B2, A2 with two cold and two warm samples per query per invocation. Each total sums per-query medians in milliseconds over four samples per wheel. All modes used SF 0.1. The one-worker modes used CPU 30 and the four-worker modes used CPUs 30, 29, 25 and 28. The [mode guide](README.md#inner-joins-and-analytical-queries) lists the configured limits. The parallel control disabled spill.

| Mode | Warm A → B | Change | Cold A → B | Change | Slower in both warm pairs |
| --- | ---: | ---: | ---: | ---: | --- |
| spill | 2,320.30 → 2,250.66 | -3.0% | 6,015.99 → 5,986.20 | -0.5% | 3, 4, 5, 6, 9, 10 |
| bounded | 2,788.18 → 2,816.21 | +1.0% | 6,576.50 → 6,632.74 | +0.9% | 5, 9, 10, 11, 12, 13, 17 |
| parallel-spill | 2,308.11 → 1,989.26 | -13.8% | 5,824.06 → 5,714.77 | -1.9% | 5, 15, 16, 22 |
| parallel | 1,438.45 → 1,559.66 | +8.4% | 5,189.59 → 5,756.05 | +10.9% | 5, 10, 11, 13, 14, 15, 18 |

Q3, Q8, Q9, Q20 and Q21 buffered more inner build rows at the default limits. Q3 and Q8 added 3,111 and 147 rows respectively. Q21 saw the largest allocation reduction. Its warm median fell by 32.7% on one worker and 34.8% on four. With the smaller state limit it buffered no orders and took 0.4% longer.

On one worker with default limits, Q3 took 5.6% longer and Q9 took 2.5% longer despite their lower allocations. Q4, Q5 and Q10 also rose by more than 4% each. With the tighter limits the full warm total rose 1.0%. Q9 and Q10 rose 2.2% and 5.9% respectively.

Four workers with spill showed a 13.8% reduction in total warm time, with large differences between orders. For example, the warm Q3 improvement ranged from 3.2% to 54.3%. Q15 and Q22 were slower in both pairs, up 9.1% and 23.5% overall. Neither buffered an integer key. The repeats check these results on other cores.

The four-worker control without spill ran **8.4% slower warm and 10.9% slower cold**. It did not execute the new buffer. Q3 and Q8 took over three times as long on B in the first pair, then improved in the second pair. We retained every sample and repeated the entire control in the reverse order.

The allocation, GC pause and spill write columns sum per-query medians. Peak columns show the maximum over the two sets of 22 profiles per wheel.

| Mode | Allocated MB A → B | GC pause ms A → B | Peak tracked MiB A → B | Written MB A → B | Peak spill MB A → B | Peak worker MiB A → B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| spill | 514.8 → 497.3 | 244.6 → 209.8 | 69.0 → 68.9 | 0.0 → 0.0 | 0.0 → 0.0 | 192.7 → 191.0 |
| bounded | 572.8 → 571.7 | 259.8 → 284.7 | 19.0 → 19.0 | 33.7 → 33.7 | 7.4 → 7.4 | 184.4 → 166.5 |
| parallel-spill | 515.7 → 498.3 | 275.4 → 247.5 | 69.0 → 68.9 | 0.0 → 0.0 | 0.0 → 0.0 | 240.5 → 239.8 |
| parallel | 345.7 → 346.1 | 203.4 → 224.8 | 84.4 → 84.4 | 0.0 → 0.0 | 0.0 → 0.0 | 247.6 → 243.8 |

### Spill results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 181.19 → 177.66 | -3.53 | 0.981 | -0.4% | -1.8% | 180.63 → 177.11 | 337.88 → 344.04 | +6.16 | 1.018 |
| 2 | 70.09 → 70.31 | +0.21 | 1.003 | -1.0% | +2.3% | 69.45 → 69.72 | 240.62 → 244.27 | +3.65 | 1.015 |
| 3 | 92.53 → 97.75 | +5.21 | 1.056 | +9.6% | +2.1% | 92.02 → 97.24 | 273.00 → 288.33 | +15.33 | 1.056 |
| 4 | 44.05 → 47.02 | +2.96 | 1.067 | +7.5% | +5.0% | 43.59 → 46.58 | 198.06 → 211.29 | +13.23 | 1.067 |
| 5 | 104.12 → 110.45 | +6.33 | 1.061 | +3.4% | +6.8% | 103.69 → 110.01 | 278.51 → 296.62 | +18.11 | 1.065 |
| 6 | 34.85 → 35.96 | +1.11 | 1.032 | +2.2% | +4.3% | 34.47 → 35.62 | 180.13 → 187.20 | +7.08 | 1.039 |
| 7 | 89.91 → 89.12 | -0.79 | 0.991 | +3.4% | -4.7% | 89.42 → 88.68 | 268.34 → 267.44 | -0.89 | 0.997 |
| 8 | 92.74 → 95.24 | +2.50 | 1.027 | +8.7% | -3.5% | 92.33 → 94.74 | 275.84 → 273.50 | -2.34 | 0.992 |
| 9 | 203.08 → 208.21 | +5.14 | 1.025 | +3.6% | +0.1% | 202.33 → 207.49 | 368.28 → 375.31 | +7.04 | 1.019 |
| 10 | 196.73 → 205.35 | +8.62 | 1.044 | +4.4% | +5.3% | 196.19 → 204.81 | 378.52 → 379.08 | +0.56 | 1.001 |
| 11 | 40.00 → 39.99 | -0.01 | 1.000 | -0.5% | +0.7% | 36.75 → 36.84 | 209.56 → 207.45 | -2.11 | 0.990 |
| 12 | 62.16 → 61.84 | -0.32 | 0.995 | +0.1% | -0.7% | 61.75 → 61.43 | 221.86 → 222.42 | +0.57 | 1.003 |
| 13 | 83.17 → 83.56 | +0.40 | 1.005 | -0.6% | +1.3% | 82.69 → 83.13 | 201.78 → 203.27 | +1.49 | 1.007 |
| 14 | 85.64 → 81.59 | -4.06 | 0.953 | -1.9% | -6.7% | 85.07 → 81.17 | 247.38 → 238.88 | -8.49 | 0.966 |
| 15 | 53.85 → 51.01 | -2.84 | 0.947 | -2.7% | +10.6% | 53.38 → 50.57 | 225.71 → 222.85 | -2.86 | 0.987 |
| 16 | 73.91 → 72.99 | -0.92 | 0.988 | +0.1% | -3.2% | 71.73 → 71.20 | 237.41 → 229.13 | -8.28 | 0.965 |
| 17 | 169.26 → 161.78 | -7.48 | 0.956 | +0.4% | -10.3% | 168.83 → 161.36 | 338.64 → 329.65 | -8.99 | 0.973 |
| 18 | 156.36 → 156.87 | +0.52 | 1.003 | +4.0% | -2.2% | 155.12 → 156.34 | 341.77 → 339.45 | -2.32 | 0.993 |
| 19 | 86.30 → 86.18 | -0.12 | 0.999 | +3.4% | -2.0% | 85.89 → 85.69 | 263.20 → 257.51 | -5.69 | 0.978 |
| 20 | 107.16 → 106.17 | -0.99 | 0.991 | -0.9% | -3.2% | 106.74 → 105.73 | 299.59 → 301.04 | +1.45 | 1.005 |
| 21 | 248.17 → 166.95 | -81.22 | 0.673 | -31.0% | -34.1% | 247.67 → 166.45 | 421.30 → 355.65 | -65.65 | 0.844 |
| 22 | 45.00 → 44.66 | -0.34 | 0.992 | -1.3% | -0.2% | 44.55 → 44.18 | 208.61 → 211.78 | +3.17 | 1.015 |

### Bounded results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 181.78 → 177.85 | -3.93 | 0.978 | -6.7% | -0.0% | 181.23 → 177.35 | 354.24 → 356.46 | +2.22 | 1.006 |
| 2 | 67.01 → 66.72 | -0.29 | 0.996 | +3.6% | -8.3% | 66.44 → 66.07 | 248.83 → 247.81 | -1.02 | 0.996 |
| 3 | 103.76 → 97.03 | -6.73 | 0.935 | -2.7% | -9.7% | 103.23 → 96.51 | 284.63 → 281.66 | -2.96 | 0.990 |
| 4 | 103.13 → 102.30 | -0.83 | 0.992 | +0.6% | -2.3% | 102.75 → 101.92 | 270.17 → 270.70 | +0.53 | 1.002 |
| 5 | 104.44 → 108.74 | +4.29 | 1.041 | +3.0% | +9.2% | 104.00 → 106.25 | 286.45 → 299.87 | +13.42 | 1.047 |
| 6 | 36.71 → 36.01 | -0.70 | 0.981 | +1.7% | -3.4% | 36.31 → 35.66 | 187.16 → 190.67 | +3.52 | 1.019 |
| 7 | 91.82 → 92.49 | +0.67 | 1.007 | +2.6% | -2.2% | 91.37 → 92.03 | 271.58 → 275.66 | +4.08 | 1.015 |
| 8 | 96.44 → 95.52 | -0.92 | 0.990 | -3.8% | +9.8% | 95.97 → 93.29 | 301.75 → 287.78 | -13.97 | 0.954 |
| 9 | 332.50 → 339.98 | +7.48 | 1.022 | +0.8% | +3.0% | 331.84 → 339.21 | 500.82 → 537.05 | +36.23 | 1.072 |
| 10 | 218.79 → 231.80 | +13.01 | 1.059 | +5.0% | +6.0% | 218.25 → 231.21 | 408.67 → 420.42 | +11.75 | 1.029 |
| 11 | 41.18 → 44.00 | +2.82 | 1.069 | +6.8% | +30.7% | 37.96 → 40.67 | 211.09 → 219.08 | +7.98 | 1.038 |
| 12 | 61.54 → 64.11 | +2.56 | 1.042 | +4.6% | +3.1% | 61.15 → 63.67 | 222.23 → 227.49 | +5.25 | 1.024 |
| 13 | 210.63 → 216.02 | +5.39 | 1.026 | +0.5% | +32.0% | 210.20 → 215.56 | 361.16 → 362.92 | +1.76 | 1.005 |
| 14 | 83.03 → 82.57 | -0.47 | 0.994 | -2.0% | +0.7% | 82.63 → 82.15 | 239.24 → 240.39 | +1.15 | 1.005 |
| 15 | 51.78 → 51.39 | -0.39 | 0.993 | -3.5% | +0.1% | 51.33 → 50.95 | 223.25 → 220.53 | -2.72 | 0.988 |
| 16 | 73.17 → 73.62 | +0.45 | 1.006 | -1.8% | +26.9% | 71.10 → 71.02 | 231.91 → 228.88 | -3.03 | 0.987 |
| 17 | 161.30 → 162.03 | +0.73 | 1.005 | +0.1% | +3.7% | 160.86 → 161.61 | 329.51 → 327.24 | -2.27 | 0.993 |
| 18 | 174.70 → 175.23 | +0.54 | 1.003 | -1.8% | +1.8% | 174.21 → 174.73 | 355.99 → 346.86 | -9.13 | 0.974 |
| 19 | 84.45 → 83.67 | -0.78 | 0.991 | -2.1% | -1.5% | 84.03 → 83.27 | 248.47 → 248.67 | +0.20 | 1.001 |
| 20 | 166.10 → 168.50 | +2.40 | 1.014 | -1.3% | +4.8% | 165.73 → 168.08 | 352.20 → 360.69 | +8.49 | 1.024 |
| 21 | 301.37 → 302.48 | +1.10 | 1.004 | -2.5% | +2.9% | 300.89 → 302.03 | 479.77 → 474.77 | -5.00 | 0.990 |
| 22 | 42.53 → 44.16 | +1.63 | 1.038 | -0.7% | +7.4% | 42.04 → 43.73 | 207.40 → 207.13 | -0.27 | 0.999 |

### Parallel-spill results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 166.40 → 139.34 | -27.05 | 0.837 | -7.2% | -18.5% | 165.85 → 138.73 | 316.38 → 300.38 | -16.00 | 0.949 |
| 2 | 84.80 → 67.71 | -17.09 | 0.798 | +0.8% | -31.9% | 84.24 → 67.11 | 233.39 → 236.51 | +3.12 | 1.013 |
| 3 | 136.03 → 81.52 | -54.50 | 0.599 | -3.2% | -54.3% | 135.52 → 81.11 | 291.84 → 267.79 | -24.05 | 0.918 |
| 4 | 64.91 → 39.53 | -25.38 | 0.609 | -18.2% | -50.3% | 64.49 → 39.18 | 209.76 → 206.17 | -3.59 | 0.983 |
| 5 | 88.27 → 88.05 | -0.22 | 0.997 | +1.6% | +3.5% | 87.87 → 87.66 | 269.09 → 276.21 | +7.12 | 1.026 |
| 6 | 31.93 → 29.71 | -2.21 | 0.931 | -6.1% | -0.8% | 31.59 → 29.38 | 181.79 → 183.88 | +2.09 | 1.012 |
| 7 | 79.09 → 78.41 | -0.68 | 0.991 | +3.0% | -15.8% | 78.71 → 78.02 | 282.22 → 275.87 | -6.36 | 0.977 |
| 8 | 81.07 → 76.09 | -4.98 | 0.939 | +11.9% | -17.7% | 80.71 → 75.71 | 285.07 → 263.62 | -21.46 | 0.925 |
| 9 | 248.59 → 186.92 | -61.67 | 0.752 | -6.8% | -25.1% | 247.84 → 186.06 | 357.71 → 346.59 | -11.12 | 0.969 |
| 10 | 175.19 → 177.00 | +1.80 | 1.010 | +3.6% | -6.2% | 174.67 → 176.53 | 365.02 → 346.71 | -18.30 | 0.950 |
| 11 | 38.58 → 37.93 | -0.65 | 0.983 | -0.9% | -11.2% | 35.36 → 34.82 | 209.14 → 204.92 | -4.22 | 0.980 |
| 12 | 57.06 → 45.62 | -11.44 | 0.799 | -20.1% | -22.3% | 56.68 → 45.30 | 214.18 → 207.84 | -6.34 | 0.970 |
| 13 | 79.12 → 75.58 | -3.54 | 0.955 | -0.4% | -4.7% | 78.71 → 75.16 | 200.23 → 199.37 | -0.86 | 0.996 |
| 14 | 95.41 → 85.43 | -9.99 | 0.895 | -17.2% | -1.8% | 95.02 → 85.03 | 239.90 → 241.98 | +2.08 | 1.009 |
| 15 | 38.54 → 42.03 | +3.50 | 1.091 | +4.2% | +16.4% | 38.15 → 41.63 | 203.31 → 211.98 | +8.67 | 1.043 |
| 16 | 72.90 → 74.26 | +1.36 | 1.019 | +0.5% | +2.8% | 70.89 → 72.44 | 232.33 → 239.36 | +7.04 | 1.030 |
| 17 | 146.50 → 146.87 | +0.37 | 1.003 | -15.8% | +11.5% | 146.10 → 146.37 | 302.55 → 333.81 | +31.26 | 1.103 |
| 18 | 151.16 → 137.12 | -14.04 | 0.907 | -5.4% | -10.8% | 150.68 → 136.60 | 311.93 → 315.96 | +4.03 | 1.013 |
| 19 | 65.94 → 62.43 | -3.51 | 0.947 | +8.4% | -14.1% | 65.59 → 62.07 | 232.87 → 234.02 | +1.15 | 1.005 |
| 20 | 100.09 → 92.16 | -7.93 | 0.921 | +12.7% | -6.0% | 99.70 → 91.82 | 280.13 → 271.38 | -8.75 | 0.969 |
| 21 | 262.45 → 171.12 | -91.33 | 0.652 | -32.0% | -39.9% | 262.02 → 170.70 | 385.63 → 339.27 | -46.36 | 0.880 |
| 22 | 44.07 → 54.41 | +10.34 | 1.235 | +19.0% | +21.5% | 43.67 → 54.03 | 219.60 → 211.14 | -8.45 | 0.962 |

### Parallel results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 69.21 → 87.58 | +18.37 | 1.265 | +159.3% | -12.1% | 68.96 → 87.33 | 225.67 → 293.62 | +67.95 | 1.301 |
| 2 | 26.90 → 53.81 | +26.91 | 2.000 | +228.8% | -16.0% | 26.48 → 53.50 | 202.99 → 246.14 | +43.14 | 1.213 |
| 3 | 61.07 → 65.14 | +4.08 | 1.067 | +229.3% | -7.8% | 60.82 → 64.78 | 243.45 → 340.67 | +97.22 | 1.399 |
| 4 | 28.33 → 38.83 | +10.50 | 1.371 | +101.5% | -16.6% | 28.15 → 38.66 | 195.59 → 201.41 | +5.82 | 1.030 |
| 5 | 56.39 → 67.71 | +11.33 | 1.201 | +30.0% | +8.1% | 56.21 → 67.44 | 243.68 → 271.92 | +28.24 | 1.116 |
| 6 | 30.12 → 49.00 | +18.88 | 1.627 | +247.7% | -0.2% | 29.87 → 48.81 | 183.54 → 251.73 | +68.19 | 1.372 |
| 7 | 52.33 → 81.01 | +28.68 | 1.548 | +162.5% | -10.6% | 52.14 → 80.70 | 243.06 → 357.22 | +114.16 | 1.470 |
| 8 | 63.45 → 70.92 | +7.48 | 1.118 | +237.2% | -14.9% | 63.26 → 70.75 | 245.27 → 299.71 | +54.44 | 1.222 |
| 9 | 118.44 → 127.22 | +8.78 | 1.074 | +30.6% | -1.2% | 117.88 → 126.58 | 285.63 → 304.35 | +18.72 | 1.066 |
| 10 | 96.61 → 109.67 | +13.07 | 1.135 | +33.2% | +3.3% | 96.28 → 109.10 | 273.04 → 295.68 | +22.64 | 1.083 |
| 11 | 30.61 → 31.55 | +0.94 | 1.031 | +0.5% | +16.8% | 27.57 → 28.63 | 213.33 → 216.61 | +3.28 | 1.015 |
| 12 | 60.08 → 56.73 | -3.35 | 0.944 | -3.1% | -1.0% | 59.81 → 56.56 | 224.12 → 236.29 | +12.17 | 1.054 |
| 13 | 71.24 → 75.40 | +4.16 | 1.058 | +5.3% | +10.4% | 70.97 → 75.18 | 208.92 → 205.20 | -3.72 | 0.982 |
| 14 | 50.93 → 54.81 | +3.88 | 1.076 | +25.2% | +2.9% | 50.75 → 54.61 | 213.14 → 226.46 | +13.31 | 1.062 |
| 15 | 36.44 → 40.87 | +4.43 | 1.122 | +27.1% | +2.7% | 36.23 → 40.66 | 216.64 → 230.27 | +13.63 | 1.063 |
| 16 | 38.27 → 38.96 | +0.68 | 1.018 | +4.8% | -0.9% | 36.27 → 37.14 | 196.76 → 205.15 | +8.39 | 1.043 |
| 17 | 121.11 → 105.90 | -15.21 | 0.874 | -1.6% | -11.6% | 120.76 → 105.74 | 271.83 → 270.65 | -1.18 | 0.996 |
| 18 | 75.43 → 76.49 | +1.06 | 1.014 | +2.5% | +17.7% | 75.19 → 76.21 | 258.99 → 255.93 | -3.06 | 0.988 |
| 19 | 76.18 → 64.32 | -11.86 | 0.844 | -13.3% | -4.0% | 76.01 → 64.15 | 250.61 → 241.90 | -8.71 | 0.965 |
| 20 | 72.78 → 68.83 | -3.95 | 0.946 | -14.0% | -4.0% | 72.62 → 68.62 | 273.20 → 253.69 | -19.51 | 0.929 |
| 21 | 158.47 → 150.52 | -7.95 | 0.950 | +8.2% | -11.3% | 158.23 → 150.34 | 318.61 → 327.02 | +8.41 | 1.026 |
| 22 | 44.08 → 44.40 | +0.32 | 1.007 | -9.8% | +0.4% | 43.89 → 44.20 | 201.52 → 224.41 | +22.90 | 1.114 |

### Repeated comparisons

The repeat used CPU 27 for one worker and CPUs 27, 21, 17 and 13 for four. Each invocation measured four cold and four warm actions per query at SF 0.1. Every mode ran B1, A1, A2, B2, reversing the orders used for the first set.

We repeated Q9, Q20, Q21 and every query whose buffered inner build count changed in each mode, adding Q15 and Q19 on four workers. A query also joined the repeat if both pairs were slower and the pooled increase reached 3 ms or 4%, or if the pooled increase reached 12 ms or 15% regardless of order. Selection used unrounded medians. We repeated all 22 queries without spill because the first and second pairs differed sharply on Q3 and Q8.

| Mode | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| spill | 3 | 95.86 → 90.57 | -5.5% | -1.7% | -7.7% | 272.99 → 269.06 | 4.8% |
| spill | 4 | 44.88 → 44.05 | -1.8% | -0.2% | -3.6% | 198.12 → 198.49 | 4.8% |
| spill | 5 | 106.84 → 106.56 | -0.3% | +0.1% | +0.7% | 281.26 → 279.75 | 4.8% |
| spill | 8 | 94.57 → 95.13 | +0.6% | -0.3% | +4.4% | 274.05 → 275.30 | 4.8% |
| spill | 9 | 219.89 → 209.57 | -4.7% | -4.7% | -9.5% | 383.18 → 368.49 | 4.8% |
| spill | 10 | 203.83 → 198.93 | -2.4% | -2.3% | -3.2% | 398.20 → 375.06 | 4.8% |
| spill | 20 | 107.04 → 106.33 | -0.7% | -1.1% | +5.1% | 301.71 → 289.64 | 4.8% |
| spill | 21 | 245.42 → 165.60 | -32.5% | -31.4% | -34.3% | 414.88 → 345.52 | 4.8% |
| bounded | 3 | 98.06 → 93.35 | -4.8% | -7.3% | -4.6% | 277.53 → 272.79 | 2.2% |
| bounded | 5 | 105.37 → 105.56 | +0.2% | -1.5% | +2.4% | 279.94 → 279.88 | 2.2% |
| bounded | 8 | 93.74 → 91.17 | -2.7% | -3.8% | +2.4% | 279.33 → 276.56 | 2.2% |
| bounded | 9 | 314.81 → 310.85 | -1.3% | -2.4% | +2.1% | 491.03 → 486.17 | 2.2% |
| bounded | 10 | 222.32 → 220.66 | -0.7% | +3.5% | -1.1% | 395.95 → 396.30 | 2.2% |
| bounded | 11 | 41.45 → 41.40 | -0.1% | +2.3% | -0.1% | 212.23 → 204.81 | 2.2% |
| bounded | 12 | 61.61 → 61.71 | +0.2% | +1.1% | -1.7% | 214.00 → 216.97 | 2.2% |
| bounded | 13 | 200.32 → 209.71 | +4.7% | +4.3% | +5.3% | 344.93 → 356.39 | 2.2% |
| bounded | 20 | 161.54 → 162.44 | +0.6% | -0.2% | +1.3% | 345.82 → 348.38 | 2.2% |
| bounded | 21 | 295.53 → 296.68 | +0.4% | +20.2% | -0.7% | 468.70 → 466.09 | 2.2% |
| parallel-spill | 3 | 102.22 → 104.17 | +1.9% | -1.2% | +1.6% | 295.47 → 290.92 | 24.5% |
| parallel-spill | 8 | 91.96 → 100.75 | +9.6% | +7.5% | +18.6% | 296.60 → 302.76 | 24.5% |
| parallel-spill | 9 | 279.05 → 241.95 | -13.3% | -19.5% | -0.6% | 374.60 → 363.34 | 24.5% |
| parallel-spill | 15 | 59.97 → 55.63 | -7.2% | -10.6% | -6.4% | 235.55 → 250.61 | 24.5% |
| parallel-spill | 19 | 96.22 → 93.01 | -3.3% | -6.2% | +0.7% | 268.98 → 272.66 | 24.5% |
| parallel-spill | 20 | 109.70 → 115.38 | +5.2% | +4.8% | +2.1% | 306.17 → 297.84 | 24.5% |
| parallel-spill | 21 | 320.41 → 197.65 | -38.3% | -31.9% | -38.4% | 435.11 → 361.12 | 24.5% |
| parallel-spill | 22 | 46.73 → 48.85 | +4.5% | +9.6% | -3.6% | 220.57 → 226.32 | 24.5% |
| parallel | 1 | 102.66 → 101.29 | -1.3% | +4.6% | -7.4% | 257.57 → 269.87 | 39.0% |
| parallel | 2 | 29.46 → 30.79 | +4.5% | +4.4% | +0.5% | 200.27 → 205.63 | 39.0% |
| parallel | 3 | 78.74 → 78.28 | -0.6% | -6.7% | +8.4% | 265.41 → 262.74 | 39.0% |
| parallel | 4 | 38.73 → 41.86 | +8.1% | +3.9% | +23.2% | 209.79 → 216.72 | 39.0% |
| parallel | 5 | 73.99 → 77.36 | +4.6% | +13.4% | +2.2% | 266.48 → 260.97 | 39.0% |
| parallel | 6 | 46.53 → 45.99 | -1.2% | -1.3% | -0.1% | 202.67 → 208.18 | 39.0% |
| parallel | 7 | 77.14 → 79.10 | +2.5% | -2.7% | +5.6% | 259.89 → 272.65 | 39.0% |
| parallel | 8 | 86.34 → 86.52 | +0.2% | -4.6% | +4.9% | 274.02 → 281.64 | 39.0% |
| parallel | 9 | 150.83 → 147.40 | -2.3% | -6.8% | -2.5% | 309.43 → 300.98 | 39.0% |
| parallel | 10 | 115.57 → 109.80 | -5.0% | -2.0% | -8.0% | 311.41 → 307.52 | 39.0% |
| parallel | 11 | 35.48 → 33.91 | -4.4% | -1.8% | -4.7% | 208.81 → 214.14 | 39.0% |
| parallel | 12 | 73.70 → 78.95 | +7.1% | -0.2% | +25.7% | 246.35 → 258.41 | 39.0% |
| parallel | 13 | 71.90 → 76.37 | +6.2% | -0.6% | +29.4% | 222.47 → 205.69 | 39.0% |
| parallel | 14 | 50.07 → 47.83 | -4.5% | -1.6% | -8.4% | 217.50 → 212.26 | 39.0% |
| parallel | 15 | 52.26 → 51.96 | -0.6% | +6.0% | -5.0% | 241.49 → 230.65 | 39.0% |
| parallel | 16 | 37.10 → 35.98 | -3.0% | +0.5% | -6.8% | 199.09 → 206.11 | 39.0% |
| parallel | 17 | 135.50 → 137.13 | +1.2% | +4.7% | -1.1% | 315.41 → 314.79 | 39.0% |
| parallel | 18 | 89.53 → 80.75 | -9.8% | -15.4% | -8.1% | 267.70 → 283.77 | 39.0% |
| parallel | 19 | 88.38 → 97.24 | +10.0% | +8.7% | +7.6% | 267.81 → 275.96 | 39.0% |
| parallel | 20 | 85.49 → 86.65 | +1.4% | -0.9% | +6.4% | 281.46 → 289.93 | 39.0% |
| parallel | 21 | 168.66 → 165.20 | -2.0% | -3.7% | -0.3% | 326.77 → 324.55 | 39.0% |
| parallel | 22 | 46.04 → 42.58 | -7.5% | -2.5% | -19.1% | 214.76 → 206.50 | 39.0% |

With one worker and default limits, warm Q21 improved 32.5% on the new core. Q3 and Q9 also improved, reversing their initial increases. The eight-query warm total fell 9.1%. Under tighter limits the ten selected queries were nearly flat in total (−0.1%). Q13 was 4.7% slower in this repeat and 2.6% slower in the first bounded matrix. It was 1.8% faster in the focused comparison. It did not use an inner join buffer.

On four workers with spill, Q21 improved 38.3% and both orders improved again. Q9 improved 13.3%. Q15 reversed direction and improved 7.2%. Q8 and Q20 were slower in both pairs, up 9.6% and 5.2%. Q22 rose 4.5% with mixed directions. This eight-query warm total fell 13.5%, with sibling activity reaching 24.5%.

The full four-worker control without spill took 1,734.11 → 1,732.96 ms warm (−0.1%) and 5,566.58 → 5,609.67 ms cold (+0.8%). Q3 and Q8 were within 1% of their baselines. Q2, Q4, Q5 and Q19 were slower in both pairs. Q19 rose 10.0%, consistent with the timing variability in [earlier comparisons](buffered-inner-joins.md). Sibling activity reached 39.0%. These results support an improvement on Q21 when orders fit in the buffer. They leave the no-spill differences unresolved.

## Verification

The [native tests](../../tests/QEngine.Tests/BufferedInnerJoinTests.cs) cover a single build pass, duplicate keys across pages, handoff, cancellation and probe output limits. [Python integration tests](../../tests/joins/test_buffered_inner_join.py) exercise both integer widths, nulls on each side, signed extrema, disabled options, resource cleanup and every copy of the probe row.

Both installed Release wheels passed DuckDB answer checks in both execution orders. Comparisons checked the inputs, answers and release of tracked state. The Release build passed all 2,978 .NET tests, including 916 Iceberg tests. The installed wheel passed 2,107 Python tests. Ruff and mypy passed. Classic Spark 3.5.8 on Java 17 passed 42 cases with nine deprecation warnings. Classic Spark 4.3.0 on Java 21 passed 46 cases. On CPython 3.10.20 with PyArrow 18.0.0 a minimal install passed A → B → A and rejected a check for the wrong host after rollback.

All data tests used generated data or local fixtures, loopback-only isolation and a resource supervisor with floors of 16 GiB available RAM and 20 GiB free disk. The table gives sampled extremes for the benchmark processes.

| Workload | Largest sampled process tree MiB | Minimum available RAM GiB | Minimum free disk GiB |
| --- | ---: | ---: | ---: |
| Default | 562.6 | 86.8 | 423.9 |
| Bounded | 562.0 | 85.9 | 422.9 |
| Larger | 639.8 | 85.4 | 418.2 |
| spill | 634.2 | 87.2 | 422.4 |
| bounded | 605.1 | 85.5 | 421.6 |
| parallel-spill | 622.8 | 85.3 | 421.1 |
| parallel | 595.0 | 84.4 | 420.9 |
| Repeat spill | 562.5 | 88.8 | 419.5 |
| Repeat bounded | 562.3 | 87.8 | 419.2 |
| Repeat parallel-spill | 564.9 | 88.6 | 418.9 |
| Repeat parallel | 564.8 | 88.1 | 418.7 |

## Reproduce

Use the [build instructions](utf8-search.md#reproduce-the-comparisons) with Linux x86-64, .NET 11.0.0, CPython 3.12.3, DuckDB and duckdb-extension-tpch 2.0.0 and PyArrow 26.0.1. Both development wheels carry version 0.88.0. The archive hashes identify these builds and can change on rebuild.

| Build | Engine source | Wheel SHA-256 |
| --- | --- | --- |
| A | `dd292e3c38941721a07b1f309a3c1c02c015c287` | `53e1470e822df3a887e56fd24f5d9b2814d0b1e7df9cf692ce503412928ba9f8` |
| B | `d7599df9cb4dd2ddc6713b467c6047c3d0900a0c` | `fc4a96eb0b00ef40fcf9e6b8e868dd16b69961bd4a0f8bd91bfd6f61d6b12073` |

Set `A` and `B` to the absolute paths of the respective Python executables. Keep interpreter symlinks intact. Set `DOTNET_ROOT` to the installed runtime. Run from the candidate checkout, using available logical CPUs on different physical cores. The [sibling sampling notes](bounded-sort-comparisons.md#reproduce-the-comparisons) describe the CPU check. Keep raw reports private.

```bash
set -eu
out=$(mktemp -d)
cpus=(30 29 25 28)

supervise_integer_keys() {
  local name=$1
  shift
  python3 scripts/ci/watch_resources.py --report "$out/guard-$name.json" \
    --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
    --min-free-disk-bytes 21474836480 -- scripts/iceberg/offline.sh \
    env DOTNET_ROOT="$DOTNET_ROOT" "$@"
}

compare_integer_keys() {
  local name=$1 order=$2 affinity=$3 width=$4 queries=$5 scale=$6 runs=$7 id py pair
  shift 7
  for id in $order; do
    py=$A
    if [[ $id == b* ]]; then py=$B; fi
    supervise_integer_keys "$name-$id" env DOTNET_PROCESSOR_COUNT="$width" ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
      taskset -c "$affinity" "$py" -I tools/benchmarks/tpch.py --scale-factor "$scale" \
      --queries "$queries" --runs "$runs" --phase-timings --duckdb-threads "$width" \
      --execution-parallelism "$width" --parquet-parallelism "$width" \
      "$@" \
      --output "$out/$name-$id.json" >"$out/$name-$id.log"
  done
  for pair in 'a1 b1' 'a2 b2' 'a1 a2' 'b1 b2'; do
    set -- $pair
    python3 tools/benchmarks/compare_tpch.py "$out/$name-$1.json" "$out/$name-$2.json" \
      --output "$out/$name-$1-$2.json"
  done
}

compare_integer_keys focused 'a1 b1 b2 a2' 26 1 4,9,13,18,20,21,22 0.1 4
compare_integer_keys tighter 'b1 a1 a2 b2' 26 1 4,9,13,18,20,21,22 0.1 4 --max-memory-bytes 67108864 --max-state-rows 32768
for mode in spill bounded parallel-spill parallel; do
  supervise_integer_keys "matrix-$mode" python3 -m tools.benchmarks.run_tpch_matrix --mode "$mode" \
    --cpus "${cpus[@]}" --runs 2 --baseline "$A" --candidate "$B" --output-dir "$out/$mode"
done
compare_integer_keys repeat-spill 'b1 a1 a2 b2' 27 1 3,4,5,8,9,10,20,21 0.1 4
compare_integer_keys repeat-bounded 'b1 a1 a2 b2' 27 1 3,5,8,9,10,11,12,13,20,21 0.1 4 --max-memory-bytes 67108864 --max-state-rows 32768
compare_integer_keys repeat-four 'b1 a1 a2 b2' 27,21,17,13 4 3,8,9,15,19,20,21,22 0.1 4
compare_integer_keys repeat-control 'b1 a1 a2 b2' 27,21,17,13 4 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22 0.1 4 --no-spill
compare_integer_keys larger 'b1 a1 a2 b2' 27 1 9,20,21 0.25 3
```
