# Compact spill pages, pair widths and short text

This follows the [compact merge and filtered scan study](compact-merge-and-filtered-scans.md) on generated TPC-H Parquet data. The goal was to cut driver CPU while preserving output, admission, memory limits and spill traffic. The same-build controls below show how much the shared host varied. They do not establish a confidence interval.

- **Q17.** Keep the single-pass writer. At SF 0.5, mean warm time fell 16.9% with eight calls and 15.3% with twelve. The longer comparison went from 599.03 to 507.10 ms. Peak worker working set rose 12.3 MiB. Both comparisons retained 115 runs and 34,026,272 bytes written.
- **Q21.** Keep the per-block width decision for its local CPU saving. There is no consistent startup or whole-query gain. Both shorter isolated comparisons were slower. The 52-call results split by order.
- **Q9.** Bind short-text offsets and data together. Probe CPU fell across all three diagnostic windows. At SF 0.5 warm time fell 2.7%, with a 13.1% cold increase and higher variability. The long-session evidence is mixed.
- **Q7 and Q8.** Keep reader defaults and queue capacity unchanged. The next experiment is a measured comparison of selective Q8 payload reads against the standard columnar scan.
- **Regression to investigate.** Q3 was 10.0% slower in the 24-call bounded repeat. Both orders exceeded the movement in their matching-wheel controls. No Q3 profile entered a spill path. The short 22-query totals rose 2.7% bounded and 0.1% serial.

## Driver CPU

Each trial changed one C# operation relative to A. Temporary Release CLI builds on Linux measured thread CPU with `clock_gettime(CLOCK_THREAD_CPUTIME_ID)`. Each order averages the median of the indicated calls in two new workers per build. The sequence was A, trial, trial, A then trial, A, A, trial. The last two columns repeat both orders with identical baseline binaries. The timers were outside the shipped wheels. Treat these as diagnostics separate from the installed-wheel timings below.

| Scope | Actions | Order 1 ms | Order 2 ms | Mean ms | Change | Same 1 | Same 2 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Compact pages | 1–4 | 98.06 → 26.84 | 109.04 → 22.41 | 103.55 → 24.62 | -76.2% | +7.5% | +8.5% |
| Compact pages | 5–8 | 39.47 → 21.18 | 27.11 → 20.03 | 33.29 → 20.60 | -38.1% | -10.5% | -0.9% |
| Merge | 1–4 | 125.72 → 109.59 | 143.95 → 106.96 | 134.84 → 108.27 | -19.7% | +9.8% | +2.5% |
| Merge | 5–8 | 90.21 → 91.12 | 89.28 → 86.70 | 89.74 → 88.91 | -0.9% | +16.6% | -2.8% |
| Width | 1–4 | 1.81 → 1.14 | 1.78 → 1.07 | 1.79 → 1.11 | -38.3% | +4.3% | -0.3% |
| Width | 5–20 | 1.59 → 1.07 | 1.50 → 1.10 | 1.54 → 1.09 | -29.4% | +4.2% | -6.7% |
| Clustered write | 1–4 | 20.32 → 19.24 | 21.26 → 17.66 | 20.79 → 18.45 | -11.2% | +1.5% | +3.6% |
| Clustered write | 5–20 | 18.32 → 18.29 | 17.70 → 17.51 | 18.01 → 17.90 | -0.6% | +4.0% | -4.5% |
| Build | 1–4 | 4.82 → 7.65 | 4.90 → 7.41 | 4.86 → 7.53 | +54.8% | +40.6% | +16.2% |
| Build | 13–24 | 4.96 → 5.06 | 5.85 → 5.29 | 5.41 → 5.18 | -4.3% | +6.8% | +6.5% |
| Build | 25–48 | 4.28 → 4.29 | 4.54 → 4.44 | 4.41 → 4.37 | -1.0% | +0.9% | +2.3% |
| Probe | 1–4 | 13.42 → 9.60 | 14.88 → 10.99 | 14.15 → 10.30 | -27.2% | +4.7% | -5.1% |
| Probe | 13–24 | 13.05 → 7.76 | 9.08 → 8.73 | 11.07 → 8.24 | -25.5% | +23.4% | +9.7% |
| Probe | 25–48 | 6.24 → 5.91 | 7.56 → 6.31 | 6.90 → 6.11 | -11.5% | +3.4% | +12.1% |

- **Q17.** At SF 0.5, time [page creation](../../src/RePark/Operators/Aggregates/DecimalGroupPages.cs) from reservation through construction, before yielding each pooled page. This includes run generation and merge output to private streams. The broader merge timer covers active enumeration, excluding consumer time between yields. The scopes overlap. With 3,790,897 rows across all pages including public output, the new code writes the Int32 key and sum and UInt8 count together, requesting nine bytes per row instead of twelve. The pool can still return the same bucket. Every null slot is overwritten. Only the synchronous writer borrows the array. Public output, larger counts and wider coefficients use existing builders.
- **Q21.** At SF 0.1 sum the four clustered streams per action, 917,427 pairs in total. Time [RunSchema](../../src/RePark/Operators/Distinct/IntegerPairSpill.cs) across all complete prefixes, then separately time the region from schema selection through sorting and appending. Biasing both columns into the unsigned Int32 range and accumulating high bits cut width-check CPU in both orders. The check is a small fraction of the action.
- **Q9.** At SF 0.1 sum the [StageBatch](../../src/RePark/Operators/Joins/JoinPartitionBuffers.cs) intervals per side including intermediate flushes, excluding final drain. The build has 150,000 rows in 19 calls and the probe 32,160 in 74. Bind the sliced offsets and original UTF-8 buffer once per batch. Exact byte offsets, character-count accounting, nulls, oversized-text fallback and partition order stay intact. The integer build does not use this code. Its early CPU rose 2.67 ms in the trial. Both same-build orders also had large early shifts. Later probe CPU was lower in both orders but some shifts were smaller than the same-build variation.

CLI trials use the bounded settings below with one first action, then 1, 15 or 42 warm actions and 6, 4 or 5 profiles for Q17, Q21 or Q9 respectively. The intervals include the first action and later profile actions. Their instrumentation and tiering differ from the installed-wheel sessions. Use CPUs 20–23, 4–7 and 28–31 respectively. The unchanged Q17 and Q21 controls used 24–27.

## Reader trials

No reader policy changed. Forcing the driver to try dequeueing before waiting on the channel improved Q7 by 6.9% and 12.2% in the 23-warm trial, then cost 0.4% and 0.8% across 42 warm calls. Q8 changed by +0.5% and −11.2%, then +0.1% and −4.6%. Q6 changed by −14.0% and +0.1%, then +0.0% and −6.6%. These were bounded SF 0.1 CLI comparisons on CPUs 12–15, first with Q6, Q7, Q8 and Q10 and four profiles, then Q6, Q7 and Q8 and six profiles. The second order reversed the query list. Keep the existing wait and cancellation path.

Two other SF 0.1 trials were discarded. Comparing composite strings by manually slicing offsets in Q10 slowed both orders by 5.9% and 4.5% at 23 warm calls and six profiles on CPUs 24–27. Using 32-bit words and unrolling the four Bloom filter operations for Q9 increased profile CPU by 11.7% and 8.1% at 42 warm calls and five profiles on CPUs 28–31. The existing filter and grouping paths stay in place.

### Selective decoding

This is a count of potential payload ranges before reading the other columns. It does not measure native page reads, decompression or elapsed time. Use the [generator](tpch.py) for lineitem, part, supplier and nation. Walk each row group in independent 8,192-row batches. Within each batch record the zero-based positions matching the condition in order. Start a new range when the distance from the last match exceeds the gap. Sum the inclusive range lengths. The [selective reader](../../src/RePark/Storage/Parquet/ParquetSelectedColumn.cs) uses this distance rule. The date filter is a scan predicate. The supplier and part checks model possible join-derived selections.

| SF | Lineitem condition | Matches | Gap 256 ranges | Rows covered | Gap 32 ranges | Rows covered |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 0.1 | Q7 ship date | 182,762 | 74 | 599,467 | 1,985 | 519,468 |
| 0.1 | Q7 date and supplier | 15,631 | 103 | 584,677 | 6,539 | 115,740 |
| 0.1 | Q8 part | 4,485 | 693 | 340,072 | 3,564 | 17,982 |
| 0.25 | Q7 ship date | 457,747 | 184 | 1,496,831 | 4,953 | 1,297,822 |
| 0.25 | Q7 date and supplier | 37,930 | 262 | 1,459,517 | 16,269 | 279,400 |
| 0.25 | Q8 part | 10,856 | 1,716 | 839,838 | 8,606 | 44,226 |

Every logical batch has at least one match in each case. Q7 covers 1995–96 ship dates, optionally intersected with supplier IDs from France or Germany. Q8 matches the part IDs of type `ECONOMY ANODIZED STEEL`. Its lineitem scan has no local predicate. A gap of 32 covers about 3% of rows at both scales but requires about five times as many ranges as 256. Test the native cost of skipping between ranges with a bounded, complete part-key set before routing join-derived positions to the decoder.

## Installed wheels

All builds are version 0.100.0 on x86-64 Linux, AMD Ryzen Threadripper 3970X, .NET SDK 11.0.100 and Python 3.12.3. DuckDB 2.0.0 with its packaged TPC-H extension generated the same files in both orders with default seeds, one thread, Snappy and 32,768-row groups. Separate studies overlapped on the shared host. A and AA are separate installations of the same wheel. Z covers the page and width changes. Y adds the text change.

| Name | Revision | Wheel SHA-256 |
| --- | --- | --- |
| A, AA | `aeea12e` | `638fa0643d7c4a5be6d2b80e5e091401e15187a2e36ed6abd7221667e9868606` |
| Z | `8872926` | `21b4f573d42ecf42fbebf9889f21c653723706fba547cdb1b6415a02bd1ae2e3` |
| Y | `9e7f03e` | `9f1852c74a7177b2c44300b3872b598df1ca287312529682b8b3230692b8db9a` |

Compare A with AA for same, samelong, singles, noise10, noise17, noise21 and noise37. Compare A with Z for startup, spill, small and resident. The text9 comparison isolates the text change with Z against Y. All other matrix runs compare A with Y. Each order runs four new sessions. With L the left build and R the right, use L R R L then R L L R. Explicit query lists reverse in the second order. Every session runs one cold action per query, the listed warm calls and separate profiles. All queries compare full typed output to the reference. Warm time averages four per-query session medians per build. MAD averages their within-session median absolute deviations. Each order column compares its two sessions per build. Positive percentages mean more time.

<details>
<summary>Inputs and repetitions</summary>

| Run | CPUs | SF | Queries | Warm | Profiles | Line items | Input bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| same | 8,9,10,11 | 0.1 | 6,7,8,10 | 20 | 4 | 600,572 | 27,782,310 |
| samelong | 16,17,18,19 | 0.1 | 21,9 | 48 | 4 | 600,572 | 30,835,654 |
| noise21 | 0,25,26,27 | 0.1 | 21 | 28 | 4 | 600,572 | 25,911,168 |
| startup | 16,17,18,19 | 0.1 | 21 | 26 | 5 | 600,572 | 25,911,168 |
| repeat21 | 20,21,22,23 | 0.1 | 21 | 28 | 4 | 600,572 | 25,911,168 |
| long21 | 0,25,26,27 | 0.1 | 21 | 52 | 4 | 600,572 | 25,911,168 |
| age | 16,17,18,19 | 0.1 | 21,9 | 48 | 4 | 600,572 | 30,835,654 |
| text9 | 4,5,6,7 | 0.1 | 9 | 48 | 4 | 600,572 | 30,835,654 |
| big | 16,17,18,19 | 0.5 | 9 | 5 | 3 | 2,999,671 | 159,732,133 |
| spill | 20,21,22,23 | 0.5 | 17 | 8 | 3 | 2,999,671 | 109,219,816 |
| small | 20,21,22,23 | 0.25 | 17 | 7 | 3 | 1,499,579 | 53,343,239 |
| resident | 20,21,22,23 | 0.1 | 17 | 18 | 3 | 600,572 | 20,896,440 |
| noise17 | 12,13,14,15 | 0.5 | 17 | 12 | 4 | 2,999,671 | 109,219,816 |
| later17 | 12,13,14,15 | 0.5 | 17 | 12 | 4 | 2,999,671 | 109,219,816 |
| readers | 8,9,10,11 | 0.1 | 6,7,8,10 | 20 | 4 | 600,572 | 27,782,310 |
| wider | 8,9,10,11 | 0.25 | 7,8 | 10 | 3 | 1,499,579 | 70,653,134 |
| noise10 | 8,9,10,11 | 0.1 | 10 | 25 | 5 | 600,572 | 27,066,820 |
| ten | 8,9,10,11 | 0.1 | 10 | 25 | 5 | 600,572 | 27,066,820 |
| full | 12,13,14,15 | 0.1 | 1–22 | 3 | 1 | 600,572 | 32,074,382 |
| serial | 24 | 0.1 | 1–22 | 3 | 1 | 600,572 | 32,074,382 |
| guard | 8,9,10,11 | 0.1 | 2,3,7,13,17,18,22 | 12 | 3 | 600,572 | 32,074,382 |
| noise37 | 16,17,18,19 | 0.1 | 3,7 | 24 | 4 | 600,572 | 27,148,831 |
| repeat37 | 16,17,18,19 | 0.1 | 3,7 | 24 | 4 | 600,572 | 27,148,831 |
| control | 24 | 0.1 | 1,4,5,6,9,16,20 | 12 | 3 | 600,572 | 32,074,382 |
| singles | 24 | 0.1 | 1,4,9,16 | 14 | 3 | 600,572 | 30,835,654 |
| confirm | 24 | 0.1 | 4,16 | 18 | 3 | 600,572 | 30,833,214 |

</details>

Bounded runs use four lanes and readers, 8,192-row batches, 64 MiB of query memory, 32,768 state rows and 1 GiB of spill space. Serial, control, singles and confirm use one lane and reader, 256 MiB and one million state rows with spill disabled. Each worker profile ended with zero live tracked state, spill and queued bytes.

## Timings

| Run | Query | Order 1 | Order 2 | Warm ms | Change | MAD ms | CPU ms | Alloc MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| same | Q6 | +4.6% | +2.8% | 21.49 → 22.28 | +3.7% | 1.21 → 1.25 | 38.9 → 39.5 | 0.28 → 0.28 |
| same | Q7 | -0.3% | +6.1% | 39.45 → 40.60 | +2.9% | 3.32 → 4.21 | 77.0 → 80.3 | 4.90 → 4.91 |
| same | Q8 | +6.0% | +0.4% | 39.65 → 40.95 | +3.3% | 2.17 → 2.05 | 74.3 → 76.1 | 6.58 → 6.58 |
| same | Q10 | -19.3% | +55.7% | 100.75 → 112.75 | +11.9% | 17.13 → 21.74 | 198.0 → 166.0 | 11.23 → 11.23 |
| samelong | Q9 | +13.2% | +3.4% | 173.94 → 187.54 | +7.8% | 21.77 → 25.74 | 214.2 → 216.3 | 15.47 → 15.47 |
| samelong | Q21 | +2.2% | -24.1% | 167.39 → 146.91 | -12.2% | 23.93 → 12.94 | 207.1 → 177.2 | 18.74 → 18.75 |
| noise21 | Q21 | -8.9% | +2.6% | 132.53 → 127.78 | -3.6% | 10.52 → 9.60 | 196.8 → 203.6 | 18.74 → 18.75 |
| startup | Q21 | +13.3% | +3.6% | 120.89 → 130.99 | +8.4% | 8.54 → 9.37 | 202.8 → 203.4 | 18.74 → 18.74 |
| repeat21 | Q21 | +1.7% | +8.2% | 120.13 → 126.10 | +5.0% | 10.06 → 10.46 | 199.9 → 197.9 | 18.73 → 18.73 |
| long21 | Q21 | -7.7% | +1.1% | 129.24 → 124.91 | -3.4% | 12.10 → 10.22 | 173.4 → 186.8 | 18.74 → 18.77 |
| age | Q9 | +1.7% | +6.4% | 139.67 → 145.44 | +4.1% | 12.86 → 16.24 | 170.2 → 166.2 | 15.47 → 15.47 |
| age | Q21 | -5.9% | -1.1% | 133.44 → 128.74 | -3.5% | 10.83 → 8.17 | 181.2 → 181.4 | 18.75 → 18.73 |
| text9 | Q9 | -6.8% | -0.9% | 136.68 → 131.26 | -4.0% | 18.00 → 18.53 | 171.5 → 180.4 | 15.47 → 15.47 |
| big | Q9 | -1.9% | -3.6% | 706.58 → 687.74 | -2.7% | 27.09 → 65.79 | 1080.3 → 1042.7 | 70.26 → 70.27 |
| spill | Q17 | -16.9% | -17.0% | 744.38 → 618.23 | -16.9% | 82.98 → 125.26 | 1056.0 → 1110.9 | 85.26 → 85.44 |
| small | Q17 | -6.2% | -4.6% | 249.66 → 236.12 | -5.4% | 12.60 → 18.35 | 572.3 → 509.2 | 40.19 → 40.25 |
| resident | Q17 | +8.7% | -15.8% | 52.35 → 49.89 | -4.7% | 4.49 → 3.35 | 95.2 → 101.0 | 2.39 → 2.39 |
| noise17 | Q17 | -4.9% | +1.8% | 609.61 → 599.53 | -1.7% | 99.41 → 124.55 | 791.4 → 788.1 | 85.28 → 85.31 |
| later17 | Q17 | -16.3% | -14.4% | 599.03 → 507.10 | -15.3% | 97.45 → 58.17 | 815.0 → 803.1 | 85.31 → 85.44 |
| readers | Q6 | +14.4% | -9.4% | 24.35 → 24.73 | +1.6% | 1.79 → 1.99 | 41.9 → 42.5 | 0.28 → 0.28 |
| readers | Q7 | -2.1% | -6.9% | 46.62 → 44.50 | -4.6% | 3.01 → 3.79 | 75.7 → 79.7 | 4.90 → 4.90 |
| readers | Q8 | +1.0% | -0.2% | 43.78 → 43.95 | +0.4% | 3.10 → 3.23 | 80.6 → 76.3 | 6.58 → 6.58 |
| readers | Q10 | +28.1% | +9.4% | 103.85 → 122.77 | +18.2% | 14.16 → 16.55 | 227.0 → 168.5 | 11.24 → 11.23 |
| wider | Q7 | +3.4% | -10.9% | 92.95 → 89.27 | -4.0% | 5.63 → 6.64 | 175.1 → 193.1 | 11.30 → 11.29 |
| wider | Q8 | -6.2% | -4.3% | 93.38 → 88.44 | -5.3% | 4.18 → 4.73 | 174.2 → 181.3 | 11.52 → 11.52 |
| noise10 | Q10 | +22.4% | -31.9% | 112.58 → 104.12 | -7.5% | 13.61 → 18.30 | 186.1 → 230.7 | 11.23 → 11.23 |
| ten | Q10 | +14.1% | +0.7% | 107.18 → 115.39 | +7.7% | 14.11 → 12.67 | 209.6 → 186.9 | 11.23 → 11.23 |
| guard | Q2 | -5.4% | -1.9% | 74.12 → 71.36 | -3.7% | 9.86 → 9.51 | 76.9 → 80.8 | 15.29 → 15.29 |
| guard | Q3 | +15.6% | +4.6% | 28.99 → 31.99 | +10.4% | 1.98 → 1.49 | 59.9 → 63.0 | 5.43 → 5.43 |
| guard | Q7 | +6.6% | +6.4% | 39.27 → 41.80 | +6.5% | 2.77 → 3.52 | 74.4 → 77.8 | 4.90 → 4.90 |
| guard | Q13 | +20.3% | -13.7% | 76.26 → 78.87 | +3.4% | 9.65 → 7.24 | 111.6 → 115.2 | 26.25 → 26.25 |
| guard | Q17 | -6.5% | +12.6% | 48.20 → 49.41 | +2.5% | 3.30 → 2.41 | 93.8 → 101.8 | 2.38 → 2.39 |
| guard | Q18 | +7.0% | -5.7% | 107.69 → 108.34 | +0.6% | 16.45 → 17.74 | 155.4 → 150.7 | 6.36 → 6.36 |
| guard | Q22 | +15.8% | -6.9% | 40.41 → 41.99 | +3.9% | 4.99 → 7.46 | 49.0 → 66.2 | 7.03 → 7.03 |
| noise37 | Q3 | +7.4% | +2.3% | 31.09 → 32.54 | +4.7% | 1.88 → 2.61 | 59.3 → 62.3 | 5.43 → 5.43 |
| noise37 | Q7 | +9.1% | -0.7% | 37.94 → 39.41 | +3.9% | 3.00 → 3.15 | 71.7 → 75.5 | 4.90 → 4.91 |
| repeat37 | Q3 | +13.0% | +6.5% | 29.27 → 32.19 | +10.0% | 1.98 → 2.66 | 63.7 → 64.6 | 5.44 → 5.43 |
| repeat37 | Q7 | -2.2% | +12.3% | 38.19 → 39.96 | +4.6% | 3.07 → 3.24 | 78.7 → 78.7 | 4.90 → 4.90 |
| control | Q1 | +1.9% | +0.6% | 66.96 → 67.80 | +1.2% | 0.98 → 1.18 | 69.4 → 71.0 | 0.46 → 0.46 |
| control | Q4 | +5.7% | +3.6% | 26.29 → 27.51 | +4.6% | 0.44 → 0.35 | 29.0 → 30.2 | 7.35 → 7.35 |
| control | Q5 | +10.6% | -0.4% | 39.29 → 41.29 | +5.1% | 0.71 → 1.35 | 42.5 → 42.7 | 3.86 → 3.86 |
| control | Q6 | +3.1% | -3.4% | 28.00 → 27.95 | -0.2% | 0.54 → 0.55 | 29.4 → 29.9 | 0.24 → 0.24 |
| control | Q9 | +0.2% | +1.9% | 70.83 → 71.57 | +1.0% | 1.29 → 1.60 | 73.9 → 73.5 | 7.61 → 7.61 |
| control | Q16 | +1.2% | +7.7% | 13.09 → 13.66 | +4.4% | 0.63 → 0.75 | 12.6 → 13.1 | 2.89 → 2.89 |
| control | Q20 | -1.4% | +4.6% | 45.59 → 46.33 | +1.6% | 1.59 → 2.06 | 45.5 → 48.2 | 12.18 → 12.18 |
| singles | Q1 | -2.3% | +0.4% | 64.77 → 64.14 | -1.0% | 0.78 → 0.64 | 66.7 → 66.7 | 0.46 → 0.46 |
| singles | Q4 | -1.5% | +1.1% | 25.75 → 25.70 | -0.2% | 0.31 → 0.39 | 27.4 → 27.5 | 7.35 → 7.35 |
| singles | Q9 | -1.2% | -1.2% | 69.25 → 68.42 | -1.2% | 1.48 → 1.16 | 68.8 → 69.7 | 7.61 → 7.61 |
| singles | Q16 | +6.6% | -1.6% | 12.53 → 12.84 | +2.5% | 0.52 → 0.60 | 11.9 → 12.2 | 2.89 → 2.89 |
| confirm | Q4 | -0.7% | +5.1% | 24.70 → 25.24 | +2.2% | 0.38 → 0.43 | 26.4 → 27.1 | 7.35 → 7.35 |
| confirm | Q16 | +2.8% | +0.9% | 12.06 → 12.28 | +1.9% | 0.48 → 0.54 | 11.9 → 12.1 | 2.89 → 2.89 |

| Run | Query | Calls | Order 1 | Order 2 | Warm ms | Change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| samelong | Q9 | 1–12 | +8.3% | -6.2% | 172.18 → 172.38 | +0.1% |
| samelong | Q9 | 13–24 | -7.0% | -0.0% | 218.03 → 210.63 | -3.4% |
| samelong | Q9 | 25–48 | +13.4% | +6.6% | 163.55 → 179.56 | +9.8% |
| samelong | Q21 | 1–12 | +25.5% | -22.2% | 154.74 → 153.00 | -1.1% |
| samelong | Q21 | 13–24 | +5.4% | -18.2% | 164.25 → 151.09 | -8.0% |
| samelong | Q21 | 25–48 | -4.9% | -32.4% | 180.57 → 144.08 | -20.2% |
| age | Q9 | 1–12 | +6.2% | +3.8% | 130.93 → 137.55 | +5.1% |
| age | Q9 | 13–24 | -6.8% | +9.0% | 150.97 → 152.64 | +1.1% |
| age | Q9 | 25–48 | +0.3% | +7.5% | 136.12 → 141.71 | +4.1% |
| age | Q21 | 1–12 | +13.3% | -11.9% | 131.47 → 130.13 | -1.0% |
| age | Q21 | 13–24 | -18.4% | +1.2% | 143.70 → 130.45 | -9.2% |
| age | Q21 | 25–48 | -6.5% | +0.2% | 131.17 → 126.91 | -3.2% |
| long21 | Q21 | 1–12 | -2.4% | +5.0% | 108.79 → 110.08 | +1.2% |
| long21 | Q21 | 13–24 | -17.0% | -2.4% | 131.48 → 118.61 | -9.8% |
| long21 | Q21 | 25–48 | -5.6% | +1.6% | 134.96 → 132.32 | -1.9% |
| text9 | Q9 | 1–12 | +4.5% | -15.0% | 131.21 → 123.90 | -5.6% |
| text9 | Q9 | 13–24 | -3.1% | -8.3% | 146.53 → 138.07 | -5.8% |
| text9 | Q9 | 25–48 | -10.6% | +12.7% | 135.95 → 136.18 | +0.2% |

**Q17.** At SF 0.25 warm time fell 5.4% and profile CPU fell 11.0%. At SF 0.5 profile CPU rose 5.2% in the shorter comparison and fell 1.5% in the longer one. The corresponding twelve-call identical-wheel orders moved −4.9% and +1.8%. Driver allocation moved little. Check process memory in particular, since the 0.25 and both 0.5 comparisons had higher peak working sets. Resident SF 0.1 stayed spill-free and split by order.

**Q21.** Warm time rose 8.4% in startup and 5.0% in repeat21. In the two isolated comparisons median profile CPU changed +0.3% and −1.0%. The median combined self time of the two distinct counts moved from 43.2 to 44.9 ms and from 44.4 to 43.4 ms. In the 52-call comparison warm time fell 3.4% but profile CPU rose 7.7%. The matching-wheel 28-call orders differed by −8.9% and +2.6%. Check worker lifetime, CPU and queue waits before attributing this to the width scan.

**Q9.** In age the middle 12 calls rose 1.1%. Calls 25–48 rose 4.1% against a same-wheel movement of +9.8%. In the separate prestarted process counters calls 13–24 fell 5.1% and 25–40 rose 3.9%. Runtime sampling in its own sessions showed JIT time falling from 64.88 to 50.49 ms in the middle window and rising from 43.75 to 60.46 ms later. These counters include work across threads. Comparing Z and Y directly in text9 reduced calls 13–24 by 5.8% in two faster orders. Calls 25–48 split by order and moved +0.2% overall. Profile CPU rose 5.2%.

### First pull and conversion

Times in ms. Schema, first pull and Arrow time all start before SQL submission. The worker flushes its schema before returning the first batch. Python conversion follows it. These columns average session medians independently.

<details>
<summary>First pull, Arrow and Python timing by query</summary>

| Run | Query | Schema | Cold pull | Cold total | Warm pull | Warm Arrow | Warm Python |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| same | Q6 | 104.43 → 114.70 | 151.45 → 167.24 | 152.54 → 168.38 | 21.21 → 22.01 | 21.43 → 22.21 | 0.060 → 0.060 |
| same | Q7 | 116.34 → 121.49 | 208.68 → 213.83 | 209.77 → 215.03 | 39.16 → 40.27 | 39.37 → 40.51 | 0.082 → 0.086 |
| same | Q8 | 121.88 → 116.50 | 225.35 → 222.88 | 226.50 → 223.94 | 39.37 → 40.68 | 39.58 → 40.88 | 0.070 → 0.070 |
| same | Q10 | 85.71 → 84.64 | 244.05 → 238.58 | 245.38 → 239.92 | 100.29 → 112.30 | 100.53 → 112.54 | 0.225 → 0.216 |
| samelong | Q9 | 129.01 → 133.47 | 374.48 → 359.22 | 375.59 → 360.37 | 173.14 → 186.75 | 173.40 → 187.00 | 0.516 → 0.535 |
| samelong | Q21 | 105.48 → 98.82 | 379.26 → 753.03 | 380.28 → 759.13 | 167.01 → 146.59 | 167.29 → 146.81 | 0.101 → 0.091 |
| noise21 | Q21 | 81.09 → 87.08 | 323.98 → 316.78 | 324.75 → 317.85 | 132.24 → 127.50 | 132.45 → 127.71 | 0.080 → 0.080 |
| startup | Q21 | 88.86 → 86.75 | 327.21 → 315.31 | 328.18 → 316.40 | 120.57 → 130.69 | 120.79 → 130.90 | 0.088 → 0.096 |
| repeat21 | Q21 | 89.69 → 84.29 | 312.93 → 318.92 | 313.79 → 319.94 | 119.81 → 125.80 | 120.04 → 126.01 | 0.086 → 0.087 |
| long21 | Q21 | 76.01 → 76.02 | 282.11 → 316.96 | 282.89 → 318.10 | 128.96 → 124.65 | 129.16 → 124.84 | 0.079 → 0.078 |
| age | Q9 | 95.78 → 98.49 | 279.13 → 275.46 | 280.43 → 276.54 | 138.99 → 144.79 | 139.21 → 145.00 | 0.494 → 0.475 |
| age | Q21 | 85.81 → 84.19 | 321.26 → 321.88 | 322.27 → 322.78 | 133.13 → 128.39 | 133.35 → 128.63 | 0.097 → 0.098 |
| text9 | Q9 | 93.73 → 87.82 | 261.02 → 254.00 | 262.09 → 255.14 | 135.96 → 130.57 | 136.17 → 130.78 | 0.529 → 0.536 |
| big | Q9 | 93.86 → 98.87 | 729.95 → 825.89 | 731.14 → 827.08 | 705.96 → 687.06 | 706.17 → 687.30 | 0.506 → 0.400 |
| spill | Q17 | 121.50 → 121.07 | 658.65 → 620.27 | 659.82 → 621.47 | 744.09 → 617.94 | 744.31 → 618.16 | 0.068 → 0.064 |
| small | Q17 | 120.24 → 118.11 | 402.97 → 382.23 | 404.09 → 383.45 | 249.31 → 235.77 | 249.59 → 236.05 | 0.066 → 0.062 |
| resident | Q17 | 111.98 → 112.28 | 211.52 → 205.66 | 213.06 → 206.96 | 52.04 → 49.61 | 52.27 → 49.82 | 0.068 → 0.065 |
| noise17 | Q17 | 104.61 → 103.82 | 570.97 → 591.20 | 571.96 → 592.26 | 609.34 → 599.23 | 609.54 → 599.46 | 0.061 → 0.062 |
| later17 | Q17 | 111.18 → 112.58 | 613.38 → 578.51 | 614.52 → 579.69 | 598.75 → 506.83 | 598.96 → 507.04 | 0.062 → 0.065 |
| readers | Q6 | 116.79 → 114.36 | 166.99 → 165.32 | 168.30 → 166.46 | 24.07 → 24.39 | 24.28 → 24.66 | 0.065 → 0.065 |
| readers | Q7 | 124.68 → 124.65 | 223.75 → 226.66 | 224.97 → 227.54 | 46.29 → 44.18 | 46.52 → 44.41 | 0.092 → 0.086 |
| readers | Q8 | 129.73 → 124.45 | 247.44 → 239.67 | 248.62 → 240.78 | 43.48 → 43.65 | 43.70 → 43.87 | 0.076 → 0.074 |
| readers | Q10 | 94.54 → 87.78 | 258.55 → 247.64 | 259.73 → 249.06 | 103.38 → 122.33 | 103.66 → 122.57 | 0.182 → 0.195 |
| wider | Q7 | 125.94 → 125.15 | 277.09 → 272.35 | 278.28 → 273.45 | 92.63 → 88.93 | 92.86 → 89.17 | 0.097 → 0.093 |
| wider | Q8 | 122.96 → 123.81 | 286.28 → 276.37 | 287.17 → 277.70 | 93.08 → 88.11 | 93.31 → 88.36 | 0.077 → 0.077 |
| noise10 | Q10 | 86.36 → 86.95 | 247.14 → 250.43 | 248.59 → 251.82 | 112.12 → 103.69 | 112.37 → 103.92 | 0.222 → 0.219 |
| ten | Q10 | 87.42 → 88.93 | 251.44 → 262.87 | 252.88 → 264.29 | 106.72 → 114.94 | 106.98 → 115.20 | 0.225 → 0.219 |
| guard | Q2 | 81.10 → 79.65 | 224.14 → 219.81 | 225.75 → 221.33 | 73.64 → 70.88 | 73.88 → 71.11 | 0.270 → 0.281 |
| guard | Q3 | 89.04 → 89.41 | 195.83 → 206.07 | 197.07 → 207.29 | 28.63 → 31.65 | 28.86 → 31.86 | 0.118 → 0.121 |
| guard | Q7 | 112.28 → 121.07 | 204.83 → 214.50 | 206.04 → 215.86 | 38.94 → 41.48 | 39.18 → 41.71 | 0.081 → 0.081 |
| guard | Q13 | 71.53 → 75.45 | 190.96 → 195.29 | 192.09 → 196.26 | 75.95 → 78.53 | 76.18 → 78.78 | 0.083 → 0.080 |
| guard | Q17 | 107.52 → 108.46 | 190.63 → 200.61 | 191.82 → 201.61 | 47.93 → 49.12 | 48.14 → 49.35 | 0.061 → 0.063 |
| guard | Q18 | 76.63 → 76.82 | 251.20 → 251.14 | 252.36 → 252.24 | 107.30 → 107.96 | 107.55 → 108.20 | 0.147 → 0.131 |
| guard | Q22 | 127.43 → 121.80 | 190.99 → 189.31 | 192.18 → 190.45 | 40.07 → 41.65 | 40.32 → 41.89 | 0.099 → 0.099 |
| noise37 | Q3 | 84.97 → 84.76 | 191.75 → 196.18 | 193.08 → 197.47 | 30.74 → 32.22 | 30.97 → 32.42 | 0.115 → 0.116 |
| noise37 | Q7 | 115.73 → 117.78 | 207.69 → 205.40 | 208.95 → 206.65 | 37.64 → 39.10 | 37.85 → 39.32 | 0.081 → 0.087 |
| repeat37 | Q3 | 86.00 → 85.99 | 189.99 → 190.89 | 191.23 → 192.23 | 28.96 → 31.87 | 29.16 → 32.08 | 0.109 → 0.117 |
| repeat37 | Q7 | 112.44 → 114.49 | 204.83 → 202.68 | 205.92 → 204.01 | 37.90 → 39.67 | 38.11 → 39.87 | 0.080 → 0.081 |
| control | Q1 | 94.31 → 88.91 | 215.36 → 218.46 | 215.87 → 219.21 | 66.63 → 67.46 | 66.83 → 67.67 | 0.134 → 0.132 |
| control | Q4 | 117.71 → 121.30 | 182.47 → 189.70 | 183.44 → 190.74 | 26.08 → 27.29 | 26.24 → 27.45 | 0.050 → 0.057 |
| control | Q5 | 89.63 → 104.13 | 201.30 → 215.49 | 201.47 → 216.32 | 39.04 → 41.03 | 39.22 → 41.22 | 0.073 → 0.077 |
| control | Q6 | 121.71 → 125.74 | 166.80 → 169.67 | 167.88 → 170.73 | 27.75 → 27.74 | 27.93 → 27.89 | 0.062 → 0.062 |
| control | Q9 | 115.01 → 106.11 | 270.33 → 257.58 | 271.35 → 258.24 | 70.32 → 71.00 | 70.48 → 71.21 | 0.364 → 0.364 |
| control | Q16 | 111.43 → 116.45 | 180.33 → 186.56 | 182.09 → 188.39 | 11.82 → 12.37 | 11.96 → 12.54 | 1.117 → 1.115 |
| control | Q20 | 115.97 → 118.67 | 213.29 → 212.49 | 214.09 → 213.08 | 45.36 → 46.08 | 45.53 → 46.27 | 0.054 → 0.055 |
| singles | Q1 | 85.57 → 84.66 | 197.94 → 199.19 | 198.23 → 199.88 | 64.47 → 63.84 | 64.65 → 64.02 | 0.121 → 0.118 |
| singles | Q4 | 116.35 → 114.41 | 180.86 → 180.66 | 181.83 → 181.26 | 25.55 → 25.50 | 25.70 → 25.65 | 0.048 → 0.050 |
| singles | Q9 | 98.50 → 106.17 | 241.18 → 243.30 | 241.83 → 244.27 | 68.71 → 67.91 | 68.88 → 68.07 | 0.365 → 0.347 |
| singles | Q16 | 113.93 → 112.57 | 178.54 → 179.73 | 180.42 → 181.55 | 11.34 → 11.65 | 11.46 → 11.80 | 1.059 → 1.074 |
| confirm | Q4 | 113.09 → 131.70 | 176.56 → 201.99 | 177.34 → 203.03 | 24.55 → 25.06 | 24.67 → 25.20 | 0.032 → 0.041 |
| confirm | Q16 | 109.26 → 105.98 | 171.62 → 171.76 | 173.51 → 173.28 | 10.94 → 11.16 | 11.05 → 11.28 | 0.955 → 0.965 |

</details>

### Allocation and resource peaks

CPU, whole-worker allocation, compilation and GC are medians of the separate profiles. Driver allocation sums operator self allocation on the driver thread. Decode time sums across readers and can exceed elapsed time. Wait is driver time. All times are ms. Queue, worker working set, tracked state and spill figures are maxima. Tree is the largest sampled child process tree for either order including generation. RSS is separate from query accounting.

<details>
<summary>Driver, GC, JIT and reader profiles</summary>

| Run | Query | Driver MiB | GC 0, 1, 2 | Pause ms | JIT ms | Decode ms | Wait ms | Queue MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| same | Q6 | 0.10 → 0.09 | 2.5/2.5/2.5 | 3.2 → 3.4 | 0.0 → 0.0 | 22.1 → 23.7 | 6.3 → 5.3 | 3.25 → 3.25 |
| same | Q7 | 4.66 → 4.66 | 5/5/5 | 7.4 → 7.8 | 0.0 → 0.0 | 40.7 → 40.4 | 6.7 → 7.1 | 3.25 → 3.25 |
| same | Q8 | 6.33 → 6.33 | 4/4/4 → 5/5/5 | 7.2 → 7.5 | 0.0 → 0.0 | 50.1 → 51.0 | 13.8 → 16.6 | 1.75 → 1.75 |
| same | Q10 | 10.98 → 10.98 | 7/7/7 | 18.1 → 16.0 | 0.0 → 0.0 | 78.7 → 77.1 | 5.4 → 4.8 | 1.41 → 1.41 |
| samelong | Q9 | 15.16 → 15.16 | 10.5/10.5/10 → 8/7.5/7.5 | 19.7 → 20.1 | 1.9 → 0.3 | 76.4 → 83.0 | 19.2 → 10.0 | 2.25 → 2.25 |
| samelong | Q21 | 18.24 → 18.24 | 10.5/10/9.5 → 11/10/9 | 11.1 → 9.8 | 0.3 → 0.0 | 47.4 → 43.2 | 20.9 → 16.2 | 0.75 → 0.75 |
| noise21 | Q21 | 18.23 → 18.23 | 11/10/10 | 10.3 → 10.4 | 0.1 → 0.3 | 45.9 → 44.3 | 13.3 → 15.8 | 0.75 → 0.75 |
| startup | Q21 | 18.23 → 18.23 | 11/10/10 → 10/10/10 | 10.9 → 13.3 | 0.2 → 0.4 | 44.4 → 47.0 | 12.3 → 13.5 | 0.75 → 0.75 |
| repeat21 | Q21 | 18.23 → 18.23 | 10.5/10/10 → 11/10/10 | 12.0 → 12.5 | 0.1 → 0.4 | 53.5 → 46.1 | 9.9 → 11.7 | 0.75 → 0.75 |
| long21 | Q21 | 18.24 → 18.24 | 10/9.5/9 → 12/10/10 | 10.1 → 8.9 | 0.0 → 0.0 | 49.1 → 43.3 | 17.2 → 12.4 | 0.75 → 0.75 |
| age | Q9 | 15.16 → 15.16 | 8.5/7.5/7.5 → 9/8.5/8.5 | 14.7 → 15.9 | 0.1 → 0.0 | 62.7 → 59.7 | 13.0 → 10.3 | 2.25 → 2.25 |
| age | Q21 | 18.23 → 18.23 | 11/10/9.5 → 11/10/10 | 9.9 → 12.8 | 0.2 → 0.0 | 44.9 → 46.5 | 12.0 → 13.6 | 0.75 → 0.75 |
| text9 | Q9 | 15.16 → 15.16 | 7/7/7 → 7.5/7/7 | 14.6 → 15.1 | 0.0 → 0.0 | 72.0 → 69.1 | 9.9 → 8.6 | 2.25 → 2.25 |
| big | Q9 | 68.44 → 68.43 | 48.5/42/41.5 → 46/40/39 | 44.2 → 43.4 | 213.2 → 166.6 | 271.1 → 277.1 | 41.3 → 38.3 | 2.25 → 2.25 |
| spill | Q17 | 83.27 → 83.18 | 40/35.5/35 → 46/40.5/40.5 | 28.4 → 28.4 | 267.6 → 262.6 | 224.2 → 223.7 | 75.2 → 64.3 | 1.25 → 1.25 |
| small | Q17 | 38.91 → 38.72 | 24/22.5/22 → 24.5/23/22 | 18.5 → 18.9 | 103.2 → 57.3 | 115.5 → 116.3 | 36.0 → 23.4 | 1.25 → 1.25 |
| resident | Q17 | 2.13 → 2.13 | 7.5/7.5/7.5 | 9.4 → 9.8 | 0.0 → 0.0 | 46.2 → 48.1 | 15.3 → 15.9 | 1.25 → 1.25 |
| noise17 | Q17 | 83.24 → 83.23 | 40.5/36.5/35.5 → 40.5/35.5/35.5 | 22.5 → 22.9 | 173.0 → 175.7 | 218.3 → 218.8 | 81.9 → 84.2 | 1.25 → 1.25 |
| later17 | Q17 | 83.23 → 83.40 | 41/37.5/36 → 40/36/35 | 24.3 → 23.6 | 192.7 → 180.3 | 209.2 → 202.3 | 84.8 → 74.4 | 1.25 → 1.25 |
| readers | Q6 | 0.10 → 0.10 | 5.5/5.5/5.5 | 4.2 → 4.5 | 0.0 → 0.0 | 24.2 → 23.6 | 9.0 → 8.8 | 3.25 → 3.25 |
| readers | Q7 | 4.66 → 4.66 | 4/4/4 → 5/5/5 | 7.6 → 8.5 | 0.0 → 0.0 | 40.2 → 38.3 | 11.5 → 10.9 | 3.25 → 3.25 |
| readers | Q8 | 6.33 → 6.33 | 4.5/4.5/4.5 → 4/4/4 | 8.6 → 7.9 | 0.0 → 0.0 | 50.8 → 48.1 | 17.7 → 16.4 | 1.75 → 1.75 |
| readers | Q10 | 10.98 → 10.98 | 7/7/7 | 17.8 → 16.2 | 0.4 → 0.0 | 74.2 → 65.4 | 5.5 → 5.4 | 1.41 → 1.41 |
| wider | Q7 | 10.68 → 10.67 | 13.5/13.5/13.5 → 12.5/12.5/12.5 | 19.8 → 18.8 | 0.0 → 0.0 | 92.8 → 98.0 | 25.4 → 11.7 | 1.62 → 1.62 |
| wider | Q8 | 10.87 → 10.88 | 10/10/10 → 8.5/8.5/8.5 | 18.0 → 17.9 | 0.0 → 0.0 | 120.1 → 121.6 | 39.6 → 40.5 | 1.75 → 1.75 |
| noise10 | Q10 | 10.98 → 10.98 | 7/7/7 | 16.7 → 18.4 | 0.0 → 0.4 | 75.0 → 79.1 | 4.2 → 4.9 | 1.41 → 1.41 |
| ten | Q10 | 10.98 → 10.98 | 7/7/7 | 17.6 → 17.8 | 0.2 → 0.3 | 82.6 → 78.6 | 5.8 → 6.4 | 1.41 → 1.41 |
| guard | Q2 | 15.25 → 15.25 | 1/0/0 | 5.8 → 5.6 | 0.0 → 0.0 | 8.2 → 7.7 | 3.1 → 2.9 | 0.75 → 0.75 |
| guard | Q3 | 5.20 → 5.20 | 3.5/3.5/3.5 → 4/4/4 | 6.6 → 6.6 | 0.0 → 0.0 | 37.4 → 35.3 | 12.0 → 10.8 | 2.75 → 2.75 |
| guard | Q7 | 4.66 → 4.66 | 4/4/4 | 7.7 → 7.9 | 0.0 → 0.0 | 41.9 → 41.3 | 10.4 → 9.4 | 3.25 → 3.25 |
| guard | Q13 | 26.20 → 26.20 | 5/5/4 → 5.5/5/4 | 10.3 → 10.5 | 0.0 → 0.0 | 30.5 → 30.7 | 7.6 → 9.2 | 2.14 → 2.14 |
| guard | Q17 | 2.13 → 2.13 | 7/7/7 → 8/8/8 | 7.8 → 9.9 | 0.0 → 0.0 | 49.8 → 52.8 | 11.6 → 11.5 | 1.25 → 1.25 |
| guard | Q18 | 6.08 → 6.08 | 9/9/9 | 15.8 → 14.3 | 0.0 → 0.0 | 53.0 → 51.2 | 6.5 → 5.9 | 1.12 → 1.12 |
| guard | Q22 | 7.00 → 7.00 | 2/1/1 | 3.1 → 3.6 | 1.4 → 1.8 | 8.8 → 9.4 | 0.9 → 0.9 | 0.25 → 0.25 |
| noise37 | Q3 | 5.20 → 5.20 | 4/4/4 | 6.3 → 6.0 | 0.0 → 0.0 | 38.3 → 37.0 | 8.2 → 8.6 | 2.75 → 2.75 |
| noise37 | Q7 | 4.66 → 4.66 | 4/4/4 → 5/5/5 | 7.1 → 8.1 | 0.0 → 0.0 | 41.1 → 41.0 | 6.6 → 10.2 | 3.25 → 3.25 |
| repeat37 | Q3 | 5.20 → 5.20 | 5/5/5 → 4/4/4 | 6.7 → 6.6 | 0.0 → 0.0 | 37.0 → 40.9 | 7.7 → 7.6 | 2.75 → 2.75 |
| repeat37 | Q7 | 4.66 → 4.66 | 4/4/4 → 4.5/4.5/4.5 | 7.8 → 7.9 | 0.0 → 0.0 | 41.4 → 43.9 | 7.1 → 7.8 | 3.25 → 3.25 |
| control | Q1 | 0.44 → 0.44 | 11/11/11 | 7.2 → 8.6 | 0.0 → 0.0 | 40.7 → 42.2 | 0.0 → 0.0 | 0.00 → 0.00 |
| control | Q4 | 7.35 → 7.35 | 3/3/3 | 3.2 → 3.6 | 0.0 → 0.0 | 15.7 → 15.8 | 0.0 → 0.0 | 0.00 → 0.00 |
| control | Q5 | 3.84 → 3.84 | 7/7/7 | 7.5 → 7.5 | 0.0 → 0.0 | 28.4 → 28.8 | 0.0 → 0.0 | 0.00 → 0.00 |
| control | Q6 | 0.22 → 0.22 | 6/6/6 → 6.5/6.5/6.5 | 4.3 → 4.2 | 0.0 → 0.0 | 16.7 → 16.6 | 0.0 → 0.0 | 0.00 → 0.00 |
| control | Q9 | 7.60 → 7.60 | 3/2.5/2 → 3/2/2 | 3.7 → 3.7 | 0.0 → 0.0 | 34.3 → 35.0 | 0.0 → 0.0 | 0.00 → 0.00 |
| control | Q16 | 2.89 → 2.89 | 0/0/0 | 0.0 → 0.0 | 0.0 → 0.0 | 2.2 → 2.9 | 0.0 → 0.0 | 0.00 → 0.00 |
| control | Q20 | 12.17 → 12.17 | 3/2.5/2.5 → 3/2/2 | 2.5 → 3.4 | 0.0 → 0.0 | 18.3 → 19.4 | 0.0 → 0.0 | 0.00 → 0.00 |
| singles | Q1 | 0.44 → 0.44 | 11/11/11 | 7.0 → 6.8 | 0.0 → 0.0 | 39.8 → 39.7 | 0.0 → 0.0 | 0.00 → 0.00 |
| singles | Q4 | 7.35 → 7.35 | 3/3/3 | 3.2 → 2.9 | 0.0 → 0.0 | 15.4 → 15.2 | 0.0 → 0.0 | 0.00 → 0.00 |
| singles | Q9 | 7.60 → 7.60 | 3/3/2 → 3/2.5/2 | 3.5 → 3.1 | 0.0 → 0.0 | 33.2 → 33.7 | 0.0 → 0.0 | 0.00 → 0.00 |
| singles | Q16 | 2.89 → 2.89 | 0/0/0 | 0.0 → 0.0 | 0.0 → 0.0 | 2.2 → 2.2 | 0.0 → 0.0 | 0.00 → 0.00 |
| confirm | Q4 | 7.35 → 7.35 | 3/3/3 | 2.6 → 2.7 | 0.0 → 0.0 | 14.5 → 14.8 | 0.0 → 0.0 | 0.00 → 0.00 |
| confirm | Q16 | 2.89 → 2.89 | 1/1/1 | 1.6 → 1.6 | 0.0 → 0.0 | 3.8 → 3.7 | 0.0 → 0.0 | 0.00 → 0.00 |

</details>

<details>
<summary>Peak memory and spill by query</summary>

| Run | Query | Tree MiB | Worker MiB | State MiB | Runs | Peak spill bytes | Written bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| same | Q6 | 631 | 195.3 → 197.5 | 0.03 → 0.03 | 0 | 0 | 0 |
| same | Q7 | 631 | 241.3 → 245.1 | 2.18 → 2.18 | 0 | 0 | 0 |
| same | Q8 | 631 | 241.7 → 240.7 | 3.34 → 3.34 | 0 | 0 | 0 |
| same | Q10 | 631 | 296.6 → 299.6 | 8.45 → 8.45 | 0 | 0 | 0 |
| samelong | Q9 | 616 | 321.8 → 302.7 | 3.45 → 3.45 | 16 | 5,171,232 | 5,171,232 |
| samelong | Q21 | 616 | 246.5 → 251.9 | 3.07 → 3.07 | 52 | 3,721,504 | 10,029,544 |
| noise21 | Q21 | 631 | 256.7 → 256.3 | 3.07 → 3.07 | 52 | 3,721,504 | 10,029,544 |
| startup | Q21 | 630 | 244.3 → 235.5 | 3.07 → 3.07 | 52 | 3,721,504 | 10,029,544 |
| repeat21 | Q21 | 632 | 231.1 → 245.8 | 3.07 → 3.07 | 52 | 3,721,504 | 10,029,544 |
| long21 | Q21 | 624 | 251.8 → 247.1 | 3.07 → 3.07 | 52 | 3,721,504 | 10,029,544 |
| age | Q9 | 624 | 347.1 → 308.1 | 3.45 → 3.45 | 16 | 5,171,232 | 5,171,232 |
| age | Q21 | 624 | 233.2 → 246.6 | 3.07 → 3.07 | 52 | 3,721,504 | 10,029,544 |
| text9 | Q9 | 612 | 321.8 → 316.2 | 3.45 → 3.45 | 16 | 5,171,232 | 5,171,232 |
| big | Q9 | 872 | 343.9 → 347.4 | 7.60 → 7.60 | 48 | 25,816,000 | 25,816,000 |
| spill | Q17 | 876 | 260.3 → 270.6 | 4.90 → 4.90 | 115 | 8,170,488 | 34,026,272 |
| small | Q17 | 770 | 247.2 → 261.7 | 4.89 → 4.89 | 37 | 3,700,680 | 9,879,792 |
| resident | Q17 | 634 | 216.6 → 221.0 | 0.88 → 0.88 | 0 | 0 | 0 |
| noise17 | Q17 | 870 | 271.4 → 275.1 | 4.90 → 4.90 | 115 | 8,170,488 | 34,026,272 |
| later17 | Q17 | 875 | 273.2 → 285.5 | 4.90 → 4.90 | 115 | 8,170,488 | 34,026,272 |
| readers | Q6 | 623 | 193.0 → 203.8 | 0.03 → 0.03 | 0 | 0 | 0 |
| readers | Q7 | 623 | 256.0 → 251.3 | 2.18 → 2.18 | 0 | 0 | 0 |
| readers | Q8 | 623 | 242.0 → 245.3 | 3.34 → 3.34 | 0 | 0 | 0 |
| readers | Q10 | 623 | 302.0 → 319.5 | 8.45 → 8.45 | 0 | 0 | 0 |
| wider | Q7 | 768 | 251.0 → 245.4 | 5.12 → 5.12 | 0 | 0 | 0 |
| wider | Q8 | 768 | 277.7 → 292.1 | 6.33 → 6.33 | 0 | 0 | 0 |
| noise10 | Q10 | 621 | 312.3 → 306.7 | 8.45 → 8.45 | 0 | 0 | 0 |
| ten | Q10 | 637 | 303.3 → 314.0 | 8.45 → 8.45 | 0 | 0 | 0 |
| guard | Q2 | 630 | 209.9 → 216.7 | 7.13 → 7.13 | 0 | 0 | 0 |
| guard | Q3 | 630 | 232.1 → 228.3 | 3.22 → 3.22 | 0 | 0 | 0 |
| guard | Q7 | 630 | 221.4 → 216.6 | 2.18 → 2.18 | 0 | 0 | 0 |
| guard | Q13 | 630 | 245.7 → 235.3 | 7.52 → 7.52 | 16 | 2,509,856 | 2,509,856 |
| guard | Q17 | 630 | 211.8 → 212.9 | 0.88 → 0.88 | 0 | 0 | 0 |
| guard | Q18 | 630 | 240.9 → 224.7 | 4.26 → 4.26 | 1 | 3,566,024 | 3,566,024 |
| guard | Q22 | 630 | 192.8 → 190.7 | 0.91 → 0.91 | 0 | 0 | 0 |
| noise37 | Q3 | 636 | 248.0 → 242.1 | 3.22 → 3.22 | 0 | 0 | 0 |
| noise37 | Q7 | 636 | 245.8 → 244.5 | 2.18 → 2.18 | 0 | 0 | 0 |
| repeat37 | Q3 | 620 | 233.2 → 244.3 | 3.22 → 3.22 | 0 | 0 | 0 |
| repeat37 | Q7 | 620 | 249.7 → 242.2 | 2.18 → 2.18 | 0 | 0 | 0 |
| control | Q1 | 619 | 125.5 → 125.3 | 0.04 → 0.04 | 0 | 0 | 0 |
| control | Q4 | 619 | 119.8 → 117.7 | 1.23 → 1.23 | 0 | 0 | 0 |
| control | Q5 | 619 | 140.3 → 148.6 | 1.39 → 1.39 | 0 | 0 | 0 |
| control | Q6 | 619 | 126.6 → 126.3 | 0.03 → 0.03 | 0 | 0 | 0 |
| control | Q9 | 619 | 167.9 → 151.6 | 38.10 → 38.10 | 0 | 0 | 0 |
| control | Q16 | 619 | 125.4 → 129.3 | 1.16 → 1.16 | 0 | 0 | 0 |
| control | Q20 | 619 | 138.0 → 139.6 | 26.64 → 26.64 | 0 | 0 | 0 |
| singles | Q1 | 613 | 125.7 → 125.5 | 0.04 → 0.04 | 0 | 0 | 0 |
| singles | Q4 | 613 | 116.9 → 115.5 | 1.23 → 1.23 | 0 | 0 | 0 |
| singles | Q9 | 613 | 152.3 → 163.8 | 38.10 → 38.10 | 0 | 0 | 0 |
| singles | Q16 | 613 | 123.3 → 131.6 | 1.16 → 1.16 | 0 | 0 | 0 |
| confirm | Q4 | 636 | 118.9 → 117.1 | 1.23 → 1.23 | 0 | 0 | 0 |
| confirm | Q16 | 636 | 142.4 → 142.4 | 1.16 → 1.16 | 0 | 0 | 0 |

</details>

## Worker sessions

Fresh includes launch in the first action. Prestarted includes a separate startup parse before that action. Runtime sampling adds another control with per-action JIT and GC deltas. The observation at first pull is inside the action timer. CPU uses process counters with 10 ms resolution. RSS is post-action residency in MiB. Times are ms. Q21 uses two sessions of each mode per leg, Q9 one. Each value averages per-session medians over the indicated window. All sessions checked output and left no spill files.

In the prestarted Q21 sessions, launch plus first parse averaged 46.23 → 46.90 ms for Z and 43.41 → 44.76 ms for Y. Repeat parse averaged 1.47 → 1.90 ms and 1.56 → 1.51 ms. The corresponding Q9 means were 47.21 → 49.41 ms and 1.68 → 1.40 ms. The startup measurement includes initialization and parsing together.

### Q21 with Z

| Query | Mode | Calls | Order 1 | Order 2 | Total ms | Change | Pull ms | CPU ms | RSS MiB | JIT ms | Pause ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q21 | fresh | First | -2.6% | +3.7% | 316.06 → 317.49 | +0.5% | 312.75 → 314.09 | 343.8 → 350.0 | 140.6 → 142.8 | — | — |
| Q21 | fresh | 1–8 | +6.0% | -8.8% | 122.14 → 120.24 | -1.6% | 118.97 → 117.22 | 168.1 → 167.5 | 176.1 → 181.9 | — | — |
| Q21 | prestarted | First | +2.6% | +6.0% | 265.51 → 277.01 | +4.3% | 260.82 → 273.61 | 306.2 → 298.8 | 143.0 → 140.5 | — | — |
| Q21 | prestarted | 1–8 | -2.7% | +3.5% | 117.49 → 117.85 | +0.3% | 114.39 → 114.77 | 171.2 → 164.4 | 179.9 → 180.3 | — | — |
| Q21 | prestarted_runtime | First | -7.8% | +11.8% | 271.95 → 276.48 | +1.7% | 267.68 → 273.08 | 307.5 → 305.0 | 144.9 → 146.1 | 67.87 → 68.29 | 16.38 → 15.52 |
| Q21 | prestarted_runtime | 1–8 | -1.1% | -0.3% | 120.90 → 120.04 | -0.7% | 117.22 → 116.72 | 168.8 → 170.6 | 187.0 → 187.1 | 2.39 → 6.98 | 14.33 → 13.86 |

### Q21 with Y

| Query | Mode | Calls | Order 1 | Order 2 | Total ms | Change | Pull ms | CPU ms | RSS MiB | JIT ms | Pause ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q21 | fresh | First | +1.1% | +0.7% | 308.86 → 311.77 | +0.9% | 305.33 → 308.01 | 342.5 → 345.0 | 142.6 → 138.5 | — | — |
| Q21 | fresh | 1–5 | -1.5% | -5.9% | 119.48 → 115.04 | -3.7% | 116.31 → 111.75 | 168.8 → 166.2 | 171.7 → 169.6 | — | — |
| Q21 | prestarted | First | -1.4% | +3.0% | 259.87 → 261.96 | +0.8% | 256.78 → 258.35 | 291.2 → 300.0 | 142.2 → 142.8 | — | — |
| Q21 | prestarted | 1–5 | +7.5% | +13.4% | 111.94 → 123.57 | +10.4% | 109.03 → 119.95 | 157.5 → 178.8 | 168.4 → 171.4 | — | — |
| Q21 | prestarted_runtime | First | -1.5% | +4.2% | 261.50 → 264.87 | +1.3% | 257.74 → 261.20 | 297.5 → 307.5 | 146.5 → 146.4 | 67.36 → 66.57 | 14.46 → 16.07 |
| Q21 | prestarted_runtime | 1–5 | -0.9% | +8.1% | 114.13 → 118.08 | +3.5% | 110.73 → 114.57 | 162.5 → 171.2 | 179.4 → 175.1 | 3.85 → 2.57 | 13.27 → 15.08 |

### Q9 with Y

| Query | Mode | Calls | Order 1 | Order 2 | Total ms | Change | Pull ms | CPU ms | RSS MiB | JIT ms | Pause ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q9 | fresh | First | -5.6% | +15.1% | 297.63 → 310.10 | +4.2% | 294.54 → 306.24 | 320.0 → 335.0 | 167.8 → 169.8 | — | — |
| Q9 | fresh | 1–12 | -3.0% | +2.7% | 136.44 → 136.25 | -0.1% | 132.78 → 132.93 | 195.0 → 196.2 | 227.7 → 224.9 | — | — |
| Q9 | fresh | 13–24 | -16.5% | +13.1% | 160.57 → 155.59 | -3.1% | 156.62 → 151.27 | 252.5 → 250.0 | 267.0 → 276.9 | — | — |
| Q9 | fresh | 25–40 | -4.7% | +10.9% | 140.70 → 144.03 | +2.4% | 137.23 → 140.14 | 218.8 → 213.8 | 285.9 → 299.9 | — | — |
| Q9 | prestarted | First | -5.2% | +2.3% | 241.80 → 238.33 | -1.4% | 238.98 → 234.58 | 280.0 → 275.0 | 169.8 → 171.2 | — | — |
| Q9 | prestarted | 1–12 | -15.2% | +1.4% | 150.08 → 139.01 | -7.4% | 146.38 → 135.45 | 205.0 → 202.5 | 230.1 → 229.0 | — | — |
| Q9 | prestarted | 13–24 | -3.9% | -6.4% | 164.66 → 156.21 | -5.1% | 160.50 → 152.48 | 255.0 → 243.8 | 267.8 → 271.7 | — | — |
| Q9 | prestarted | 25–40 | +14.6% | -5.0% | 138.00 → 143.41 | +3.9% | 134.37 → 139.59 | 218.8 → 215.0 | 289.1 → 300.8 | — | — |
| Q9 | prestarted_runtime | First | -11.7% | +2.6% | 260.49 → 248.24 | -4.7% | 256.78 → 244.30 | 302.5 → 285.0 | 176.5 → 170.7 | 53.45 → 52.94 | 16.77 → 16.05 |
| Q9 | prestarted_runtime | 1–12 | +5.3% | -9.4% | 143.51 → 140.49 | -2.1% | 139.72 → 136.81 | 208.8 → 198.8 | 235.3 → 236.2 | 27.38 → 21.91 | 16.32 → 16.05 |
| Q9 | prestarted_runtime | 13–24 | -4.5% | -18.5% | 169.59 → 149.73 | -11.7% | 164.97 → 145.38 | 270.0 → 227.5 | 271.9 → 269.4 | 64.88 → 50.49 | 16.58 → 15.92 |
| Q9 | prestarted_runtime | 25–40 | -5.9% | +16.6% | 141.06 → 147.56 | +4.6% | 137.42 → 142.64 | 217.5 → 233.8 | 293.0 → 295.2 | 43.75 → 60.46 | 15.88 → 15.52 |

## All 22 queries

Short checks of A against Y at SF 0.1. Sums add warm medians across different queries and are sensitive to outliers. Neither sum estimates production throughput.

| Q | Bounded ms | Change | Order 1 | Order 2 | Serial ms | Change | Order 1 | Order 2 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 47.38 → 46.48 | -1.9% | +5.4% | -8.2% | 69.25 → 70.48 | +1.8% | +0.6% | +3.1% |
| 2 | 51.67 → 60.89 | +17.8% | +18.7% | +17.0% | 23.05 → 21.19 | -8.1% | -8.0% | -8.1% |
| 3 | 32.62 → 37.12 | +13.8% | +8.4% | +19.1% | 45.86 → 45.36 | -1.1% | +3.4% | -4.9% |
| 4 | 24.45 → 24.50 | +0.2% | -2.8% | +3.1% | 28.43 → 29.91 | +5.2% | +1.5% | +8.9% |
| 5 | 46.37 → 45.15 | -2.6% | -4.6% | -0.6% | 41.33 → 48.08 | +16.3% | +26.4% | +6.7% |
| 6 | 24.22 → 25.40 | +4.9% | +26.7% | -13.2% | 29.84 → 31.05 | +4.0% | +3.0% | +5.1% |
| 7 | 38.94 → 42.81 | +9.9% | +12.6% | +7.1% | 53.97 → 50.03 | -7.3% | -3.7% | -10.4% |
| 8 | 45.63 → 42.76 | -6.3% | +3.8% | -14.5% | 67.14 → 61.62 | -8.2% | -4.8% | -11.2% |
| 9 | 118.65 → 113.11 | -4.7% | -1.1% | -7.9% | 79.16 → 86.17 | +8.9% | +8.1% | +9.6% |
| 10 | 74.19 → 72.88 | -1.8% | -4.4% | +1.0% | 73.14 → 73.77 | +0.9% | +6.3% | -4.1% |
| 11 | 37.72 → 40.45 | +7.2% | +19.4% | -5.1% | 32.34 → 33.92 | +4.9% | -10.3% | +20.9% |
| 12 | 41.68 → 37.39 | -10.3% | -3.2% | -16.5% | 51.64 → 54.71 | +5.9% | -2.9% | +14.3% |
| 13 | 67.09 → 75.94 | +13.2% | +14.5% | +11.9% | 66.63 → 50.83 | -23.7% | -23.4% | -24.0% |
| 14 | 47.01 → 42.15 | -10.3% | -12.8% | -7.7% | 43.87 → 43.79 | -0.2% | -4.2% | +4.9% |
| 15 | 22.74 → 24.11 | +6.0% | -0.0% | +12.6% | 27.81 → 27.97 | +0.6% | +1.9% | -0.9% |
| 16 | 55.36 → 52.96 | -4.3% | -8.4% | +0.3% | 16.34 → 17.05 | +4.3% | +6.9% | +2.1% |
| 17 | 49.80 → 51.71 | +3.8% | +1.2% | +6.4% | 68.01 → 58.76 | -13.6% | -25.8% | +2.8% |
| 18 | 104.63 → 122.59 | +17.2% | +10.5% | +24.0% | 54.33 → 54.39 | +0.1% | -9.1% | +9.1% |
| 19 | 54.79 → 56.92 | +3.9% | -1.4% | +8.6% | 73.50 → 77.26 | +5.1% | +16.5% | -5.2% |
| 20 | 48.60 → 48.62 | +0.0% | -13.7% | +16.5% | 49.08 → 56.84 | +15.8% | +13.9% | +18.0% |
| 21 | 115.68 → 113.35 | -2.0% | +6.4% | -9.2% | 73.60 → 77.91 | +5.9% | +21.3% | -8.9% |
| 22 | 40.08 → 43.82 | +9.3% | +11.8% | +6.6% | 39.57 → 37.73 | -4.6% | -4.1% | -5.2% |
| Sum | 1189.30 → 1221.12 | +2.7% |  |  | 1107.88 → 1108.81 | +0.1% |  |  |

The 12-warm bounded repeat reversed Q2. Q13, Q17, Q18 and Q22 split by order. Q3 and Q7 rose 10.4% and 6.5%, so they received an additional 24-call comparison alongside identical-wheel controls. Q7 split. Q3 remained 10.0% slower, up 13.0% and 6.5% against identical-wheel changes of +7.4% and +2.3%. Q3 used zero spill runs. Median decoder time rose 36.97 → 40.91 ms in that repeat but fell in both earlier comparisons. Reader wait fell in all three. Prioritize a dedicated Q3 comparison of decoder scheduling and CPU before drawing a causal conclusion.

Q10 rose 18.2% in readers and 7.7% in ten. In the isolated 25-call run the four session medians were 105.0, 117.0, 86.7 and 120.0 ms against 110.0, 143.4, 105.1 and 103.1 ms. The same-wheel orders moved +22.4% and −31.9%. All had zero spill runs. The changed writers were inactive. Profile CPU fell 10.8% in ten. Recheck on a quiet host.

The serial repeat left Q1 at +1.2%, Q4 at +4.6%, Q9 at +1.0% and Q16 at +4.4%, all slower in both orders. Q5, Q6 and Q20 split by order. At 18 warm calls Q4 split and Q16 was still 1.9% slower, about 0.22 ms. Keep Q16 on the control list. No serial session used the changed spill writers.

## Reproduction

Follow the [RAM-backed workflow](ram-backed-analytical-checks.md#reproduce-safely-on-linux) with a private executable tmpfs and its offline `run_checked` wrapper. Monitor available RAM and both filesystems every 250 ms, reserving 60 GiB of RAM and 32 GiB on each filesystem. Restore with `dotnet restore RePark.slnx --locked-mode`, build with `python scripts/build_wheel.py --no-isolation`, install each wheel separately and set the interpreter variables above. Set `DOTNET_PROCESSOR_COUNT=4` for benchmark workers. Use offline dependency caches.

```bash
study() {
    local name=$1 left=$2 right=$3 sf=$4 warm=$5 profiles=$6 mode=$7 query=$8 reverse=$9
    local -a options=(--mode serial) selection=()
    if [[ $mode == bounded ]]; then options=(--mode parallel-spill --spill bounded); fi
    for suffix in '' r; do
        if [[ $query != all ]]; then selection=(--queries "$query"); fi
        run_checked "$name$suffix" python3 -m tools.benchmarks.run_tpch_matrix \
            --baseline "$left" --candidate "$right" --cpus "${cpus[@]}" \
            --scale-factor "$sf" --runs 1 --warm-repeats "$warm" --profile-repeats "$profiles" \
            --schema-timings --output-dir "$scratch/$name$suffix" "${options[@]}" "${selection[@]}"
        left=$3
        right=$2
        query=$reverse
    done
}
cpus=(8 9 10 11); study same "$A" "$AA" 0.1 20 4 bounded 6,7,8,10 10,8,7,6
cpus=(16 17 18 19); study samelong "$A" "$AA" 0.1 48 4 bounded 21,9 9,21
cpus=(0 25 26 27); study noise21 "$A" "$AA" 0.1 28 4 bounded 21 21
cpus=(16 17 18 19); study startup "$A" "$Z" 0.1 26 5 bounded 21 21
cpus=(20 21 22 23); study repeat21 "$A" "$Y" 0.1 28 4 bounded 21 21
cpus=(0 25 26 27); study long21 "$A" "$Y" 0.1 52 4 bounded 21 21
cpus=(16 17 18 19); study age "$A" "$Y" 0.1 48 4 bounded 21,9 9,21
cpus=(4 5 6 7); study text9 "$Z" "$Y" 0.1 48 4 bounded 9 9
cpus=(16 17 18 19); study big "$A" "$Y" 0.5 5 3 bounded 9 9
cpus=(20 21 22 23); study spill "$A" "$Z" 0.5 8 3 bounded 17 17
cpus=(20 21 22 23); study small "$A" "$Z" 0.25 7 3 bounded 17 17
cpus=(20 21 22 23); study resident "$A" "$Z" 0.1 18 3 bounded 17 17
cpus=(12 13 14 15); study noise17 "$A" "$AA" 0.5 12 4 bounded 17 17
cpus=(12 13 14 15); study later17 "$A" "$Y" 0.5 12 4 bounded 17 17
cpus=(8 9 10 11); study readers "$A" "$Y" 0.1 20 4 bounded 6,7,8,10 10,8,7,6
cpus=(8 9 10 11); study wider "$A" "$Y" 0.25 10 3 bounded 7,8 8,7
cpus=(8 9 10 11); study noise10 "$A" "$AA" 0.1 25 5 bounded 10 10
cpus=(8 9 10 11); study ten "$A" "$Y" 0.1 25 5 bounded 10 10
cpus=(12 13 14 15); study full "$A" "$Y" 0.1 3 1 bounded all all
cpus=(24); study serial "$A" "$Y" 0.1 3 1 serial all all
cpus=(8 9 10 11); study guard "$A" "$Y" 0.1 12 3 bounded 2,3,7,13,17,18,22 22,18,17,13,7,3,2
cpus=(16 17 18 19); study noise37 "$A" "$AA" 0.1 24 4 bounded 3,7 7,3
cpus=(16 17 18 19); study repeat37 "$A" "$Y" 0.1 24 4 bounded 3,7 7,3
cpus=(24); study control "$A" "$Y" 0.1 12 3 serial 1,4,5,6,9,16,20 20,16,9,6,5,4,1
cpus=(24); study singles "$A" "$AA" 0.1 14 3 serial 1,4,9,16 16,9,4,1
cpus=(24); study confirm "$A" "$Y" 0.1 18 3 serial 4,16 16,4
```

Use the same build order for action counters.

```bash
limits=(--batch-size 8192 --max-memory-bytes 67108864 --max-state-rows 32768
        --max-spill-bytes 1073741824 --execution-parallelism 4)
actions() {
    local label=$1 target=$2 q=$3 runs=$4 warm=$5 leg=0 name py
    for py in "$A" "$target" "$target" "$A" "$target" "$A" "$A" "$target"; do
        leg=$((leg+1))
        name="$label-$leg"
        run_checked "$name" taskset -c "$cores" "$py" -m tools.benchmarks.tpch_cold_actions \
            --query "$q" --scale-factor .1 --runs "$runs" --warm-repeats "$warm" "${limits[@]}" \
            --parquet-parallelism 4 --worker-totals --worker-residency --worker-runtime-deltas \
            --thread-scheduler --output "$scratch/$name.json"
    done
}
cores=8-11; actions worker21 "$Z" 21 2 8
cores=20-23; actions worker21y "$Y" 21 2 5
cores=28-31; actions worker9 "$Y" 9 1 40
```

## Verification

All 208 matrix legs passed with 760 first actions, 9,232 warm actions and 1,800 profiles. The action counters ran in separate sessions. Minimum available RAM was 84.7 GiB. Minimum free space was 57.5 GiB on tmpfs and 98.8 GiB on the checkout volume. The highest sampled child process tree across these supervised jobs was 3.4 GiB. These are per-job samples on a shared host.

The Release suite passed 3,068 engine, 1,343 Iceberg and 13 technical analysis tests. The installed Y wheel passed the native Iceberg smoke test and 2,784 Python tests with three workers. The [sum/count tests](../../tests/RePark.Tests/DecimalSumCountSpillTests.cs) cover 255 and 256 counts across runs, unequal key and sum validity and both output orders. The [pair tests](../../tests/RePark.Tests/ClusteredPairSpillTests.cs) inject signed outliers after 1,024 entries, including distinct values that would coincide after truncation. The [join tests](../../tests/RePark.Tests/BufferedInnerJoinTests.cs) exercise sliced probes with embedded NULs, four-byte code points, exactly 32 bytes, nulls and the oversized fallback. All data tests ran offline with temporary files. These tests do not measure real device latency or recovery after power loss.
