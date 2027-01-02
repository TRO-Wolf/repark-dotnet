# Filtering count keys and buffering Arrow join partitions

Keep both changes for lower managed allocation on bounded SF 0.1. Worker allocation fell **7.0% on Q21** and **2.1% on Q9** when each change was tested separately. Both reductions repeated in both execution orders and with two clients. The costs include a second lookup for surviving count keys and up to 1.3125 MiB of extra idle buffers per process.

**Latency remains open.** In the short 22-query comparison the sum of warm times rose 2.1% serial and 5.1% bounded. The longer runs below show why a small improvement inside the reader cannot establish a faster query. Keep the current worker, memory and spill settings.

## Q21 and Q9 in isolation

The experiment asked whether the engine could avoid building Arrow rows that a join would discard and reuse space already charged to the partition reader. The acceptance checks were lower worker allocation beyond unchanged-wheel variation in both orders, matching answers and schemas, and no increase in tracked state or spill. Compare each step to its immediate predecessor. A is the opening engine, B adds the count filter and C adds the reader.

| Query and comparison | Warm ms | Change by order | Unchanged wheel by order | Worker CPU ms | Allocated MiB | Peak tracked MiB | Peak worker RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Q21 with Q9, Q3 and Q17, A/B | 78.81 / 85.16 | +3.9% / +12.3% | -2.9% / +0.7% | 142.93 / 154.46 | 17.02 / 15.82 | 2.69 / 2.69 | 208 / 224 |
| Q21 alone, A/B | 87.19 / 84.35 | -4.5% / -2.0% | -0.1% / +9.2% | 163.76 / 155.50 | 17.02 / 15.82 | 2.69 / 2.69 | 220 / 236 |
| Q9 alone, B/C | 113.50 / 118.10 | -13.3% / +24.4% | -9.2% / +1.7% | 205.95 / 211.04 | 12.01 / 11.75 | 3.45 / 3.45 | 291 / 288 |

Unchanged-wheel allocation moved by less than 0.1% on these isolated comparisons. Q21 alone had two median Gen 2 collections per profile on both sides and 5.65 / 4.62 ms of GC pauses. Q9 had 9 / 7.5 collections and 17.35 / 17.89 ms of pauses. Allocation is a per-action worker GC counter. RSS includes the rest of the worker and can rise even when allocation falls.

### Count groups

The [integer reducer](../../src/RePark/Operators/Distinct/DistinctCount.Integer.cs) finishes all pairs for a key and applies the count condition first. Only a join that has all left keys and must drain the right side can supply the extra membership test. The join checks every emitted key again. This preserves duplicate left rows, null behavior and full consumption. The count and probe rejection counters measure disjoint groups.

At SF 0.1, 125,260 of 287,574 groups failed the count condition. The probe rejected 154,039 of the remaining 162,314. The two operators emitted 7,810 and 465 keys, down from 128,605 and 33,709. All 47 answer rows matched. Both wheels wrote 8,338,304 bytes in 20 runs. At SF 0.25 the probe rejected zero of 719,005 groups. The A/B comparison allocated 57.01 MiB on both wheels and warm time changed by +9.0% / -7.4%.

### Arrow partitions

The [partition reader](../../docs/join-planning.md#reading-bounded-arrow-partitions) can now rent 192, 320, 384 or 448 KiB when a power-of-two buffer would waste space. A whole file plus the reader allowance must fit the existing frame reservation. Only consumers that copy keys and output values can borrow this memory. Each intermediate size retains at most one cleared array. Larger runs still stream.

A separate trace of the Release CLI timed reader open and each successful read up to yield, excluding consumer work and the final EOF check. These are medians of five per-query sums. The trace used separate unbundled builds on different CPU sets. Use the counts to confirm the path, and the installed-wheel comparisons to judge performance.

| Q9 scale | Build batches and rental, A → C | Probe partition bytes | Probe batches and path, A → C | Probe read ms, A / C |
| --- | --- | --- | --- | --- |
| 0.1 | 64, 256 KiB on both | 412,568–425,032 | 70, streaming → 448 KiB | 5.65 / 3.01 |
| 0.5 | 312, 512 → 384 KiB | 678,376–714,312 | 336, streaming on both | 19.81 / 19.54 |

The eight smaller probe frames allowed 481,792–482,176 bytes apiece. A 512 KiB rental would have exceeded every reservation. The SF 0.1 query wrote 5,171,232 bytes in 16 runs on both engines.

### Two clients

Two clients ran Q21 and Q9 together on separate core sets. Each comparison includes eight sessions per side. Q21 allocation fell from 17.02 to 15.89 MiB and Q9 from 12.02 to 11.76 MiB. Q21 warm time changed by -9.3% / +14.4% and Q9 by -8.7% / -8.2%. The Q9 unchanged-wheel comparison also improved by 6.5% / 10.3%. The supervisor sampled a 1,237 MiB peak for the whole comparison process tree, versus 1,235 MiB for the control.

## Through 96 warm Q9 actions

Each worker ran one first action and 96 warm actions. The two modes, eight legs and two comparisons verified 3,104 results of 175 rows each. Window values are means of four session medians per side, in ms. For totals, sum each session’s 96 warm actions before averaging across sessions. Process CPU has 10 ms resolution. Runnable wait was unavailable.

| Worker and warm calls | Elapsed A / C | Change by order | Unchanged by order | CPU A / C | CPU change by order | Unchanged CPU by order |
| --- | --- | --- | --- | --- | --- | --- |
| Fresh 1–24 | 115.43 / 116.40 | +4.8% / -3.4% | +3.0% / +8.5% | 182.50 / 183.75 | +2.6% / -1.4% | +4.5% / +4.5% |
| Fresh 25–48 | 117.33 / 100.60 | -9.4% / -18.6% | +1.8% / +2.8% | 197.50 / 167.50 | -11.7% / -18.5% | -4.8% / +2.4% |
| Fresh 49–96 | 80.42 / 81.14 | -1.5% / +3.4% | -2.0% / -1.5% | 147.50 / 141.25 | -1.8% / -6.6% | 0.0% / 0.0% |
| Fresh total, s | 9.72 / 9.29 | -2.5% / -6.6% | +1.8% / +4.2% | 16.86 / 16.17 | -3.0% / -5.1% | +0.7% / +1.7% |
| Prestarted 1–24 | 118.06 / 116.38 | +8.6% / -10.2% | +15.6% / -5.9% | 193.75 / 182.50 | 0.0% / -11.1% | +21.4% / -6.2% |
| Prestarted 25–48 | 105.33 / 115.58 | +16.6% / +2.9% | -14.0% / -9.5% | 176.25 / 177.50 | +1.4% / 0.0% | -13.9% / -8.5% |
| Prestarted 49–96 | 85.31 / 78.28 | -9.0% / -7.4% | +1.0% / +2.9% | 143.75 / 148.75 | -1.7% / +8.8% | 0.0% / +1.9% |
| Prestarted total, s | 9.59 / 9.54 | +3.2% / -4.0% | -1.8% / -5.3% | 16.40 / 16.59 | +2.3% / 0.0% | -1.1% / -3.5% |

Fresh workers used less total CPU in both orders. Prestarted workers lost time on calls 25–48, then finished calls 49–96 sooner with mixed CPU. Peak RSS was 340 / 322 MiB fresh and 343 / 323 MiB prestarted.

The middle-window loss on prestarted workers occurred **after the schema arrived and before the first batch**. That interval rose from 89.21 to 100.78 ms (+21.2% / +4.8%). Schema time fell from 10.93 to 10.47 ms, Python conversion from 0.48 to 0.45 ms and included observation time from 3.91 to 3.65 ms. On fresh workers the same interval fell from 101.72 to 85.75 ms. Separate join output materialization, compilation and scheduling on prestarted workers before attributing the difference to replay.

## First execution

At SF 0.1 each comparison used 12 new workers per side per mode. Timings below are means in ms. Schema time starts at action entry. The next column covers the interval after schema delivery until the first pull finishes. Warm values average each worker's median of four more calls.

| Query and worker | First action | Change by order | Unchanged by order | Schema | Schema to first pull | Warm |
| --- | --- | --- | --- | --- | --- | --- |
| Q21 fresh A/B | 254.23 / 254.57 | -0.5% / +0.8% | +1.0% / -2.3% | 72.39 / 72.44 | 180.88 / 181.16 | 77.50 / 79.03 |
| Q21 prestarted A/B | 217.74 / 218.09 | +3.7% / -3.3% | -2.8% / -3.6% | 32.68 / 32.87 | 184.43 / 184.59 | 78.24 / 79.90 |
| Q21 fresh A/C | 265.72 / 263.11 | -2.5% / +0.6% | +1.0% / -2.3% | 74.86 / 74.51 | 189.83 / 187.56 | 81.77 / 82.96 |
| Q21 prestarted A/C | 222.15 / 225.03 | +0.1% / +2.5% | -2.8% / -3.6% | 34.32 / 33.63 | 187.16 / 190.80 | 79.27 / 81.27 |
| Q3 serial fresh A/C | 214.95 / 212.79 | -2.5% / +0.5% | -0.1% / +0.6% | 91.13 / 92.12 | 122.31 / 119.19 | 42.52 / 42.54 |
| Q3 serial prestarted A/C | 169.45 / 171.02 | -0.4% / +2.3% | +1.9% / -0.7% | 43.54 / 42.97 | 124.84 / 126.90 | 42.61 / 42.48 |

Separately, five first-action profiles per engine gave the following median operator self costs. These profiles time work on the driving thread. Their allocation counters exclude background jobs.

- Q21's two count operators fell from 3,180 and 595 KiB to 2,216 and 329 KiB. Their self times rose from 35.2 and 13.5 ms to 38.8 and 15.1 ms. The join chain took 52.3 ms on both engines. Measure the membership checks and pair reduction separately before adding another filter.
- Q3's 324,322-row scan took 29.6 / 30.4 ms and allocated 12,971 KiB on both engines. The resident join chain took 23.8 / 24.1 ms. Check which payload columns the scan materializes before the join discards rows.

## All 22 queries

All answers and schemas matched on the two SF 0.1 matrices. Each query contributed one first action, three warm calls and a separate profile per leg. The table sums per-query means for timings and per-query profile medians for CPU, GC, allocation and spill writes. First pull includes schema time. Python is the conversion portion of the first action. Memory figures in the last column are maxima.

| Mode | First ms | First pull ms | Python ms | Warm ms | CPU ms | GC pause ms | Allocated MiB | Peak tracked / worker RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Serial A | 4,505.97 | 4,485.71 | 5.65 | 956.86 | 953.74 | 64.17 | 186.19 | 58.46 / 172.06 |
| Serial C | 4,489.82 | 4,469.84 | 5.62 | 976.71 | 971.21 | 66.64 | 186.18 | 58.46 / 169.38 |
| Bounded A | 4,558.87 | 4,529.51 | 6.27 | 1,133.24 | 1,883.08 | 139.47 | 152.81 | 8.45 / 230.38 |
| Bounded C | 4,560.73 | 4,530.90 | 6.24 | 1,190.89 | 1,896.89 | 139.18 | 150.26 | 8.45 / 229.07 |

Both bounded suites peaked at 3.25 MiB queued and 4.93 MiB live spill. They wrote 20,470,104 bytes in 56 runs each. Serial had no spill. Peak sampled comparison process trees were 642 MiB serial and 633 MiB bounded.

### Repeating individual losses

Repeat every query that lost warm time in both orders of the short comparison. Each repeat used eight warm calls and two profiles per leg. MAD is the mean within-session median absolute deviation. Percentages give the two orders separately. The unchanged column repeats the comparison with a second installation of A.

| Mode | Query | Warm ms A / C | MAD ms | Change by order | Unchanged by order | CPU ms A / C | Allocation MiB A / C |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Serial | 1 | 62.90 / 63.00 | 0.45 / 0.54 | -0.2% / +0.6% | +0.5% / -0.5% | 65.73 / 65.77 | 0.46 / 0.46 |
| Serial | 3 | 37.68 / 37.15 | 0.88 / 0.70 | -1.1% / -1.7% | -3.5% / -2.0% | 39.94 / 40.27 | 15.15 / 15.15 |
| Serial | 4 | 24.95 / 25.14 | 0.44 / 0.56 | +0.5% / +1.0% | -1.8% / +1.0% | 26.79 / 26.82 | 7.35 / 7.35 |
| Serial | 5 | 36.88 / 36.75 | 0.80 / 0.69 | -1.9% / +1.3% | -1.2% / +2.1% | 38.85 / 38.98 | 3.58 / 3.58 |
| Serial | 6 | 25.26 / 25.30 | 0.72 / 0.71 | +1.0% / -0.7% | +2.2% / -1.3% | 26.53 / 26.90 | 0.24 / 0.24 |
| Serial | 8 | 52.96 / 52.75 | 0.53 / 0.36 | -0.6% / -0.1% | +1.4% / -0.3% | 55.34 / 56.71 | 5.38 / 5.39 |
| Serial | 9 | 64.96 / 65.89 | 1.05 / 1.31 | +0.5% / +2.4% | +2.2% / -0.2% | 66.69 / 66.18 | 7.62 / 7.61 |
| Serial | 10 | 56.90 / 57.50 | 0.72 / 0.95 | +1.7% / +0.4% | +8.9% / +1.6% | 60.49 / 60.39 | 12.89 / 12.89 |
| Serial | 11 | 24.43 / 24.29 | 1.23 / 1.05 | -0.7% / -0.4% | +6.5% / +4.2% | 21.93 / 21.09 | 3.70 / 3.70 |
| Serial | 15 | 22.53 / 22.78 | 0.70 / 0.74 | +3.9% / -1.7% | +1.8% / +8.5% | 24.46 / 24.21 | 2.81 / 2.80 |
| Serial | 16 | 11.99 / 12.36 | 0.67 / 0.91 | +3.3% / +2.7% | -2.1% / +6.4% | 12.10 / 12.36 | 2.89 / 2.89 |
| Serial | 18 | 43.47 / 45.66 | 2.61 / 2.89 | +4.5% / +5.6% | -3.3% / -0.9% | 44.74 / 45.71 | 22.95 / 22.95 |
| Bounded | 1 | 55.53 / 52.79 | 4.06 / 3.19 | -5.7% / -4.2% | +31.6% / -10.3% | 133.34 / 119.80 | 0.53 / 0.54 |
| Bounded | 9 | 116.13 / 101.28 | 14.09 / 5.27 | -28.7% / +4.5% | -2.4% / -25.8% | 203.94 / 190.76 | 12.02 / 11.76 |
| Bounded | 14 | 45.34 / 40.29 | 6.50 / 2.50 | -12.1% / -10.3% | +19.5% / +15.0% | 59.32 / 47.39 | 3.56 / 3.56 |
| Bounded | 18 | 137.57 / 136.63 | 27.80 / 19.69 | +5.7% / -6.8% | -8.4% / +32.8% | 199.39 / 210.13 | 6.38 / 6.37 |
| Bounded | 19 | 55.06 / 56.53 | 2.79 / 5.53 | +5.9% / -0.3% | +12.8% / +8.2% | 115.94 / 111.25 | 2.59 / 2.59 |
| Bounded | 20 | 38.47 / 39.86 | 1.17 / 2.41 | +2.7% / +4.6% | +7.6% / -9.8% | 80.70 / 80.91 | 9.14 / 9.14 |
| Bounded | 21 | 89.13 / 79.19 | 8.84 / 4.08 | -7.6% / -14.6% | -0.1% / -3.6% | 159.78 / 154.03 | 17.02 / 15.88 |

Serial Q18 was the only repeat whose increase exceeded the absolute control change in each order. On its own with other jobs idle, Q18 took 43.62 / 42.56 ms over 16 warm calls. The two orders split (+2.1% / -6.7%, controls +1.1% / -1.6%). Allocation held at 22.95 MiB. The Q3 loss reversed within control variation. Bounded Q21's longer repeat improved beyond both controls, opposite the initial comparison. Its allocation reduction held in both.

## Larger inputs and spill

The first SF 0.5 comparison ran alongside other jobs on disjoint cores. Both Q9 and Q17 slowed beyond the unchanged-wheel shifts in each order. The final rows repeat on the same cores with other benchmark jobs idle.

| Query and scale | Warm ms A / C | Change by order | Unchanged by order | CPU ms A / C | Allocated MiB A / C | Peak worker RSS MiB A / C | Spill bytes and runs on both |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Q21 SF 0.25 | 308.59 / 292.72 | +0.5% / -10.3% | Unmeasured | 524.19 / 512.86 | 57.30 / 56.81 | 213 / 208 | 25,806,688 in 56 |
| Q17 SF 0.25 | 216.68 / 212.55 | -1.8% / -2.0% | Unmeasured | 410.04 / 420.75 | 40.28 / 40.25 | 223 / 246 | 9,879,792 in 37 |
| Q9 SF 0.5 | 583.20 / 606.57 | +3.2% / +4.8% | -0.8% / +2.2% | 1,140.04 / 1,041.16 | 55.82 / 55.71 | 328 / 315 | 25,816,000 in 48 |
| Q17 SF 0.5 | 459.37 / 468.30 | +2.3% / +1.6% | +1.7% / +0.9% | 914.97 / 1,023.93 | 85.56 / 85.87 | 245 / 227 | 34,026,272 in 115 |
| Q9 SF 0.5 isolated | 502.06 / 541.33 | +2.6% / +13.7% | +4.1% / -7.5% | 995.37 / 956.35 | 55.77 / 55.61 | 313 / 320 | 25,816,000 in 48 |
| Q17 SF 0.5 isolated | 446.49 / 447.20 | -1.4% / +1.7% | -0.1% / -1.2% | 1,326.40 / 1,128.62 | 85.55 / 85.54 | 232 / 243 | 34,026,272 in 115 |

Q17 wrote identical spill volumes at both larger scales and had no spill at SF 0.1. The two-order slowdown did not repeat in isolation. Q9 was still slower in both orders, though only the second exceeded control variation. Mean within-session MAD rose from 20.15 to 36.82 ms. Warm first pull rose from 501.49 to 540.58 ms while Python conversion took 0.43 / 0.50 ms. The separate profiles showed lower CPU and a shorter join chain, so they do not explain this loss.

A separate SF 0.5 comparison changed only the reader (B/C). Q9 warm time was 556.60 / 522.58 ms. The orders split (+1.5% / -13.4%, controls -11.0% / -1.7%). CPU rose from 906.09 to 976.52 ms (+9.9% / +4.7%, controls +11.9% / -8.7%). Allocation was 55.94 / 55.74 MiB and peak worker RSS was 348 / 324 MiB. This check cannot attribute the larger query's slowdown to the reader. Keep the 512 KiB cap and investigate the first pull over more sustained actions.

## Verification and reproduction

Use the [RAM-backed setup](ram-backed-analytical-checks.md#reproduce-safely-on-linux) and [offline wrapper](overnight-reader-widths.md#reproduce). Set the supervisor floors to 60 GiB of available RAM and 32 GiB free per volume at 250 ms intervals. All runs used disposable generated data and loopback isolation. The Linux x86-64 Release wheels used SDK 11.0.100, locked dependencies, Python 3.12, PyArrow 26.0.1 and DuckDB 2.0.0 with the matching generator. The [input identities](strided-replay-and-first-pull.md#verification-and-reproduction) match the previous study. SF 0.1, 0.25 and 0.5 had 600,572, 1,499,579 and 2,999,671 line items. No hosted benchmarks ran.

| Installed wheel | Engine revision | SHA-256 |
| --- | --- | --- |
| A | `a7ff2ca` | `f6e766dbf98f53fe2442729c656ecb517dee824cf711109693d823cc3650b199` |
| B | `c09b83e` | `c4cca00b2f9919c2917a0facfdc386f34bb2ae75f8f9daa80a75df499caee501` |
| C | `be2e977` | `650bf09e87970aa46a08c32536cd5f131586a2fb19b0da48aee7a024d7eccfed` |

For each pair X/Y use X Y Y X, then Y X X Y by swapping the interpreters. Reverse explicit query lists in the second order. Keep the default order for all 22. For controls replace Y with a second installation of X. Use a unique output path per matrix. Compare corresponding candidate and baseline means in each order. Negative percentages mean a reduction. The controls estimate variation on the shared host. Independent jobs overlapped on disjoint CPU sets except in the final isolated repeats.

Each query ran once cold per leg. Warm ms averages per-session medians. CPU, GC, allocation and spill counters are pooled medians from separate profiles. Check generated input hashes, reference results, SQL and output schemas, and verify zero remaining tracked bytes in profiles.

```bash
run_checked "$tag" python3 -m tools.benchmarks.run_tpch_matrix \
  --baseline "$A" --candidate "$B" --cpus 20 21 22 23 --scale-factor 0.1 \
  --duckdb-threads 1 --runs 1 --warm-repeats 10 --profile-repeats 3 \
  --schema-timings --output-dir "$scratch/$tag" --mode parallel-spill \
  --spill bounded --queries 21,9,3,17
```

Use `--mode serial` without a spill override for one lane and reader, 256 MiB of memory and one million state rows. Bounded uses four lanes and readers, 64 MiB of memory, 32,768 state rows and 1 GiB of spill. Both use 8,192-row batches. Use `--clients 2` with both CPU sets for the concurrent comparison.

| Pair | Queries | Scale | CPUs | Warm / profiles | Control |
| --- | --- | --- | --- | --- | --- |
| A/B | 21,9,3,17 | 0.1 | 20–23 | 10 / 3 | Yes |
| A/B | 21 | 0.1 | 24–27 | 20 / 3 | Yes |
| B/C | 9 | 0.1 | 12–15 | 16 / 3 | Yes |
| A/C | 21,9 | 0.1 | 8–11 and 24–27 | 8 / 2 | Yes |
| A/B | 21,17 | 0.25 | 20–23 | 5 / 2 | No |
| A/C | 21,17 | 0.25 | 16–19 | 4 / 2 | No |
| A/C | 9,17 | 0.5 | 16–19 | 3 / 2 and isolated 5 / 2 | Yes |
| B/C | 9 | 0.5 | 16–19 | Isolated 6 / 2 | Yes |
| A/C | All 22 | 0.1 | 14 serial, 20–23 bounded | 3 / 1 | No |
| A/C | 1,3,4,5,6,8,9,10,11,15,16,18 | 0.1 | 14 serial | 8 / 2 | Yes |
| A/C | 1,9,14,18,19,20,21 | 0.1 | 20–23 | 8 / 2 | Yes |
| A/C | 18 | 0.1 | 14 serial | Isolated 16 / 3 | Yes |

Use the same eight-leg order for the worker measurements and the A/A controls. Run Q9 with A/C. For Q21 use A/B and A/C on CPUs 8–11 with `--runs 3 --warm-repeats 4` and omit `--thread-scheduler`. For Q3 use A/C and the Q21 command on CPU 7 with serial limits and `--no-spill`. For separate first-execution profiles register the same generated Parquet tables and call `session.sql(workload.sql).profile()` once per new session.

```bash
limits=(--batch-size 8192 --max-memory-bytes 67108864 --max-state-rows 32768
        --max-spill-bytes 1073741824 --execution-parallelism 4 --parquet-parallelism 4)
run_checked "$tag" taskset -c 28-31 "$py" -m tools.benchmarks.tpch_cold_actions \
  --query 9 --scale-factor 0.1 --runs 1 --warm-repeats 96 "${limits[@]}" \
  --worker-totals --worker-residency --schema-timings --thread-scheduler \
  --output "$scratch/$tag.json"
```

Release verification passed 4,503 .NET tests and 2,789 Python tests against the installed wheel. The new cases cover count filtering on both key positions, nulls, duplicate probes, the left prefix limits, reader ownership, clearing and a reservation one byte too small.

Local native Iceberg checks passed [append replay](../../scripts/iceberg/qualify_write_replay.py) in both directions across the two builds with 25,003 rows on partitioned and unpartitioned tables, four [reservation recovery cases](../../scripts/iceberg/qualify_merge_reservation.py) and [MERGE interruption](../../scripts/iceberg/qualify_merge_recovery.py) during spill, during Parquet staging and after a lost publication response. Both builds use version 0.100.0. Live catalogs and multi-host recovery remain unverified.
