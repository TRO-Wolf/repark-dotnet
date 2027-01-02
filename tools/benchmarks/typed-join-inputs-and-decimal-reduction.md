# Typed join inputs and decimal reduction

On 31 December 2026 we compared installed Release wheels built from `3d2f5f6` (A) and `76cb4aa` (Z). The goal was to remove repeated key access and output mapping in Q21 and Q7, then investigate the Q1 and Q4 regressions. We looked for lower warm cost in both orders beyond the variation in unchanged wheels, or a repeatable reduction in operator work or allocation with identical results and resource limits.

- **Q1 benefited most.** Optimizing the fused decimal loop on first use saved 16.08 ms per warm action in the 48-call bounded comparison and 7.07 ms in the serial comparison. The effect depended on worker age. The isolated change added 4.51 ms to the median first action on fresh workers.
- **Q4 used less managed memory.** Bounded worker allocation fell from 6.64 to 1.06 MiB per profile. Q4 was 12.2% faster in the combined 48-call comparison. The [isolated change](#q4-existence-probe) only established the allocation saving.
- **Q7 and Q21 still need end-to-end work.** The [join checks](#join-operator-checks) improved in both orders. Warm query results changed direction by order. Q21 still consumed more CPU during calls 49–72.
- **Suite totals were mixed.** The sum of warm medians fell 2.7% in serial and 0.3% with bounded spill. The bounded cold sum grew 0.6%. The [22-query results](#all-22-queries) include individual losses. This shared-host study does not establish a release speedup.

## Focused comparisons

Use the [same generated query workload](tpch.md) at SF 0.1. Eight Snappy Parquet files totaling 32,074,382 bytes included 600,572 line items and 150,000 orders. Row groups held up to 32,768 rows and batches up to 8,192. The Linux x64 host used an AMD Ryzen Threadripper 3970X. Runs used CPU affinity. Independent jobs overlapped on separate CPU sets, sharing memory and caches.

- Bounded runs used four cores, four execution lanes and four Parquet readers, 64 MiB tracked memory, 32,768 state rows and 1 GiB spill. Serial runs used one core, lane and reader, 256 MiB tracked memory, 1,000,000 state rows and no spill.
- Each forward run used A Z Z A and each reverse run Z A A Z. Read pairs as baseline → candidate in both orders. Times are milliseconds. Warm values average per-leg medians. MAD averages within-leg median absolute deviations. Cold values average one initial action per leg. First pull includes schema work. Python measures conversion. Each action consumes the full result.
- Q1, Q4 and Q7 used 48 bounded or 32 serial warm calls and four later profiles per leg. Q21 used 72 warm calls and five profiles. Cold results are sensitive to order and host load. Check first actions in independent workers before interpreting them.

| Query | Forward warm | Reverse warm | Both warm | Change | Warm MAD | Cold | Cold first pull | Cold schema | Warm Python |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q1 | 61.18 → 43.94 | 58.34 → 43.42 | 59.76 → 43.68 | -26.9% | 17.77 → 4.23 | 286.9 → 195.9 | 286.0 → 194.7 | 120.1 → 85.6 | 0.16 → 0.14 |
| Q4 | 24.32 → 21.31 | 24.46 → 21.50 | 24.39 → 21.41 | -12.2% | 2.83 → 1.46 | 214.7 → 205.2 | 213.7 → 204.3 | 117.5 → 113.4 | 0.06 → 0.05 |
| Q7 | 60.60 → 62.20 | 61.72 → 59.31 | 61.16 → 60.75 | -0.7% | 5.47 → 5.05 | 231.7 → 243.4 | 230.5 → 242.3 | 117.8 → 118.5 | 0.10 → 0.10 |
| Q21 | 127.98 → 129.71 | 132.44 → 128.30 | 130.21 → 129.00 | -0.9% | 15.39 → 10.97 | 303.2 → 294.6 | 302.2 → 293.7 | 76.4 → 82.4 | 0.09 → 0.09 |
| Serial Q1 | 71.96 → 63.94 | 71.55 → 65.43 | 71.75 → 64.68 | -9.9% | 0.87 → 0.75 | 208.8 → 211.0 | 207.8 → 210.1 | 88.4 → 93.7 | 0.13 → 0.12 |
| Serial Q4 | 26.86 → 25.93 | 26.90 → 27.60 | 26.88 → 26.76 | -0.4% | 0.46 → 0.45 | 187.4 → 189.7 | 186.6 → 188.7 | 114.8 → 118.3 | 0.05 → 0.05 |
| Serial Q7 | 46.66 → 45.98 | 47.05 → 47.78 | 46.86 → 46.88 | +0.0% | 0.63 → 0.92 | 248.4 → 250.7 | 247.5 → 249.6 | 121.9 → 126.7 | 0.08 → 0.08 |

Bounded Q7 join self time fell by 3.93 ms. Serial warm Q7 was flat. In a separate first-action comparison with 16 independent workers per build and mode, median fresh Q7 rose from 226.77 to 231.64 ms and first pull from 225.41 to 230.15 ms. Starting the worker with a parse first gave 197.06 → 195.35 ms. Separate prestarted workers with runtime observations showed 51.74 → 50.43 ms of compilation. Retest the [earlier startup improvement](first-joins-and-sparse-filters.md#q7-first-action) separately from resident output.

### Operator and memory profiles

Values are means per later profile unless marked peak. Worker CPU and managed allocation cover all worker threads. Operator self time excludes children. Decoder, reader wait, JIT compilation and operator work can overlap. Q4 scan self allocation on the driving thread fell from 6.123 to 0.540 MiB in bounded mode. Serial Q4 worker allocation was unchanged. Native Arrow allocation was not measured separately.

| Query | CPU | Join self | Scan self | Filtered distinct self | Decoder | Reader wait | Allocated MiB | JIT | GC pause |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q1 | 149.37 → 105.67 | 0.00 → 0.00 | 71.43 → 36.87 | 0.00 → 0.00 | 63.81 → 61.10 | 9.47 → 11.11 | 0.52 → 0.53 | 5.22 → 0.60 | 10.56 → 9.65 |
| Q4 | 46.12 → 44.53 | 5.49 → 1.32 | 17.87 → 19.36 | 0.00 → 0.00 | 22.32 → 21.64 | 7.36 → 5.72 | 6.64 → 1.06 | 0.08 → 0.08 | 4.21 → 3.69 |
| Q7 | 81.39 → 73.18 | 20.49 → 16.56 | 42.17 → 36.80 | 0.00 → 0.00 | 37.71 → 33.80 | 3.78 → 3.23 | 4.88 → 4.87 | 0.04 → 2.48 | 10.60 → 8.80 |
| Q21 | 182.48 → 187.80 | 33.10 → 37.99 | 32.11 → 33.84 | 44.46 → 46.94 | 60.20 → 65.73 | 14.43 → 14.42 | 24.56 → 24.56 | 16.19 → 5.35 | 16.95 → 18.24 |
| Serial Q1 | 76.04 → 67.45 | 0.00 → 0.00 | 29.46 → 23.32 | 0.00 → 0.00 | 41.59 → 39.71 | 0.00 → 0.00 | 0.46 → 0.47 | 0.00 → 0.00 | 7.40 → 6.53 |
| Serial Q4 | 28.67 → 28.39 | 5.46 → 5.60 | 21.25 → 20.88 | 0.00 → 0.00 | 15.88 → 15.49 | 0.00 → 0.00 | 7.35 → 7.35 | 0.00 → 0.00 | 3.40 → 3.20 |
| Serial Q7 | 48.39 → 48.73 | 4.56 → 4.44 | 36.95 → 37.24 | 0.00 → 0.00 | 29.70 → 30.01 | 0.00 → 0.00 | 12.71 → 12.71 | 0.00 → 0.00 | 7.91 → 8.14 |

Collection counts and large object heap (LOH) net change are means. Other columns are maxima. Worker peak working set includes runtime and untracked buffers. Q1 used 18.7 MiB more peak working set in the bounded comparison. The largest sampled process tree in these focused runs was 632.1 MiB.

| Query | Gen 0 | Gen 1 | Gen 2 | LOH Δ MiB | Worker peak MiB | Tracked bytes | Spill runs | Written bytes | Peak spill bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q1 | 9.62 → 9.44 | 9.62 → 9.44 | 9.62 → 9.44 | 0.000 → 0.000 | 222.1 → 240.8 | 37208 → 37208 | 0 → 0 | 0 → 0 | 0 → 0 |
| Q4 | 2.88 → 2.81 | 2.88 → 2.81 | 2.88 → 2.81 | 0.000 → 0.000 | 215.0 → 210.3 | 229480 → 229480 | 0 → 0 | 0 → 0 | 0 → 0 |
| Q7 | 7.69 → 7.31 | 7.69 → 7.31 | 7.69 → 7.31 | 0.000 → -0.025 | 231.5 → 215.8 | 2288718 → 2288718 | 0 → 0 | 0 → 0 | 0 → 0 |
| Q21 | 9.75 → 9.50 | 9.75 → 9.50 | 9.75 → 9.50 | 0.009 → -0.307 | 261.0 → 252.3 | 3221176 → 3221176 | 52 → 52 | 10029544 → 10029544 | 3721504 → 3721504 |
| Serial Q1 | 11.00 → 10.94 | 11.00 → 10.94 | 11.00 → 10.94 | 0.000 → 0.000 | 123.7 → 125.5 | 37208 → 37208 | 0 → 0 | 0 → 0 | 0 → 0 |
| Serial Q4 | 3.25 → 3.25 | 3.25 → 3.25 | 3.25 → 3.25 | 0.000 → 0.000 | 119.6 → 118.8 | 1294904 → 1294904 | 0 → 0 | 0 → 0 | 0 → 0 |
| Serial Q7 | 6.69 → 6.75 | 6.69 → 6.75 | 6.69 → 6.75 | 0.000 → 0.017 | 146.6 → 147.7 | 2039014 → 2039014 | 0 → 0 | 0 → 0 | 0 → 0 |

## Isolated changes and controls

We compared [the previous wave](first-joins-and-sparse-filters.md) with an older build and ran two installations of the exact same wheel (A/AA). The original Q7 warm loss reversed in the historical bounded comparison. Q4 changed direction by order. Q1 still rose 7.8%, similar to the spread between unchanged installations. Extending Q1 sessions exposed a much larger slowdown during compilation.

H is `96ab713`. B through F are independent trials on A. Each row compares the labels in the first column, left to right. Controls used a single forward matrix. All rows use the bounded settings unless marked serial. The second A/AA Q1 control used 64 calls on the same CPUs as the long reduction comparison.

| Builds | Query | Forward warm | Reverse warm | Both warm | Change | Cold | CPU | Worker allocation, MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A/AA | Q1 | +7.8% | — | 47.30 → 50.99 | +7.8% | 265.1 → 202.0 | 106.0 → 187.0 | 0.53 → 0.53 |
| A/AA | Q4 | -8.5% | — | 29.33 → 26.85 | -8.5% | 300.5 → 206.3 | 48.9 → 47.9 | 6.64 → 6.64 |
| A/AA | Q7 | -4.9% | — | 62.83 → 59.72 | -4.9% | 252.5 → 240.7 | 85.6 → 78.0 | 4.87 → 4.87 |
| A/AA serial | Q1 | +1.6% | — | 71.35 → 72.52 | +1.6% | 278.1 → 300.2 | 74.7 → 74.6 | 0.46 → 0.46 |
| A/AA serial | Q4 | +0.6% | — | 27.27 → 27.44 | +0.6% | 220.4 → 191.8 | 28.2 → 29.2 | 7.35 → 7.35 |
| A/AA serial | Q7 | +4.1% | — | 47.16 → 49.09 | +4.1% | 253.5 → 255.1 | 49.1 → 49.8 | 12.71 → 12.71 |
| H/A | Q1 | +7.2% | +8.5% | 47.82 → 51.57 | +7.8% | 174.3 → 178.1 | 156.6 → 111.0 | 0.53 → 0.54 |
| H/A | Q4 | -5.5% | +11.8% | 23.49 → 24.09 | +2.6% | 198.9 → 192.1 | 46.8 → 48.0 | 6.64 → 6.65 |
| H/A | Q7 | -9.8% | -8.6% | 60.69 → 55.11 | -9.2% | 253.6 → 230.5 | 79.9 → 69.4 | 4.87 → 4.87 |
| H/A serial | Q1 | +0.5% | +1.5% | 69.67 → 70.38 | +1.0% | 202.8 → 222.2 | 72.8 → 73.3 | 0.46 → 0.46 |
| H/A serial | Q4 | -1.4% | +0.7% | 26.57 → 26.48 | -0.4% | 196.5 → 191.2 | 28.8 → 28.5 | 7.35 → 7.35 |
| H/A serial | Q7 | -7.1% | +1.9% | 48.23 → 46.87 | -2.8% | 262.0 → 266.5 | 48.5 → 50.0 | 12.72 → 12.71 |
| A/AA | Q21 | -1.2% | — | 147.02 → 145.25 | -1.2% | 307.9 → 318.7 | 212.4 → 230.6 | 24.56 → 24.56 |
| A/AA 64 calls | Q1 | -8.2% | — | 53.34 → 48.96 | -8.2% | 189.8 → 194.0 | 102.4 → 93.5 | 0.52 → 0.53 |
| A/B | Q21 | +3.9% | -3.6% | 135.15 → 135.14 | 0.0% | 340.8 → 309.6 | 178.7 → 175.7 | 24.56 → 24.56 |
| A/C | Q7 | -2.6% | +4.7% | 60.97 → 61.57 | +1.0% | 240.0 → 241.6 | 77.7 → 76.1 | 4.88 → 4.90 |
| A/D | Q1 | -17.8% | -18.1% | 52.92 → 43.43 | -17.9% | 215.2 → 262.5 | 98.2 → 101.2 | 0.52 → 0.53 |
| A/D serial | Q1 | -7.4% | -10.4% | 72.58 → 66.10 | -8.9% | 218.4 → 211.0 | 76.1 → 70.7 | 0.47 → 0.46 |
| A/E | Q4 | +1.2% | -0.3% | 22.91 → 23.02 | +0.5% | 197.7 → 197.4 | 47.2 → 51.8 | 6.64 → 1.06 |
| A/F | Q21 | -1.1% | -1.4% | 132.56 → 130.88 | -1.3% | 332.5 → 310.0 | 168.0 → 181.2 | 24.56 → 24.56 |

### Q21 join work

A bounded Q21 profile staged 252,912 Arrow join rows. It used counted replay for 72,884 build rows and compact replay for 162,314. The baseline JIT trace included instrumented versions of `IntegerKey`, `JoinRuntimeFilter.AddHash` and the counted replay iterator. In an initial 96-profile diagnostic, disabling dynamic PGO changed mean CPU from 246.93 to 194.16 ms, compilation from 46.69 to 19.40 ms and join self time from 51.65 to 39.11 ms. That single diagnostic changes many methods. It cannot attribute the difference to one loop.

- **Drop B.** Inlining the Bloom filter hash and insertion removed their standalone compilations from the trace. Q21 was flat over 64 warm calls.
- **Keep F for the join operators.** [Compact key admission](../../src/RePark/Operators/Joins/CompactJoinKeySet.cs) and [counted replay](../../src/RePark/Operators/Joins/CompactJoinReplay.cs) read typed spans instead of dispatching a nullable scalar accessor for every key. Admission returns the first refused position, so nulls and accepted duplicates advance the prefix and [overflow](../../src/RePark/Operators/Joins/CompactKeyJoin.cs) receives the complete suffix. Counted replay still rejects unexpected nulls. Both paths retain cancellation checks, state limits and the existing hash structures.
- In the F-only matrix, warm Q21 changed by −1.3%, close to the −1.2% control. Calls 11–32 averaged 149.17 → 142.47 ms and calls 49–72 averaged 113.12 → 111.87 ms. CPU in the subsequent profiles increased. See the [separate operator checks](#join-operator-checks) and the [longer worker sessions](#worker-lifetime).

### Q7 resident output

**Keep C for eligible single-batch builds.** [Resident row IDs](../../src/RePark/Operators/Joins/StatefulJoin.cs) are input positions when one batch supplied every indexed row and the entry count equals the batch length. Duplicate links leave those positions intact. In that case a selection with no missing IDs can use the ordinary Arrow gather directly. Skipped null keys, unmatched left rows and multiple batches retain the mapped path. Full Q7 was mixed. The isolated gain was clearest with duplicate keys.

### Q1 decimal reduction

**Keep D for repeated queries.** The trace showed [ReduceInline](../../src/RePark/Operators/Aggregates/FilteredStringGroups.cs) transitioning through an instrumented tier. Compiling that loop with full optimizations at first use leaves the arithmetic and grouping unchanged. In the 64-call matrix, calls 11–32 averaged 100.82 → 44.26 ms and 33–48 averaged 92.80 → 41.88 ms. By calls 49–64 times converged to 44.60 → 43.56 ms. Serial scan self time fell from 30.15 to 25.10 ms while decoder time changed from 41.45 to 41.67 ms.

There is a first-use cost. Twelve independent fresh workers per build measured a median 178.22 → 182.73 ms in the Q1-only trial. With workers started by a parse, the same action took 131.33 → 147.30 ms. Prestarted workers with primed runtime observations recorded 14.65 → 23.12 ms of compilation. This matters for one-shot work.

### Q4 existence probe

**Keep E for allocation.** The [left-built membership join](../../src/RePark/Operators/Joins/LeftExistenceJoin.cs) intersects a total right-hand filter's private selection with the left key map before the reader gathers the output. The normal probe marks only emitted keys. Projections can remap the key ordinal and a reader can still return ordinary batches. With runtime join filters disabled the original reader handles every row. Q4 worker allocation fell by 5.58 MiB per profile. E alone had flat elapsed time and 4.6 ms more CPU per profile.

### Join operator checks

Each check used a fresh installed worker per leg, one execution lane on CPU 3, the same bounded limits and a forced right build. Each comparison ran in both orders. All four candidate warm medians were below all four corresponding baselines for each case. The first two rows compare A/C and the rest compare A/F. Allocation and pause measures are per profile.

| Builds | Case | Warm | Change | Cold | CPU | GC pause | Allocated MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A/C | Unique | 3.40 → 3.21 | -5.7% | 77.9 → 87.2 | 3.90 → 3.77 | 0.41 → 0.41 | 0.96 → 0.96 |
| A/C | Duplicate | 4.16 → 3.69 | -11.4% | 83.3 → 84.3 | 4.66 → 4.25 | 0.36 → 0.36 | 1.53 → 1.53 |
| A/F | Counted Int64 | 8.45 → 6.89 | -18.5% | 97.9 → 102.0 | 8.89 → 7.27 | 0.87 → 0.80 | 4.06 → 4.06 |
| A/F | Counted Int32 | 8.54 → 6.44 | -24.6% | 99.9 → 93.4 | 8.81 → 7.00 | 0.96 → 0.89 | 3.84 → 3.84 |
| A/F | Semi Int64 | 5.19 → 4.51 | −13.1% | 87.6 → 89.8 | 5.33 → 4.68 | 0.51 → 0.49 | 1.33 → 1.33 |
| A/F | Semi Int32 | 5.27 → 4.31 | −18.3% | 89.3 → 88.8 | 5.35 → 4.53 | 0.49 → 0.48 | 1.33 → 1.33 |

Reproduce with [the join probe pattern](join_probe.py), generated PyArrow columns and a temporary spill directory. Each timed call consumed the complete `collect()` result and checked count and sum after timing. Follow one cold call and the warm repeats with eight separate profiles.

- Resident joins used 72 warm calls. Use Int64 `id[i] = (i % n) * 11` on both sides, 33,802 probes, 6,556 build rows and build weights `i + 1`. Set n to 6,556 then 3,278. Verify the direct sum of matching weights and 33,802 then 67,604 output rows. Peak tracked bytes were 4,100,520 and 3,864,040. Neither spilled.
- Counted joins used 64 warm calls. Use a key-only build with 72,884 rows of `i % 36442 - 10000`. Probe −2,500 through 2,499. Require count 10,000, sum −5,000 and 72,884 counted replay rows. Both peaked at 2,217,024 tracked bytes. Int64 wrote 630,880 bytes and Int32 wrote 319,504.
- Semi joins used 64 warm calls. Probe −30,000 through 29,999 against a build of null, zero and −15,000 through 14,999. Require 30,000 compact build keys, count 30,000, sum −15,000 and no spill. Both peaked at 2,983,120 tracked bytes.

## Worker lifetime

The first comparison below splits the bounded warm calls in the [focused runs](#focused-comparisons) by worker age. The Q1 result is concentrated in the middle of the session. Q21 was quicker early on and slower after call 32.

| Query | Warm calls | Warm time | Change |
| --- | --- | ---: | ---: |
| Q1 | 1–10 | 56.09 → 50.09 | -10.7% |
| Q1 | 11–32 | 75.85 → 43.76 | -42.3% |
| Q1 | 33–48 | 127.40 → 42.12 | -66.9% |
| Q21 | 1–10 | 132.77 → 122.47 | -7.8% |
| Q21 | 11–32 | 145.88 → 133.90 | -8.2% |
| Q21 | 33–48 | 133.28 → 136.02 | +2.1% |
| Q21 | 49–72 | 111.74 → 115.25 | +3.1% |

For a longer test, run A Z Z A separately for each query, two workers per build per mode. Exclude one initial query and follow the same PID for 96 more actions. Fresh workers start with the initial query. Prestarted workers parse before it. Observed workers also prime runtime diagnostics. The first three columns of times average each worker's median for the indicated calls. The other columns are per-action means for the observed workers. RSS is sampled after actions. Worker peaks across modes were 261.3 → 259.6 MiB for Q21 and 260.5 → 264.3 MiB for Q1. Sampled process trees peaked at 594.1 and 599.8 MiB respectively.

| Query | Warm calls | Fresh | Prestarted | Observed | CPU | JIT | GC pause | Allocated MiB | RSS MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q21 | 1–10 | 121.3 → 112.0 | 133.5 → 116.3 | 124.4 → 130.8 | 204.0 → 193.0 | 24.2 → 15.6 | 14.2 → 14.7 | 24.9 → 24.8 | 181.7 → 193.0 |
| Q21 | 11–32 | 134.4 → 141.3 | 124.2 → 140.5 | 143.2 → 132.1 | 237.0 → 219.5 | 41.5 → 40.7 | 15.0 → 14.4 | 24.8 → 24.8 | 216.1 → 223.8 |
| Q21 | 33–48 | 145.4 → 135.9 | 121.1 → 135.2 | 131.9 → 126.5 | 227.8 → 220.6 | 49.4 → 43.7 | 13.8 → 14.5 | 24.8 → 24.8 | 231.5 → 227.9 |
| Q21 | 49–72 | 115.0 → 113.8 | 112.7 → 106.0 | 112.4 → 118.4 | 192.3 → 208.8 | 36.6 → 46.2 | 13.3 → 14.4 | 24.8 → 24.8 | 252.3 → 246.1 |
| Q21 | 73–96 | 94.9 → 107.3 | 103.4 → 95.4 | 96.1 → 101.0 | 190.0 → 189.6 | 59.7 → 51.9 | 12.1 → 13.1 | 24.8 → 24.8 | 239.2 → 247.8 |
| Q21 | 1–96 | 123.3 → 120.9 | 116.9 → 114.0 | 119.4 → 121.8 | 209.1 → 206.8 | 44.4 → 42.7 | 13.6 → 14.1 | 24.8 → 24.8 | 229.9 → 232.9 |
| Q1 | 1–10 | 43.9 → 41.2 | 45.2 → 44.0 | 44.3 → 38.9 | 93.0 → 82.0 | 0.9 → 1.4 | 6.5 → 5.9 | 0.7 → 0.7 | 176.9 → 177.4 |
| Q1 | 11–32 | 45.2 → 39.9 | 44.9 → 39.3 | 45.0 → 39.0 | 99.8 → 88.9 | 11.5 → 8.5 | 6.4 → 5.8 | 0.7 → 0.7 | 204.0 → 199.0 |
| Q1 | 33–48 | 96.3 → 40.8 | 143.6 → 40.0 | 145.5 → 40.2 | 234.1 → 91.9 | 40.2 → 9.2 | 11.3 → 6.0 | 0.7 → 0.7 | 233.5 → 233.8 |
| Q1 | 49–72 | 92.3 → 39.3 | 91.4 → 40.2 | 90.9 → 39.8 | 180.2 → 94.4 | 37.5 → 13.3 | 8.8 → 5.9 | 0.7 → 0.7 | 242.2 → 244.4 |
| Q1 | 73–96 | 38.5 → 40.9 | 38.0 → 39.6 | 39.6 → 40.4 | 94.6 → 92.5 | 15.2 → 12.3 | 6.0 → 6.0 | 0.7 → 0.7 | 249.4 → 251.6 |
| Q1 | 1–96 | 44.6 → 40.2 | 42.5 → 40.2 | 44.4 → 40.0 | 140.3 → 90.9 | 22.6 → 10.0 | 7.7 → 5.9 | 0.7 → 0.7 | 227.0 → 227.0 |

Q21 calls 49–72 used 16.5 ms more CPU per observed action, with 9.6 ms more compilation time. Both unobserved modes improved in that band. Calls 73–96 slowed by 12.4 ms with a fresh start and improved by 8.0 ms with a prestarted worker. Q1 avoided the large CPU increase at calls 33–72 but lost 0.8–2.4 ms on the final 24 calls. Compare both short and long sessions when changing compilation policy.

### Continuous profiling

A separate A Z Z A run used one initial query, one warm query and then 96 profiles per worker. The indices below count profiles. Values are means and include profiling overhead. Continuous profiling can change when the runtime optimizes a method.

| Query | Profiles | Elapsed | CPU | JIT | Join self | Scan self | Filtered distinct self | Decoder | Reader wait |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q1 | 1–10 | 61.4 → 54.8 | 120.0 → 106.6 | 0.2 → 1.2 | 0.0 → 0.0 | 39.5 → 32.2 | 0.0 → 0.0 | 72.8 → 63.8 | 17.1 → 17.6 |
| Q1 | 11–32 | 70.1 → 49.2 | 138.7 → 106.0 | 17.3 → 12.2 | 0.0 → 0.0 | 56.1 → 30.8 | 0.0 → 0.0 | 62.4 → 57.2 | 9.8 → 13.8 |
| Q1 | 33–48 | 154.1 → 46.0 | 273.8 → 99.9 | 50.6 → 10.4 | 0.0 → 0.0 | 147.1 → 29.9 | 0.0 → 0.0 | 80.5 → 55.2 | 2.5 → 11.5 |
| Q1 | 49–72 | 79.7 → 46.2 | 155.0 → 101.3 | 28.5 → 11.3 | 0.0 → 0.0 | 66.4 → 31.7 | 0.0 → 0.0 | 58.2 → 52.7 | 8.7 → 9.9 |
| Q1 | 73–96 | 46.9 → 49.1 | 108.1 → 107.1 | 22.6 → 12.5 | 0.0 → 0.0 | 31.3 → 32.4 | 0.0 → 0.0 | 53.2 → 56.7 | 11.1 → 11.9 |
| Q1 | 1–96 | 79.8 → 48.5 | 155.7 → 104.1 | 25.2 → 10.6 | 0.0 → 0.0 | 65.9 → 31.4 | 0.0 → 0.0 | 63.1 → 56.3 | 9.4 → 12.4 |
| Q21 | 1–10 | 133.6 → 127.4 | 199.8 → 202.2 | 9.8 → 14.0 | 49.6 → 48.5 | 34.9 → 32.7 | 45.7 → 43.3 | 60.6 → 62.1 | 16.9 → 15.7 |
| Q21 | 11–32 | 173.2 → 135.3 | 274.4 → 232.3 | 53.1 → 40.4 | 77.2 → 52.3 | 44.9 → 35.5 | 47.6 → 44.3 | 63.4 → 62.9 | 20.4 → 16.2 |
| Q21 | 33–48 | 178.7 → 147.8 | 272.6 → 254.4 | 66.9 → 45.0 | 68.0 → 60.4 | 58.0 → 38.0 | 49.0 → 45.8 | 60.4 → 64.9 | 28.8 → 13.2 |
| Q21 | 49–72 | 122.5 → 142.2 | 215.2 → 235.8 | 42.8 → 41.4 | 39.5 → 55.0 | 35.6 → 38.7 | 44.4 → 45.3 | 58.8 → 57.8 | 15.6 → 15.9 |
| Q21 | 73–96 | 108.6 → 110.3 | 200.3 → 207.1 | 45.0 → 53.4 | 32.7 → 33.2 | 31.3 → 31.9 | 42.1 → 42.5 | 56.3 → 53.6 | 15.6 → 15.8 |
| Q21 | 1–96 | 141.2 → 132.0 | 233.0 → 227.4 | 46.3 → 41.9 | 52.2 → 49.1 | 40.3 → 35.5 | 45.5 → 44.3 | 59.7 → 59.5 | 19.0 → 15.5 |

In profiles 49–72, Q21 join self time increased by 15.5 ms while compilation fell slightly. The two candidate workers averaged 67.3 and 42.7 ms in the join, compared with 42.0 and 37.1 ms for A. The group average masks a large difference between workers. Separate build, replay and output costs on individual workers before adjusting runtime settings. Q1's largest scan self reduction coincided with its largest compilation reduction.

## All 22 queries

Each leg used one initial action, two warm calls and a later profile. Sums use unrounded per-query means. The serial warm sum changed by −4.3% forward and −1.2% reverse. The bounded warm sum changed by −3.5% forward and +3.0% reverse.

| Query | Serial warm | Serial cold | Bounded warm | Bounded cold |
| --- | ---: | ---: | ---: | ---: |
| Q1 | 80.2 → 68.0 (-15.2%) | 205.1 → 207.3 (+1.1%) | 49.7 → 48.6 (-2.2%) | 171.4 → 179.2 (+4.5%) |
| Q2 | 20.2 → 20.4 (+1.2%) | 189.6 → 193.8 (+2.2%) | 66.9 → 60.3 (-9.9%) | 223.2 → 228.1 (+2.2%) |
| Q3 | 47.5 → 43.0 (-9.6%) | 278.5 → 222.5 (-20.1%) | 46.6 → 51.8 (+11.3%) | 209.0 → 205.6 (-1.6%) |
| Q4 | 29.0 → 29.6 (+2.1%) | 198.3 → 193.2 (-2.5%) | 26.5 → 28.3 (+7.0%) | 191.8 → 194.8 (+1.6%) |
| Q5 | 41.4 → 39.9 (-3.7%) | 225.6 → 213.5 (-5.3%) | 41.7 → 45.5 (+9.3%) | 213.6 → 205.2 (-3.9%) |
| Q6 | 32.1 → 33.5 (+4.5%) | 167.9 → 207.4 (+23.6%) | 42.7 → 37.5 (-12.4%) | 154.6 → 156.6 (+1.3%) |
| Q7 | 48.2 → 52.9 (+9.7%) | 277.8 → 245.6 (-11.6%) | 62.8 → 60.9 (-3.0%) | 239.2 → 235.7 (-1.5%) |
| Q8 | 68.9 → 58.4 (-15.2%) | 282.7 → 238.9 (-15.5%) | 48.0 → 41.2 (-14.2%) | 236.6 → 241.0 (+1.9%) |
| Q9 | 80.3 → 73.3 (-8.7%) | 313.6 → 247.7 (-21.0%) | 111.3 → 118.0 (+6.0%) | 274.5 → 271.2 (-1.2%) |
| Q10 | 68.4 → 69.7 (+1.9%) | 250.8 → 249.7 (-0.4%) | 78.8 → 82.4 (+4.5%) | 250.2 → 251.1 (+0.3%) |
| Q11 | 27.4 → 27.7 (+1.1%) | 202.4 → 198.5 (-1.9%) | 35.8 → 38.4 (+7.2%) | 200.5 → 212.3 (+5.9%) |
| Q12 | 46.3 → 46.5 (+0.5%) | 224.9 → 211.8 (-5.8%) | 42.2 → 40.3 (-4.5%) | 207.3 → 216.8 (+4.6%) |
| Q13 | 51.8 → 53.1 (+2.6%) | 156.6 → 156.9 (+0.2%) | 77.2 → 77.3 (+0.0%) | 189.9 → 195.8 (+3.1%) |
| Q14 | 37.1 → 37.7 (+1.4%) | 195.4 → 196.8 (+0.7%) | 58.1 → 57.4 (-1.3%) | 192.2 → 194.9 (+1.4%) |
| Q15 | 25.6 → 26.2 (+2.3%) | 189.5 → 183.4 (-3.2%) | 28.4 → 23.8 (-16.3%) | 178.6 → 172.1 (-3.6%) |
| Q16 | 14.9 → 14.8 (-0.8%) | 181.9 → 181.5 (-0.2%) | 61.4 → 49.5 (-19.4%) | 207.8 → 207.1 (-0.3%) |
| Q17 | 58.8 → 59.4 (+0.9%) | 241.7 → 227.3 (-6.0%) | 77.7 → 80.4 (+3.5%) | 229.9 → 231.4 (+0.7%) |
| Q18 | 47.3 → 46.6 (-1.4%) | 230.3 → 227.4 (-1.2%) | 100.4 → 95.1 (-5.3%) | 248.7 → 248.4 (-0.1%) |
| Q19 | 69.1 → 68.7 (-0.5%) | 227.0 → 226.1 (-0.4%) | 52.4 → 57.4 (+9.6%) | 210.7 → 210.0 (-0.3%) |
| Q20 | 47.3 → 45.7 (-3.4%) | 215.5 → 211.2 (-2.0%) | 56.6 → 54.8 (-3.1%) | 223.7 → 226.6 (+1.3%) |
| Q21 | 69.2 → 68.2 (-1.5%) | 274.9 → 261.7 (-4.8%) | 122.6 → 138.7 (+13.1%) | 307.0 → 301.2 (-1.9%) |
| Q22 | 34.6 → 33.9 (-2.0%) | 192.8 → 187.4 (-2.8%) | 40.0 → 36.8 (-7.9%) | 194.2 → 199.4 (+2.7%) |
| Sum | 1045.6 → 1017.2 (-2.7%) | 4922.6 → 4689.8 (-4.7%) | 1327.9 → 1324.3 (-0.3%) | 4754.7 → 4784.6 (+0.6%) |

Across the 22 profiles, mean total worker CPU changed from 1,036.72 to 999.95 ms in serial and 1,917.97 to 1,935.92 ms with bounded spill. Managed allocation changed from 189.09 to 188.92 MiB and 192.17 to 186.43 MiB respectively. Peak tracked memory, peak spill and bytes written matched for every query. Serial peaked at 58.46 MiB with no spill. Bounded peaked at 8.45 MiB tracked and 4.93 MiB live spill, writing 22,162,480 bytes in total. The largest sampled process tree was 632.8 MiB.

For prioritization, compare Z with the mean warm medians for DuckDB across all eight legs of each mode. DuckDB used one or four threads respectively and a 512 MB limit. RePark includes the Python worker boundary and different memory limits. The largest bounded gaps were Q21 (138.66 vs 23.92 ms), Q9 (118.03 vs 22.06 ms) and Q18 (95.08 vs 17.50 ms). Serial gaps were greatest for Q19 (68.73 vs 24.30 ms), Q1 (67.99 vs 28.73 ms) and Q10 (69.72 vs 34.43 ms).

### Rechecking losses

Serial Q7 was 9.7% slower on the short suite and flat over 32 calls. Watch the 23.6% cold serial Q6 loss separately. Serial Q10, Q14 and Q15 were also slower in both orders. Bounded Q3, Q4, Q5, Q9 and Q21 were slower in both orders. Q4 reversed over 48 calls. For the others we ran 10 warm calls and two profiles per leg, with an unchanged-wheel run on the same cores. Q21 changed from +13.1% in the short suite to +0.2% here.

| Query | A/AA warm | Forward warm | Reverse warm | Both warm | Change | CPU |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q3 | -4.6% | +0.9% | -6.5% | 43.42 → 42.19 | -2.8% | 61.70 → 58.32 |
| Q5 | -0.8% | +5.4% | -12.5% | 46.03 → 44.23 | -3.9% | 106.25 → 94.68 |
| Q9 | -2.1% | +23.8% | -7.8% | 144.77 → 154.39 | +6.6% | 241.70 → 241.82 |
| Q21 | -1.6% | +2.0% | -1.7% | 120.68 → 120.92 | +0.2% | 209.03 → 191.39 |

With 32 warm calls and four profiles per leg, bounded Q9 changed by −2.2% forward and −1.8% reverse (160.96 → 157.72 ms together, MAD 18.83 → 22.88 ms). Its subsequent profiles used more CPU (250.28 → 279.48 ms), more join self time (107.95 → 118.21 ms) and more compilation time (13.61 → 28.23 ms). They wrote the same 5,172,368 bytes across 16 spill runs. Investigate join replay and compilation separately. The elapsed difference is small compared with within-worker variation.

## Verification and resource limits

All 4,358 .NET tests, the installed native Iceberg catalog smoke check and 2,783 installed-wheel Python tests including 495 benchmark tests passed. New coverage exercises compact admission at capacity, cancellation, slices, duplicate links, missing left-join matches, nullable payloads and filtered membership with fallback batches. Across 176 verified workload result files, the input hashes and per-query columns, row counts and output schemas matched. The harness checked results against DuckDB. Including 24 isolated join files, 3,036 profiles had no outstanding tracked reservations. Worker sessions kept the same PID and left no spill files.

All inputs were synthetic. Data tests used loopback isolation and disposable storage. Builds, wheel installs, generated data, test outputs and spill used executable tmpfs. The supervisor sampled at 250 ms with 52 GiB available RAM and 25 GiB free per filesystem as floors. Across 108 successful jobs, the largest sampled child tree was 3.61 GiB or less. Minimum available RAM was 97.16 GiB, with at least 64.97 GiB free on the workspace volume and 58.78 GiB on tmpfs. Host-wide swap-out increased by about 3 MiB. Physical SSD writes were not measured. One output-directory collision stopped a setup attempt before measurement. The rerun used a fresh directory.

## Reproduction

Use the [RAM-backed setup](ram-backed-analytical-checks.md#reproduce-safely-on-linux) with the reserves above. In clean RAM-backed trees use SDK 11.0.100, a locked Release restore and `python scripts/build_wheel.py --no-isolation`. Each installed Linux x64 wheel reports RePark .NET 0.100.0. Use Python 3.12.3, PyArrow 26.0.1, DuckDB 2.0.0 and its 2.0.0 TPC-H extension. The generator used one thread and the default deterministic seeds. Neither execution nor tiering defaults changed. H and A reproduced the previous SHA-256 digests.

| Label | Revision or trial | Wheel SHA-256 |
| --- | --- | --- |
| H | `96ab713` | `5282e4afc090c8afd3da7d927460abbfd2037c3485969c3c15daf2d8e3856f8c` |
| A | `3d2f5f6` | `145a4466723ae58738b0fd489455da9a0e2b09dc24f1c5cc923c8e8c28afbb6c` |
| B | Inline Bloom insertion, rejected | `f9f0c90e95eef0e3fe0dbc1c497e6246a2fefbbf25a7b2f85d6b1ef51a03b132` |
| C | Direct gather for identity IDs | `39ff5aad881ac95a5a2462386ed6ad424a04889d614aa33b94ec0a3a08538b82` |
| D | Optimize fused decimal loop at first use | `7c2585e5aaabd362167f59589cedc65cae0d559dc760d3760971caae66a97ea8` |
| E | Existence probe selection | `fe6c2e654ba4d60d193611ebdb545f7ecf0ee7f7106e70de75f0930ed47bb0ce` |
| F | Typed compact admission and counted replay | `96f722f9bc89c902554d86918e4804d5d419dae085b468bbee7313de18482372` |
| Z | `76cb4aa`, combined C through F with prefix entry guards | `55f05ce8a9e6188ff718fd4df459dc076bde2d329ec327ad85d8950d7ef88650` |

Assign the label variables to absolute interpreter paths and use [measure and bounded](short-scans-and-order-lookups.md#reproduction) from the linked example. Here are the first matrices. Repeat with swapped interpreters and new output names. Reverse the order of explicit multi-query lists. Serial ran the reverse suite first.

```bash
cpus=(8 9 10 11)
measure focus "$A" "$Z" .1 1 48 4 "${bounded[@]}" --schema-timings --queries 1,4,7
measure full "$A" "$Z" .1 1 2 1 "${bounded[@]}" --schema-timings
cpus=(12 13 14 15)
measure win "$A" "$Z" .1 1 72 5 "${bounded[@]}" --schema-timings --queries 21
cpus=(2)
measure serial "$Z" "$A" .1 1 2 1 --mode serial --schema-timings
measure sfocus "$A" "$Z" .1 1 32 4 --mode serial --schema-timings --queries 1,4,7
```

All individual trials used four profiles per leg. Use one forward A/AA control and both H/A orders on CPUs 8–11 with Q7,4,1 and CPU 2 with Q1,4,7. Both used 24 warm calls. Use these same CPUs for A/C Q7 with 32 calls, A/D Q1 with 64 bounded and 60 serial, and the 64-call unchanged Q1 control. On CPUs 12–15 use Q21 for A/AA with 48 calls, A/B with 64 and A/F with 72. Use the same cores for A/E Q4 with 32.

For the bounded regression checks on CPUs 8–11, use `--queries 21,3,5,9` in that order throughout. Run A/AA, A/Z and Z/A with 10 warm calls and two profiles. Then run only Q9 in both orders with 32 warm calls and four profiles.

For [worker sessions](tpch_cold_actions.py), run A Z Z A using new output names on every leg. Use CPUs 12–15 for Q21 and 4–7 for Q1. Run the separate profile series on CPUs 4–7 in A Z Z A order. For first actions use two warm calls. Run Q1 with `--runs 3` in A D D A D A A D order on CPUs 8–11 and Q7 with `--runs 4` in A Z Z A Z A A Z order on CPUs 4–7.

```bash
limits=(--scale-factor .1 --batch-size 8192 --execution-parallelism 4 --parquet-parallelism 4
        --max-memory-bytes 67108864 --max-state-rows 32768 --max-spill-bytes 1073741824)
run_checked life-a1 taskset -c 12-15 "$A" -m tools.benchmarks.tpch_cold_actions \
    "${limits[@]}" --query 21 --runs 1 --warm-repeats 96 \
    --worker-totals --worker-residency --worker-runtime-deltas --output "$scratch/life-a1.json"
run_checked prof-a1 taskset -c 4-7 "$A" -m tools.benchmarks.tpch \
    "${limits[@]}" --queries 21,1 --runs 1 --warm-repeats 1 --profile-repeats 96 \
    --output "$scratch/prof-a1.json"
```

For the diagnostic on A, use the profile command with only Q21 on CPUs 12–15, then repeat it with `env DOTNET_TieredPGO=0` before the interpreter. To inspect code generation, separately insert `env DOTNET_JitDisasmSummary=1 DOTNET_JitStdOutFile="$scratch/jit-a.txt"` before the interpreter, with separate log files for each run. Trace Q21 on A and B and Q1 with 80 profiles on A. The Q1 trace constrained four lanes to CPU 2 to observe compilation. All comparisons exclude trace timings.
