# Reducing join work in Q7, Q9 and Q17

**Keep the three changes for lower allocation and fewer spill writes.** Across [22 bounded queries](#all-22-queries), summed profile CPU fell 10.4% and 10.1%, and warm time fell 3.7% and 3.8%. The same-placement baseline differed by 3.0% in warm time. Serial warm totals rose 2.4% and 4.0%. Q7 shows a consistent allocation saving, but the [timing checks](#q7-selection) disagree. These shared-host results do not establish a general speedup.

## What changed

- **Q7** checks a resident sparse integer map after the date predicate and before copying the selected columns. The [scan](../../src/RePark/QueryEngine.cs) reuses the predicate's position array. The [probe](../../src/RePark/Operators/Joins/JoinBatchProbe.cs) still expands duplicates. At SF 0.1 the first scan handed the join 15,631 rows instead of 182,762. At SF 0.25 it handed over 37,930 instead of 457,747.
- **Q9** borrows the filtered part index for both line items and the two-key price lookup. At SF 0.1, 0.25 and 0.5 the [planner](../../src/RePark/Execution/JoinSequence.cs) reduced the price build from 80,000, 200,000 and 400,000 rows to 4,300, 10,612 and 21,456. Both keys are still checked. The order lookup can still spill.
- **Q17** uses the same part index for line items and completed totals with counts. The aggregate still computes every group, including sums that can overflow. The join staged 18, 55 and 105 groups in place of 20,000, 50,000 and 100,000. Reducing the later join leaves the earlier aggregation's peak live spill unchanged.

See [when the planner can share an index](../../docs/join-planning.md#filtering-a-grouped-join-on-both-sides) and [when the scan can use it](../../docs/join-planning.md#testing-membership-before-gathering-a-filtered-scan). These mechanisms use types, costs and index availability. No query text, table name or execution default changed.

## Measurement

Installed Linux x64 Release wheels used .NET SDK 11.0.100, Python 3.12 and generated Parquet from DuckDB 2.0.0 with the matching TPC-H extension on a shared Threadripper 3970X. The fact table contained 600,572, 1,499,579 and 2,999,671 line items at the three scales. Offline data tests used isolated loopback networking and RAM-backed scratch for inputs, spill, environments, build trees and outputs. No production tables or credentials were used.

| Wheel | Code | SHA-256 |
| --- | --- | --- |
| A | `8247805` baseline | `9463276de12614bf5597bf6eb40b76d03cceb948140312dab444bbbc1e44482f` |
| B | Trial before `a53af01`, shared builds | `97e0660e385cf2a31d996ae640259198784fbe851e73496641dafb19550c348f` |
| C | B with deferred text payload | `379c8d7398697c1b054b382c48d322e9bdb4815a98f423c317b8e96a7aaea0bc` |
| D | B with a broader scan filter | `a29eee5bfd0d53bd6c641505c3625ff540b075ea45d00a394d90917fa9fa4685` |
| E | `49c00ae`, including `a53af01` | `6df8cb6547a38e4bc9c3f2cfa40968179f4f46d31c455f1f4d97fcfa14f00c04` |

B, C and D were temporary builds. B preceded a small planner cleanup that limits the grouped exception to uncosted, two-join chains. E is the measured implementation. See the [earlier controls](grouped-join-filters.md#all-22-queries) for the reasons to investigate Q7 latency, Q9 CPU and Q17 under spill pressure.

AE runs A, E, E, A. EA reverses that order. AA uses two installations of the same baseline wheel. All changes read baseline → candidate, even in reverse order. Each leg supplies the median of its timed calls or separate profile observations. Results average the two leg medians per build. Pair changes compare adjacent legs, normalized to the same direction. Negative changes mean smaller values. Times are milliseconds. CPU comes from profiles unless a table specifies worker sessions.

Bounded runs pinned four CPUs with four readers and execution workers, batches of 8,192, 32,768 state rows, 64 MiB tracked memory and 1 GiB spill. Serial used one CPU, one million state rows, 256 MiB and no spill. Affinity did not reserve hardware. Several checks ran concurrently on separate CPU sets. Use the controls and pair differences when judging timings. None of these times is a CI threshold.

## Selected queries

Each SF 0.1 leg ran two sessions with seven warm calls apiece and four separate profiles. SF 0.25 used one session, five warm calls and three profiles. SF 0.5 used one session, three warm calls and two profiles. A session starts with one cold call. The cold first pull includes SQL submission through the first batch. Python time covers the warm result conversion after Arrow materialization.

| SF and order | Query | Cold | Cold first pull | Warm | Warm pair changes | Warm Python | CPU |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 AA | Q7 | 232.4 → 241.0 | 231.3 → 240.0 | 56.6 → 57.6 (+1.8%) | +3.6%, +0.1% | 0.081 → 0.078 | 75.9 → 94.6 (+24.6%) |
| 0.1 AA | Q9 | 320.4 → 310.7 | 319.2 → 309.5 | 213.6 → 208.3 (−2.5%) | −8.7%, +5.2% | 0.458 → 0.450 | 215.1 → 293.7 (+36.5%) |
| 0.1 AA | Q17 | 248.4 → 258.3 | 247.6 → 257.3 | 108.4 → 102.0 (−5.9%) | −8.8%, −2.9% | 0.057 → 0.058 | 164.8 → 131.2 (−20.4%) |
| 0.1 AA | Q20 | 222.2 → 239.1 | 221.5 → 238.5 | 49.2 → 53.2 (+8.2%) | +14.3%, +2.2% | 0.052 → 0.051 | 81.4 → 74.9 (−8.0%) |
| 0.1 AE | Q7 | 234.1 → 253.1 | 232.7 → 251.9 | 56.1 → 68.1 (+21.3%) | +4.9%, +36.2% | 0.080 → 0.084 | 83.5 → 84.3 (+0.9%) |
| 0.1 AE | Q9 | 337.3 → 302.8 | 336.2 → 301.8 | 203.3 → 187.3 (−7.9%) | −20.8%, +7.9% | 0.463 → 0.437 | 251.5 → 254.7 (+1.3%) |
| 0.1 AE | Q17 | 291.1 → 260.5 | 289.8 → 259.3 | 111.3 → 103.5 (−7.0%) | −20.0%, +8.4% | 0.061 → 0.062 | 138.0 → 139.1 (+0.8%) |
| 0.1 AE | Q20 | 233.6 → 236.2 | 232.8 → 235.5 | 60.9 → 54.0 (−11.3%) | −13.9%, −8.6% | 0.057 → 0.052 | 95.7 → 69.9 (−26.9%) |
| 0.1 EA | Q7 | 249.4 → 236.0 | 248.4 → 235.2 | 64.3 → 53.7 (−16.5%) | −16.5%, −16.4% | 0.086 → 0.082 | 100.3 → 88.5 (−11.7%) |
| 0.1 EA | Q9 | 340.4 → 299.0 | 339.8 → 298.2 | 219.0 → 177.7 (−18.8%) | −18.6%, −19.0% | 0.428 → 0.462 | 335.4 → 267.2 (−20.3%) |
| 0.1 EA | Q17 | 293.1 → 266.6 | 292.0 → 265.8 | 115.1 → 104.7 (−9.0%) | −2.4%, −15.1% | 0.060 → 0.058 | 147.7 → 133.8 (−9.4%) |
| 0.1 EA | Q20 | 245.1 → 243.1 | 244.5 → 242.3 | 62.1 → 56.0 (−9.9%) | −10.3%, −9.3% | 0.051 → 0.051 | 86.9 → 78.7 (−9.4%) |
| 0.25 AA | Q7 | 274.7 → 287.1 | 273.7 → 286.0 | 117.1 → 110.6 (−5.5%) | +6.0%, −14.7% | 0.076 → 0.084 | 242.0 → 181.5 (−25.0%) |
| 0.25 AA | Q9 | 508.6 → 482.3 | 507.6 → 481.3 | 536.0 → 436.2 (−18.6%) | −26.3%, −11.0% | 0.490 → 0.463 | 799.0 → 704.2 (−11.9%) |
| 0.25 AA | Q17 | 640.6 → 614.2 | 639.4 → 613.2 | 622.6 → 656.7 (+5.5%) | +48.4%, −20.8% | 0.058 → 0.059 | 989.8 → 1,134.0 (+14.6%) |
| 0.25 AE | Q7 | 293.6 → 312.4 | 292.4 → 311.6 | 163.4 → 113.7 (−30.4%) | −16.8%, −38.8% | 0.086 → 0.089 | 256.1 → 175.0 (−31.7%) |
| 0.25 AE | Q9 | 503.6 → 468.8 | 502.4 → 468.0 | 536.5 → 483.0 (−10.0%) | −10.7%, −9.3% | 0.374 → 0.452 | 931.2 → 800.9 (−14.0%) |
| 0.25 AE | Q17 | 713.1 → 636.5 | 712.2 → 635.6 | 849.6 → 620.3 (−27.0%) | −36.1%, −16.2% | 0.065 → 0.063 | 1,289.2 → 988.2 (−23.3%) |
| 0.25 AE | Q20 | 297.4 → 316.4 | 296.7 → 315.7 | 140.1 → 159.5 (+13.9%) | −20.1%, +52.5% | 0.075 → 0.073 | 221.9 → 208.6 (−6.0%) |
| 0.25 EA | Q7 | 301.1 → 320.6 | 299.7 → 319.5 | 110.1 → 120.9 (+9.8%) | −7.1%, +26.9% | 0.078 → 0.081 | 189.2 → 202.5 (+7.0%) |
| 0.25 EA | Q9 | 532.0 → 517.3 | 530.9 → 516.4 | 509.7 → 431.8 (−15.3%) | −19.5%, −10.5% | 0.446 → 0.543 | 760.8 → 718.9 (−5.5%) |
| 0.25 EA | Q17 | 634.9 → 455.1 | 634.2 → 454.8 | 665.2 → 579.1 (−12.9%) | −7.2%, −18.4% | 0.068 → 0.059 | 1,410.3 → 1,097.1 (−22.2%) |
| 0.25 EA | Q20 | 310.6 → 287.6 | 310.0 → 286.9 | 134.0 → 126.9 (−5.3%) | −2.4%, −7.8% | 0.072 → 0.071 | 224.4 → 218.1 (−2.8%) |
| 0.5 AA | Q9 | 1,883.3 → 2,050.3 | 1,882.5 → 2,049.1 | 1,698.3 → 1,715.2 (+1.0%) | +0.6%, +1.4% | 0.342 → 0.476 | 1,689.8 → 1,650.8 (−2.3%) |
| 0.5 AA | Q17 | 1,642.6 → 1,399.6 | 1,641.1 → 1,399.0 | 1,649.0 → 1,547.4 (−6.2%) | +2.7%, −13.4% | 0.064 → 0.058 | 1,429.8 → 1,647.8 (+15.2%) |
| 0.5 AA | Q20 | 519.9 → 533.2 | 519.1 → 532.4 | 489.4 → 397.5 (−18.8%) | −3.3%, −31.9% | 0.094 → 0.107 | 714.7 → 731.8 (+2.4%) |
| 0.5 AE | Q9 | 2,150.7 → 1,887.3 | 2,149.2 → 1,886.1 | 1,510.9 → 1,548.9 (+2.5%) | −12.2%, +20.0% | 0.334 → 0.326 | 1,576.8 → 1,588.4 (+0.7%) |
| 0.5 AE | Q17 | 1,311.2 → 1,368.9 | 1,310.2 → 1,368.2 | 1,657.0 → 1,505.0 (−9.2%) | −12.9%, −4.3% | 0.072 → 0.057 | 1,529.9 → 1,384.4 (−9.5%) |
| 0.5 AE | Q20 | 532.7 → 509.4 | 531.9 → 508.4 | 436.3 → 446.6 (+2.4%) | −19.0%, +32.4% | 0.110 → 0.108 | 937.2 → 761.0 (−18.8%) |
| 0.5 EA | Q9 | 2,034.5 → 1,883.5 | 2,032.8 → 1,882.9 | 1,756.5 → 1,526.0 (−13.1%) | −11.7%, −14.4% | 0.355 → 0.541 | 1,743.4 → 1,674.8 (−3.9%) |
| 0.5 EA | Q17 | 1,519.2 → 1,228.0 | 1,518.4 → 1,226.3 | 1,587.4 → 1,510.5 (−4.8%) | +6.8%, −16.9% | 0.065 → 0.058 | 1,469.4 → 1,508.1 (+2.6%) |
| 0.5 EA | Q20 | 535.0 → 528.2 | 534.0 → 527.1 | 503.7 → 456.5 (−9.4%) | −35.0%, +18.8% | 0.102 → 0.090 | 864.5 → 769.0 (−11.0%) |

## Spill and memory

Tracked peaks, peak live spill and cumulative spill writes are in bytes. Allocations are process-wide managed deltas from the worker GC counters for the separate profiles. RSS here is the worker lifetime high-water mark. GC shows pause time and Gen 2 collections. Tracked memory excludes some managed and native buffers.

| SF and order | Query | Peak tracked | Runs | Live spill | Written | Allocated MiB | GC ms | Gen 2 | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 AE | Q7 | 2,295,118 → 2,295,118 | 0 → 0 | 0 → 0 | 0 → 0 | 14.08 → 4.93 | 11.1 → 10.0 | 7.2 → 7.0 | 203.1 → 223.2 |
| 0.1 AE | Q9 | 3,751,932 → 3,757,936 | 32 → 16 | 7,439,104 → 5,172,368 | 10,585,472 → 5,172,368 | 41.67 → 27.61 | 25.5 → 22.9 | 14.2 → 12.5 | 260.7 → 240.7 |
| 0.1 AE | Q17 | 7,709,296 → 7,075,488 | 0 → 0 | 0 → 0 | 0 → 0 | 10.79 → 9.08 | 11.3 → 13.7 | 8.5 → 8.5 | 219.5 → 205.4 |
| 0.1 AE | Q20 | 3,717,296 → 3,717,296 | 3 → 3 | 884,688 → 884,688 | 884,688 → 884,688 | 9.30 → 9.11 | 4.4 → 3.5 | 4.8 → 4.2 | 202.4 → 203.7 |
| 0.1 EA | Q7 | 2,295,118 → 2,295,118 | 0 → 0 | 0 → 0 | 0 → 0 | 14.08 → 4.93 | 13.0 → 10.6 | 7.8 → 7.0 | 216.2 → 205.9 |
| 0.1 EA | Q9 | 3,728,896 → 3,757,936 | 32 → 16 | 7,524,560 → 5,172,368 | 10,585,464 → 5,172,368 | 41.80 → 27.63 | 28.1 → 20.6 | 14.0 → 12.5 | 240.4 → 250.8 |
| 0.1 EA | Q17 | 7,709,296 → 7,075,488 | 0 → 0 | 0 → 0 | 0 → 0 | 10.80 → 9.09 | 13.2 → 13.3 | 8.0 → 8.2 | 210.0 → 199.3 |
| 0.1 EA | Q20 | 3,717,296 → 3,717,296 | 3 → 3 | 884,688 → 884,688 | 884,688 → 884,688 | 9.28 → 9.29 | 4.6 → 4.3 | 4.2 → 4.8 | 202.2 → 205.5 |
| 0.25 AE | Q7 | 5,378,840 → 5,378,840 | 0 → 0 | 0 → 0 | 0 → 0 | 34.11 → 11.31 | 31.7 → 20.4 | 18.0 → 13.5 | 235.6 → 225.1 |
| 0.25 AE | Q9 | 5,485,225 → 4,646,878 | 48 → 32 | 18,811,432 → 12,933,680 | 26,383,396 → 12,933,680 | 101.29 → 68.26 | 63.4 → 65.1 | 36.5 → 32.0 | 270.0 → 283.2 |
| 0.25 AE | Q17 | 12,877,552 → 5,106,720 | 53 → 37 | 3,700,680 → 3,700,680 | 11,559,960 → 9,879,792 | 71.38 → 40.56 | 51.0 → 21.2 | 19.0 → 21.0 | 273.0 → 255.6 |
| 0.25 AE | Q20 | 3,766,488 → 3,766,488 | 8 → 8 | 2,522,064 → 2,522,064 | 2,522,064 → 2,522,064 | 21.40 → 21.41 | 10.2 → 10.8 | 11.5 → 11.0 | 235.3 → 219.3 |
| 0.25 EA | Q7 | 5,378,840 → 5,378,840 | 0 → 0 | 0 → 0 | 0 → 0 | 34.08 → 11.32 | 24.8 → 26.6 | 15.5 → 17.0 | 235.9 → 226.4 |
| 0.25 EA | Q9 | 5,465,554 → 4,646,878 | 48 → 32 | 18,825,788 → 12,933,680 | 26,383,460 → 12,933,680 | 101.17 → 68.23 | 52.7 → 60.7 | 33.0 → 32.5 | 283.6 → 273.2 |
| 0.25 EA | Q17 | 12,877,552 → 5,106,720 | 53 → 37 | 3,700,680 → 3,700,680 | 11,559,960 → 9,879,792 | 71.16 → 40.73 | 43.1 → 20.7 | 19.0 → 22.5 | 270.0 → 252.0 |
| 0.25 EA | Q20 | 3,766,488 → 3,766,488 | 8 → 8 | 2,522,064 → 2,522,064 | 2,522,064 → 2,522,064 | 21.42 → 21.43 | 10.9 → 10.2 | 13.0 → 13.5 | 223.3 → 225.3 |
| 0.5 AE | Q9 | 15,377,640 → 15,377,640 | 48 → 16 | 37,063,172 → 25,798,424 | 52,980,952 → 25,798,424 | 313.95 → 244.64 | 257.4 → 246.2 | 67.0 → 60.0 | 349.5 → 318.6 |
| 0.5 AE | Q17 | 13,076,720 → 5,125,120 | 131 → 115 | 8,170,488 → 8,170,488 | 37,367,856 → 34,026,272 | 134.17 → 86.25 | 72.5 → 31.6 | 43.8 → 43.0 | 261.5 → 237.4 |
| 0.5 AE | Q20 | 4,727,592 → 4,727,592 | 16 → 16 | 5,090,472 → 5,090,472 | 7,479,288 → 7,479,288 | 41.82 → 41.77 | 43.2 → 44.9 | 29.5 → 30.0 | 244.8 → 244.8 |
| 0.5 EA | Q9 | 15,377,640 → 15,377,640 | 48 → 16 | 37,083,552 → 25,798,424 | 52,981,064 → 25,798,424 | 313.77 → 244.65 | 267.1 → 265.3 | 68.5 → 59.0 | 358.4 → 339.2 |
| 0.5 EA | Q17 | 13,076,720 → 5,125,120 | 131 → 115 | 8,170,488 → 8,170,488 | 37,367,856 → 34,026,272 | 133.98 → 86.55 | 99.0 → 32.4 | 44.8 → 44.8 | 277.1 → 239.7 |
| 0.5 EA | Q20 | 4,727,592 → 4,727,592 | 16 → 16 | 5,090,472 → 5,090,472 | 7,479,288 → 7,479,288 | 41.76 → 41.80 | 40.1 → 43.6 | 29.8 → 30.0 | 254.8 → 240.1 |

Q9 wrote about half as many bytes across all three scales. At SF 0.5 the smaller pair build also changed how many partitions the later order build used. Q9's tracked peak at that scale stayed flat, and warm time rose 2.5% in AE and fell 13.1% in EA. Q17 avoided 16 runs at both spill scales. At SF 0.25 its peak tracked state fell from 12.88 MB to 5.11 MB and CPU fell 23.3% and 22.2%. At SF 0.5 CPU fell 9.5% in AE and rose 2.6% in EA.

Q20 kept the same runs and byte counts, including 8 runs at SF 0.25 and 16 at SF 0.5. The timing controls moved in opposite directions at both larger scales. No change to its aggregate or to storage limits is warranted by this comparison.

## Q7 selection

A second SF 0.1 comparison ran Q7 alone on a different four-CPU set. Each leg used one session with 32 warm calls and six separate profiles. Repeat changes compare the two legs of the same build in chronological order. Join and scan times are summed exclusive operator times per profile. The membership check moves work from the join to the scan.

| Order | Warm | Warm pairs | Repeats A, second build | Session total | CPU | Scan | Join chain | Allocated MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 AA | 73.1 → 67.2 (−8.0%) | +4.4%, −18.7% | +15.6%, −10.0% | 2,697.8 → 2,520.5 (−6.6%) | 107.1 → 101.9 (−4.8%) | 44.5 → 33.4 | 24.3 → 28.7 | 14.02 → 14.02 |
| 0.1 AE | 75.6 → 68.3 (−9.7%) | −15.4%, −3.7% | −3.6%, +9.8% | 2,690.3 → 2,501.5 (−7.0%) | 107.5 → 98.8 (−8.1%) | 36.8 → 34.4 | 27.9 → 24.3 | 14.02 → 4.92 |
| 0.1 EA | 74.6 → 70.5 (−5.6%) | −1.2%, −9.8% | +5.7%, −3.5% | 2,636.5 → 2,534.4 (−3.9%) | 104.9 → 100.7 (−4.0%) | 44.9 → 38.9 | 21.5 → 27.7 | 14.02 → 4.93 |

All four adjacent Q7 pairs in the longer run favored E, but the 5.6% improvement in EA was smaller than the 8.0% unchanged-wheel difference. The short selected runs at SF 0.1 moved from a 21.3% loss to a 16.5% gain when reversed. At SF 0.25 the direction reversed again. Keep the selection for its 65–67% lower allocation. There is no consistent drop in peak worker RSS.

## Repeated worker actions

SF 0.1 used one worker per mode and leg. Q7 ran 24 calls and Q9 ran 16. First pull and cold elapsed refer to the first action. Warm excludes that call. Session time sums all actions, CPU sums worker deltas inside those actions, and allocation and GC include worker startup through the final diagnostic request. RSS is peak worker residency through the last action.

| Query | Order | Mode | First pull | Cold | Warm | Last ten change | Session | CPU | Allocated MiB | GC ms | Gen 2 | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q7 | AA | fresh | 262.4 → 250.9 | 264.3 → 252.7 | 78.1 → 85.6 (+9.6%) | +7.0% | 2,239.6 → 2,258.7 (+0.9%) | 2,575.0 → 2,750.0 (+6.8%) | 346.8 → 346.8 | 225.0 → 233.3 | 183.0 → 186.5 | 236.5 → 213.7 |
| Q7 | AA | prestarted | 249.7 → 213.5 | 250.7 → 214.5 | 90.6 → 92.7 (+2.4%) | +0.3% | 2,398.9 → 2,456.6 (+2.4%) | 2,775.0 → 2,855.0 (+2.9%) | 346.7 → 346.7 | 240.1 → 234.4 | 187.0 → 187.0 | 212.1 → 234.1 |
| Q7 | AE | fresh | 247.4 → 267.8 | 248.8 → 270.0 | 74.8 → 69.5 (−7.1%) | +3.8% | 2,000.0 → 1,917.7 (−4.1%) | 2,770.0 → 2,495.0 (−9.9%) | 346.9 → 128.6 | 244.9 → 225.3 | 183.0 → 179.0 | 224.3 → 235.6 |
| Q7 | AE | prestarted | 196.7 → 202.7 | 198.0 → 203.8 | 83.5 → 69.9 (−16.3%) | −19.8% | 2,129.2 → 1,897.3 (−10.9%) | 2,805.0 → 2,550.0 (−9.1%) | 347.0 → 128.7 | 248.6 → 222.5 | 185.0 → 185.5 | 230.6 → 234.3 |
| Q7 | EA | fresh | 238.7 → 254.2 | 239.9 → 255.7 | 68.5 → 73.2 (+6.9%) | −0.4% | 1,868.8 → 1,924.2 (+3.0%) | 2,450.0 → 2,475.0 (+1.0%) | 346.7 → 128.6 | 232.4 → 225.8 | 180.5 → 181.0 | 229.2 → 219.1 |
| Q7 | EA | prestarted | 210.0 → 214.4 | 210.8 → 215.3 | 73.7 → 63.9 (−13.3%) | −15.8% | 1,945.0 → 1,754.8 (−9.8%) | 2,665.0 → 2,315.0 (−13.1%) | 346.7 → 128.7 | 243.9 → 212.1 | 185.0 → 175.0 | 227.6 → 240.2 |
| Q9 | AA | fresh | 341.1 → 316.8 | 342.9 → 319.1 | 218.4 → 231.8 (+6.1%) | +0.9% | 3,696.9 → 3,915.5 (+5.9%) | 4,785.0 → 4,985.0 (+4.2%) | 671.5 → 671.2 | 289.1 → 277.8 | 229.5 → 233.5 | 276.0 → 282.6 |
| Q9 | AA | prestarted | 261.5 → 330.9 | 262.3 → 332.6 | 216.5 → 243.1 (+12.3%) | +6.8% | 3,585.8 → 4,003.8 (+11.7%) | 4,830.0 → 4,845.0 (+0.3%) | 671.6 → 671.9 | 280.4 → 290.2 | 233.0 → 234.0 | 262.5 → 253.1 |
| Q9 | AE | fresh | 354.9 → 331.5 | 356.1 → 333.3 | 255.0 → 177.3 (−30.5%) | −28.7% | 4,091.7 → 2,974.0 (−27.3%) | 5,660.0 → 4,055.0 (−28.4%) | 673.5 → 447.5 | 329.9 → 285.3 | 231.0 → 201.0 | 277.1 → 266.7 |
| Q9 | AE | prestarted | 298.4 → 276.5 | 299.3 → 277.3 | 219.5 → 172.8 (−21.3%) | −14.8% | 3,719.5 → 2,821.2 (−24.2%) | 4,735.0 → 3,800.0 (−19.7%) | 671.0 → 447.5 | 318.8 → 276.4 | 228.5 → 200.0 | 260.1 → 266.1 |
| Q9 | EA | fresh | 331.1 → 295.4 | 332.5 → 297.2 | 230.4 → 194.8 (−15.4%) | −19.4% | 3,696.8 → 3,122.1 (−15.5%) | 5,095.0 → 4,105.0 (−19.4%) | 672.3 → 447.6 | 304.5 → 268.1 | 232.0 → 201.5 | 262.2 → 256.3 |
| Q9 | EA | prestarted | 288.0 → 269.1 | 289.8 → 270.4 | 229.1 → 174.3 (−23.9%) | −28.2% | 3,655.2 → 2,894.7 (−20.8%) | 5,035.0 → 3,940.0 (−21.7%) | 670.4 → 447.5 | 301.2 → 269.0 | 231.5 → 196.5 | 280.0 → 266.2 |

For Q9 the session CPU reduction of 19.4–28.4% exceeds the unchanged comparisons in both modes. Prestarted Q7 sessions finished 9.8–10.9% sooner. Fresh Q7 session time moved from a 4.1% gain to a 3.0% loss. Startup, GC and scheduling are included in elapsed time and can obscure the change in work.

## All 22 queries

Each leg ran one cold call, two warm calls and a separate profile per query. Totals sum per-query medians. The tables below report each query separately to expose regressions. Serial is a control for the bounded changes. Initial AA used a different CPU set. The second AA used the same placement as AE and EA and supplies the individual controls below.

| Mode | Order | Warm sum | Cold sum | CPU sum | Allocation MiB | Written bytes |
| --- | --- | --- | --- | --- | --- | --- |
| Serial | Initial AA | 977.7 → 976.4 (−0.1%) | 4,654.6 → 4,670.0 (+0.3%) | 981.1 → 971.3 (−1.0%) | 189.9 → 189.6 | 0 → 0 |
| Serial | AA | 995.9 → 995.0 (−0.1%) | 4,794.8 → 4,825.1 (+0.6%) | 996.3 → 998.9 (+0.3%) | 189.6 → 189.5 | 0 → 0 |
| Serial | AE | 1,029.6 → 1,054.2 (+2.4%) | 4,919.6 → 5,003.3 (+1.7%) | 1,049.0 → 1,045.6 (−0.3%) | 189.6 → 189.6 | 0 → 0 |
| Serial | EA | 1,006.3 → 1,046.5 (+4.0%) | 4,813.6 → 4,953.3 (+2.9%) | 999.0 → 1,022.2 (+2.3%) | 189.7 → 192.2 | 0 → 0 |
| Bounded | Initial AA | 1,633.5 → 1,869.3 (+14.4%) | 5,086.2 → 5,340.5 (+5.0%) | 2,109.4 → 2,174.7 (+3.1%) | 262.9 → 262.3 | 27,575,572 → 27,575,604 |
| Bounded | AA | 1,639.5 → 1,591.0 (−3.0%) | 5,161.6 → 5,163.9 (+0.0%) | 2,169.3 → 2,054.3 (−5.3%) | 262.3 → 262.7 | 27,575,596 → 27,575,604 |
| Bounded | AE | 1,688.5 → 1,625.7 (−3.7%) | 5,349.9 → 5,258.5 (−1.7%) | 2,236.7 → 2,004.0 (−10.4%) | 261.6 → 237.6 | 27,575,600 → 22,162,480 |
| Bounded | EA | 1,588.8 → 1,529.0 (−3.8%) | 5,327.9 → 5,159.7 (−3.2%) | 2,158.8 → 1,940.2 (−10.1%) | 262.7 → 238.1 | 27,575,540 → 22,162,480 |

### Bounded by query

| Query | AA warm | AE warm | EA warm | AA CPU | AE CPU | EA CPU | AE cold | EA cold |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q1 | +4.2% | +7.4% | +4.5% | +3.5% | +5.2% | −12.8% | −5.3% | +7.0% |
| Q2 | −1.4% | +0.8% | −4.1% | −4.9% | +2.6% | −4.5% | +8.7% | −5.9% |
| Q3 | −3.2% | −2.9% | −10.1% | −7.7% | −10.9% | +3.1% | −0.5% | +2.2% |
| Q4 | +14.1% | −14.6% | +4.3% | −16.1% | −12.3% | −8.2% | −1.5% | −3.7% |
| Q5 | +24.1% | −3.4% | +8.3% | +0.6% | −7.1% | −1.0% | +3.0% | −9.1% |
| Q6 | +2.9% | +31.0% | +16.1% | −15.6% | +7.6% | −4.5% | −3.7% | +0.6% |
| Q7 | +5.1% | +3.1% | +2.8% | −15.3% | +2.3% | −16.4% | +13.0% | +0.2% |
| Q8 | −12.6% | −1.9% | +25.6% | +2.0% | +1.7% | −1.8% | −6.0% | +7.0% |
| Q9 | +6.5% | −23.1% | −13.2% | −6.6% | −16.0% | −28.1% | −10.1% | −8.5% |
| Q10 | −15.7% | −2.2% | +4.4% | −25.6% | −8.8% | −23.0% | −2.5% | −9.5% |
| Q11 | −2.5% | +2.3% | +7.8% | +2.0% | +14.4% | −9.4% | −7.7% | +2.7% |
| Q12 | +1.8% | −4.8% | −11.3% | +20.3% | −6.7% | +13.2% | −4.2% | −5.2% |
| Q13 | +2.4% | −5.9% | −9.7% | +1.7% | −22.3% | −7.4% | −0.2% | −0.3% |
| Q14 | −12.4% | +6.6% | −2.0% | −6.4% | +1.7% | +0.2% | −7.4% | +2.0% |
| Q15 | +5.5% | −19.5% | +3.8% | −0.2% | −9.8% | −6.0% | −2.1% | −0.4% |
| Q16 | −9.7% | +18.5% | −1.7% | +11.3% | +5.8% | −3.4% | −1.4% | +0.4% |
| Q17 | −13.3% | −3.1% | −18.0% | −8.5% | −8.6% | −24.1% | +1.2% | +3.3% |
| Q18 | −2.5% | −10.9% | −7.1% | −7.3% | −40.7% | +2.3% | −2.1% | −16.2% |
| Q19 | +12.7% | −17.1% | −11.8% | +8.9% | −14.1% | −1.6% | −5.4% | −1.2% |
| Q20 | −21.0% | −5.9% | −10.1% | +1.9% | −4.7% | −11.2% | −4.9% | −14.8% |
| Q21 | −11.8% | +5.4% | −8.0% | −5.9% | −6.8% | −5.3% | +3.1% | −2.1% |
| Q22 | −5.3% | +2.1% | +5.4% | −1.6% | +10.1% | −2.7% | +0.2% | −4.8% |

### Serial by query

| Query | AA warm | AE warm | EA warm | AA CPU | AE CPU | EA CPU | AE cold | EA cold |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q1 | +0.1% | +4.3% | +4.7% | +0.1% | +2.6% | +6.8% | +3.0% | +12.8% |
| Q2 | −0.0% | −3.2% | +27.5% | +0.1% | +1.0% | +8.8% | +1.6% | +2.3% |
| Q3 | −2.6% | +0.2% | +7.2% | −2.0% | −1.2% | −10.8% | −2.0% | +6.5% |
| Q4 | −1.1% | −1.4% | +23.1% | −2.2% | +1.7% | +10.4% | +2.6% | +6.2% |
| Q5 | −1.5% | +3.9% | +3.8% | −0.9% | +1.6% | +3.7% | +2.4% | −3.4% |
| Q6 | +3.3% | +6.6% | −9.5% | +1.4% | −1.4% | −0.5% | +10.9% | −2.2% |
| Q7 | +1.5% | +4.3% | +13.6% | +4.0% | +9.3% | +5.8% | −0.5% | +2.5% |
| Q8 | +2.5% | +3.1% | +12.7% | −2.0% | +4.3% | +11.7% | +15.2% | +7.3% |
| Q9 | −1.5% | +7.3% | −0.9% | −2.2% | +3.3% | +4.1% | +2.3% | +5.2% |
| Q10 | −4.2% | +3.4% | −1.0% | +2.5% | −2.1% | +0.9% | +4.7% | −2.9% |
| Q11 | +2.7% | −1.1% | +0.1% | +5.5% | −2.3% | +3.8% | +1.6% | +2.0% |
| Q12 | +2.5% | +1.4% | −0.6% | +0.3% | −7.3% | −0.1% | +0.5% | +3.4% |
| Q13 | +0.1% | +8.1% | −2.4% | −1.0% | +7.9% | +0.7% | −5.1% | −1.1% |
| Q14 | +0.4% | +3.4% | +3.6% | +0.4% | +4.1% | +5.1% | +0.5% | +1.2% |
| Q15 | +1.0% | −9.3% | +9.5% | +6.3% | +3.0% | +9.7% | +1.8% | +12.4% |
| Q16 | +0.1% | −5.1% | +7.9% | +1.6% | −2.2% | +5.0% | −1.7% | +5.8% |
| Q17 | −2.4% | +3.5% | −1.8% | −1.5% | −7.2% | +3.3% | +3.4% | +0.4% |
| Q18 | −0.0% | −2.5% | +1.4% | −5.5% | −9.2% | −2.6% | −1.3% | +2.9% |
| Q19 | +1.5% | +3.6% | +1.7% | +0.6% | −4.5% | −3.4% | −5.2% | −2.5% |
| Q20 | −1.5% | +1.8% | +22.3% | +1.2% | −0.9% | −4.5% | +4.1% | +6.6% |
| Q21 | −1.7% | −3.6% | +1.5% | +2.5% | −3.0% | −6.3% | −3.1% | −1.6% |
| Q22 | +4.2% | +7.9% | −7.8% | +3.6% | −0.0% | +18.4% | +2.2% | +2.7% |

Q9 warm time fell 23.1% and 13.2% in the bounded suite. Its CPU fell 16.0% and 28.1%. Q7 warm time rose 3.1% and 2.8% there. The larger bounded loss was Q6 at 31.0% and 16.1%. One adjacent pair alone rose 81.9%. Serial warm and cold totals rose in both orders despite a 0.1% same-placement warm control difference. The new membership checks are inactive in serial mode. Shared scan and projection machinery, compilation and scheduling still need to be distinguished.

For prioritization, we also compared E with the DuckDB reference calls in the same four candidate legs, averaging per-leg medians. Both produced Python rows. DuckDB ran in process with a 512 MB limit and one or four threads. RePark included worker transport and had different memory limits. The largest bounded warm gaps were Q21 (+143.7 ms), Q10 (+112.2 ms) and Q9 (+111.2 ms). The largest bounded cold gaps were Q21 (+326.8 ms), Q10 (+276.9 ms) and Q9 (+269.9 ms). Serial warm gaps were largest for Q19 (+48.9 ms) and Q1 (+44.9 ms). Serial cold gaps were largest for Q8 (+244.4 ms) and Q10 (+233.4 ms).

## Follow-up on individual regressions

The short suite showed warm regressions in both orders for these workloads. We repeated them with the same limits on separate CPU sets. Bounded checks used two sessions per leg and nine warm calls per session. Serial used one session per leg and six warm calls. Both used three separate profiles per query and leg, with the query list reversed in EA.

| Bounded | AA warm | AE warm | EA warm | AE pairs | EA pairs | AA CPU | AE CPU | EA CPU |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q1 | +4.0% | 73.5 → 77.3 (+5.2%) | 80.1 → 79.6 (−0.6%) | +11.9%, −1.0% | −5.1%, +4.2% | −7.0% | −7.0% | +3.5% |
| Q6 | −1.4% | 40.9 → 42.0 (+2.7%) | 41.9 → 44.8 (+7.1%) | +5.1%, +0.3% | +9.3%, +4.9% | −6.8% | +4.4% | −1.2% |
| Q7 | +3.3% | 65.8 → 64.0 (−2.8%) | 66.4 → 66.0 (−0.5%) | +5.8%, −10.9% | +0.7%, −1.8% | −3.6% | −3.0% | −10.6% |
| Q11 | −2.8% | 35.5 → 34.1 (−3.9%) | 34.9 → 34.7 (−0.4%) | −5.8%, −1.7% | −0.6%, −0.3% | +1.3% | −2.1% | +11.0% |
| Q22 | +6.5% | 37.8 → 37.2 (−1.5%) | 38.5 → 37.8 (−1.8%) | −5.4%, +2.6% | +3.8%, −6.8% | −9.7% | −8.1% | −0.7% |

| Serial | AA warm | AE warm | EA warm | AE pairs | EA pairs | AA CPU | AE CPU | EA CPU |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q1 | +0.7% | 68.8 → 68.1 (−1.1%) | 68.7 → 68.4 (−0.4%) | −0.7%, −1.5% | −0.9%, +0.1% | +2.3% | −1.3% | −3.1% |
| Q3 | −0.6% | 38.1 → 37.6 (−1.3%) | 38.0 → 37.9 (−0.3%) | −0.2%, −2.4% | −1.8%, +1.2% | −1.2% | −5.6% | −1.3% |
| Q5 | +0.2% | 37.5 → 37.2 (−0.7%) | 38.1 → 36.7 (−3.9%) | +1.0%, −2.4% | −2.9%, −4.8% | +1.7% | −1.6% | −3.4% |
| Q7 | −1.4% | 43.6 → 43.3 (−0.7%) | 44.6 → 43.3 (−2.9%) | +0.2%, −1.5% | −3.9%, −2.0% | −1.1% | −2.4% | −4.2% |
| Q8 | +0.7% | 53.4 → 53.4 (+0.1%) | 54.1 → 52.7 (−2.6%) | +0.9%, −0.7% | −1.9%, −3.2% | +1.7% | +0.5% | −1.3% |
| Q14 | +1.6% | 33.0 → 32.8 (−0.5%) | 33.5 → 32.8 (−2.2%) | −1.8%, +0.8% | +1.6%, −5.7% | +2.3% | +0.8% | −4.0% |
| Q19 | +1.9% | 65.8 → 65.0 (−1.3%) | 65.5 → 64.6 (−1.3%) | −1.5%, −1.0% | +0.0%, −2.7% | +0.1% | −0.9% | −4.1% |
| Q20 | −1.0% | 39.9 → 38.8 (−2.8%) | 40.1 → 40.1 (−0.1%) | −6.0%, +0.3% | +8.0%, −7.4% | +1.4% | −0.7% | −4.0% |

None of the eight serial slowdowns recurred in both follow-ups. Q6 was the only bounded warm loss in both follow-up orders. The differences arose before the first batch. Conversion took about 0.06 ms. Profiles showed a filtered aggregate and projection without a join. CPU moved in opposite directions.

We repeated Q6 alone after the other test jobs finished, with one cold call, 32 warm calls and six profiles per leg on the same four CPUs as the five-query check.

| Order | Warm | Warm pairs | Warm first pull | Warm Python | CPU | Allocation MiB | GC ms | Scan pipeline |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 AA | 41.1 → 43.4 (+5.5%) | +3.1%, +7.8% | 40.8 → 43.0 | 0.055 → 0.055 | 53.0 → 52.5 (−0.9%) | 0.298 → 0.298 | 5.5 → 5.5 | 8.9 → 9.1 |
| 0.1 AE | 40.8 → 41.5 (+1.7%) | +1.3%, +2.1% | 40.3 → 41.2 | 0.056 → 0.055 | 51.8 → 54.3 (+4.9%) | 0.298 → 0.298 | 5.3 → 5.5 | 10.3 → 10.2 |
| 0.1 EA | 40.3 → 40.8 (+1.3%) | +3.7%, −1.0% | 39.9 → 40.4 | 0.054 → 0.056 | 53.9 → 54.8 (+1.6%) | 0.298 → 0.298 | 5.8 → 5.6 | 11.8 → 9.6 |

The isolated Q6 differences narrowed to 1.7% and 1.3%, within the 5.5% unchanged-wheel difference. Keep Q6 on the watch list. Compare first-batch latency against reader queue time and worker scheduling under the same load before attributing the mixed-workload result to the scan.

## Implementation trials

B narrowed both builds. C delayed a filtered text lookup until after a second fact key join. D tested any available direct integer index before gathering. The table compares each independent change with its immediate control. B used one session, six warm calls and three profiles at SF 0.1, then four warm calls and two profiles at SF 0.25. C and D used two sessions with nine warm calls each and four profiles at SF 0.1, then one session with seven warm calls and three profiles at SF 0.25.

| SF | Order | Query | Warm | Warm pairs | CPU | Allocation MiB | Writes |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 | AB | Q7 | 60.3 → 57.3 (−5.1%) | −15.1%, +6.2% | −11.3% | 14.02 → 14.02 | 0 → 0 |
| 0.1 | AB | Q9 | 198.3 → 175.9 (−11.3%) | −12.2%, −10.3% | −31.8% | 41.74 → 27.68 | 10,585,492 → 5,172,368 |
| 0.1 | AB | Q17 | 102.5 → 106.1 (+3.5%) | +13.2%, −5.8% | −10.0% | 10.90 → 9.09 | 0 → 0 |
| 0.1 | AB | Q20 | 51.7 → 54.5 (+5.4%) | +0.6%, +10.1% | +24.4% | 9.14 → 9.45 | 884,688 → 884,688 |
| 0.1 | BA | Q7 | 68.5 → 62.7 (−8.5%) | −4.8%, −11.5% | −5.1% | 14.03 → 14.03 | 0 → 0 |
| 0.1 | BA | Q9 | 221.0 → 184.9 (−16.3%) | −17.9%, −15.0% | −16.9% | 41.64 → 27.61 | 10,585,460 → 5,172,368 |
| 0.1 | BA | Q17 | 116.9 → 92.1 (−21.3%) | −21.6%, −20.9% | −19.6% | 10.80 → 9.09 | 0 → 0 |
| 0.1 | BA | Q20 | 49.7 → 51.1 (+2.8%) | +5.0%, +0.5% | +5.4% | 9.14 → 9.43 | 884,688 → 884,688 |
| 0.25 | AB | Q9 | 507.6 → 438.8 (−13.6%) | −1.3%, −23.2% | +1.2% | 101.21 → 68.34 | 26,383,356 → 12,933,680 |
| 0.25 | AB | Q17 | 757.1 → 504.9 (−33.3%) | −24.1%, −40.9% | −20.6% | 71.50 → 40.55 | 11,559,960 → 9,879,792 |
| 0.25 | BA | Q9 | 521.0 → 331.4 (−36.4%) | −35.7%, −37.1% | −15.9% | 101.20 → 68.40 | 26,383,404 → 12,933,680 |
| 0.25 | BA | Q17 | 521.0 → 609.9 (+17.1%) | −4.4%, +33.5% | +19.1% | 71.14 → 40.66 | 11,559,960 → 9,879,792 |
| 0.1 | BC | Q7 | 69.6 → 60.9 (−12.4%) | −13.4%, −11.5% | −7.9% | 14.03 → 13.60 | 0 → 0 |
| 0.1 | CB | Q7 | 62.5 → 62.4 (−0.3%) | −0.2%, −0.3% | +1.6% | 14.02 → 13.60 | 0 → 0 |
| 0.25 | BC | Q7 | 125.0 → 146.3 (+17.1%) | +63.5%, −22.7% | −10.2% | 34.11 → 33.03 | 0 → 0 |
| 0.25 | CB | Q7 | 123.1 → 121.5 (−1.3%) | +25.2%, −19.7% | −12.9% | 34.08 → 33.03 | 0 → 0 |
| 0.1 | BD | Q7 | 61.4 → 69.3 (+12.8%) | +16.8%, +9.0% | +13.2% | 14.02 → 4.93 | 0 → 0 |
| 0.1 | DB | Q7 | 62.3 → 55.2 (−11.4%) | −11.4%, −11.4% | −9.0% | 14.02 → 4.93 | 0 → 0 |
| 0.25 | BD | Q7 | 130.6 → 144.1 (+10.3%) | +7.5%, +13.7% | −7.2% | 34.55 → 11.32 | 0 → 0 |
| 0.25 | DB | Q7 | 129.1 → 112.2 (−13.1%) | −12.6%, −13.7% | −16.1% | 34.09 → 11.32 | 0 → 0 |

Delaying the text lookup saved about 3% in allocations, but SF 0.25 warm time rose 17.1% in BC. That ordering change was discarded. D cut allocation substantially, but its time changes reversed in DB. E restricts the extra membership test to a complete sparse map with at most half the original row count in distinct keys and compacts the existing selection in place.

## Verification

Across these runs, 546 paired query comparisons passed output hash and typed schema checks with 6,704 timed calls, 1,952 separate profiles and 960 additional verified worker actions. Input fingerprints agreed by table and scale. Every profile finished with zero tracked memory and live spill. Worker sessions retained their process identity and left no spill files.

The [grouped cases](../../tests/RePark.Tests/GroupedJoinFilterTests.cs) cover overflow, nulls, count semantics, duplicate keys and cleanup. The [Parquet cases](../../tests/RePark.Tests/ParquetJoinFilterTests.cs) cover column restoration, different key ordinals, partitioned builds, opt-outs and shared scans with different consumers. The final Release run passed 4,286 .NET tests. The installed wheel passed the native Iceberg check, all 495 benchmark tests and all 2,783 tests in the Python suite. The Python suite includes the benchmark tests.

The resource supervisor sampled a maximum of 874 MiB RSS for a single benchmark process tree, including generation and verification. Minimum effective available RAM was 92.5 GiB, with 56.8 GiB free in RAM-backed storage and 167.7 GiB free on the checkout filesystem during comparisons. These figures do not measure physical writes or durability.

## Reproduction

Use [RAM-backed analytical checks](ram-backed-analytical-checks.md) and the [handoff's `matrix` and `run_checked` helpers](../../docs/analytical-execution-handoff.md). Set `A`, `AA` and `E` to the Python executables for two separate installations of the baseline and one of the final wheel. Choose four available CPUs per comparison. Keep the same placement across orders. Use a fresh scratch directory and the same execution limits for each member of a pair.

```bash
bounded=(--mode parallel-spill --spill bounded)
compare_selected() {
    local name=$1 sf=$2 sessions=$3 warm=$4 profiles=$5 queries=$6 reverse=$7
    matrix "${name}base" "$A" "$AA" "$sf" "$sessions" "$warm" "$profiles" \
        "${bounded[@]}" --queries "${8:-$queries}" --schema-timings
    matrix "$name" "$A" "$E" "$sf" "$sessions" "$warm" "$profiles" \
        "${bounded[@]}" --queries "$queries" --schema-timings
    matrix "${name}rev" "$E" "$A" "$sf" "$sessions" "$warm" "$profiles" \
        "${bounded[@]}" --queries "$reverse" --schema-timings
}
compare_selected selected .1 2 7 4 7,9,17,20 20,17,9,7
compare_selected big .25 1 5 3 7,9,17,20 20,17,9,7 7,9,17
compare_selected half .5 1 3 2 9,17,20 20,17,9
compare_selected settle .1 1 32 6 7 7
compare_selected q6 .1 1 32 6 6 6
compare_selected check .1 2 9 3 1,6,7,11,22 22,11,7,6,1
for mode in serial parallel-spill; do
    args=(--mode serial)
    if [[ "$mode" == parallel-spill ]]; then args=("${bounded[@]}"); fi
    matrix "$mode-ae" "$A" "$E" .1 1 2 1 "${args[@]}"
    matrix "$mode-ea" "$E" "$A" .1 1 2 1 "${args[@]}"
    matrix "$mode-aa" "$A" "$AA" .1 1 2 1 "${args[@]}"
done

matrix one-aa "$A" "$AA" .1 1 6 3 --mode serial --queries 1,3,5,7,8,14,19,20 --schema-timings
matrix one-ae "$A" "$E" .1 1 6 3 --mode serial --queries 1,3,5,7,8,14,19,20 --schema-timings
matrix one-ea "$E" "$A" .1 1 6 3 --mode serial --queries 20,19,14,8,7,5,3,1 --schema-timings

cores=$(IFS=,; echo "${cpus[*]}")
worker_sessions() {
    local name=$1 left=$2 right=$3 query=$4 warm=$5 leg=0 interp
    for interp in "$left" "$right" "$right" "$left"; do
        leg=$((leg + 1))
        run_checked "$name-$leg" taskset -c "$cores" "$interp" \
            -m tools.benchmarks.tpch_cold_actions --query "$query" --scale-factor .1 \
            --runs 1 --warm-repeats "$warm" --batch-size 8192 --max-state-rows 32768 \
            --max-memory-bytes 67108864 --max-spill-bytes 1073741824 \
            --execution-parallelism 4 --parquet-parallelism 4 --worker-totals \
            --worker-residency --output "$scratch/$name-$leg.json"
    done
}
for q in 7 9; do
    warm=23
    if [[ "$q" == 9 ]]; then warm=15; fi
    worker_sessions "q$q-aa" "$A" "$AA" "$q" "$warm"
    worker_sessions "q$q-ae" "$A" "$E" "$q" "$warm"
    worker_sessions "q$q-ea" "$E" "$A" "$q" "$warm"
done
```
