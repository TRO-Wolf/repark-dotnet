# Sharing a filtered index with a grouped join

**Keep the shared Q20 index with the [row capacity check](#when-the-key-build-spills) and the [resident Q17 update](#direct-updates-to-resident-shards).** The [final wheel](#final-wheel) cut warm Q20 time by 24.9% and 33.4% at SF 0.25. The [earlier prestarted regression](compact-decimal-rows-and-counts.md#q20-over-40-calls) reversed in all four adjacent pairs. Across 40 calls prestarted workers finished 9.9–16.9% sooner. At all three scales Q20 wrote 16 fewer spill runs.

The [22-query bounded totals](#all-22-queries) fell 2.4% and 2.8%. Q7 warm latency and Q9 CPU rose in both orders. Shared-host variation was large, especially for CPU, first calls and resident Q17. Treat the individual timings as local measurements.

## Why the join changed

The [planner](../../src/RePark/Execution/JoinSequence.cs) used to build the index of all shipment groups before it read the qualifying part keys. It now builds the smaller key-only side first. The [chain filter](../../src/RePark/Execution/JoinChainFilter.cs) borrows that complete index on the fact rows and on the finished groups, even if the key has different column positions. The scan and decimal aggregation still run. No part-name assumption, table name or query number enters the decision.

The last join preserves duplicates. The [empty build path](../../src/RePark/Operators/Joins/JoinSpill.cs) evaluates unmatched groups so an overflow still raises an error. The [focused tests](../../tests/RePark.Tests/GroupedJoinFilterTests.cs) also exercise null keys and sums, cancellation, early disposal, repeat reads, opt-outs and a partitioned key build that cannot lend its index. See [planning limits](../../docs/join-planning.md#filtering-a-grouped-join-on-both-sides).

## Builds and comparisons

Installed Linux x64 Release wheels used SDK 11.0.100, Python 3.12, DuckDB 2.0.0 and the matching TPC-H extension. The input was generated Parquet. All test data, spill, environments, temporary source trees and build outputs lived on RAM-backed storage. Data tests used isolated loopback networking. No production data or credentials were used.

| Build | Revision | Wheel SHA-256 |
| --- | --- | --- |
| P | `f93c9cb`, before compact rows and counts | `7c5aaa7002bd5f66d553c638a02421a97bd7914a203bf8da9988ba66f6b6f2d8` |
| A | `392f834`, baseline | `4efa5b0a115ffc8c6e9ba9e314bbff39906f78895257c4889dfc1072445e0604` |
| C | `10ed516`, shared index | `2a4077bad1680572647f713c9410e77a0b4a33f6bb1fde721a2166ce4899fd08` |
| D | `1b87136`, direct shard updates | `3ec5e65906cd96375531f328aa1c268f8be219bd8da2ad4b18bdc901c9c5ad94` |
| E | `ba14729`, final row capacity check | `9463276de12614bf5597bf6eb40b76d03cceb948140312dab444bbbc1e44482f` |

Two letters give the starting order. AC runs A, C, C, A. CA runs C, A, A, C. Comparisons always read baseline → candidate. AA, CC and PP compare two installations of the same wheel. Pairs compare adjacent legs, normalized to the same direction. The two legs of each build contribute equally. Each leg uses the median for individual timed calls and for separate profile samples. A session total is the sum of timed calls, averaged across sessions. Negative changes mean lower values. Times are milliseconds.

Bounded runs used four pinned CPUs, four execution and Parquet workers, batches of 8,192, 32,768 state rows, 64 MiB tracked memory and a 1 GiB spill cap. Serial used one CPU and disabled spill. Affinity did not reserve hardware. Other test jobs ran concurrently on this host. Unchanged controls show substantial host variation. These are local regression checks, without timing gates.

## Q20 spill and memory

The grouped build counts below are the inputs to the composite hash join. The final result has 9, 37 and 86 rows respectively. The filter tests both inputs. At SF 0.25 it rejected 332,603 of 335,985 rows.

| SF | Line items | Filtered key rows | Grouped build rows | Runs | Peak spill bytes | Written bytes | Tracked peak bytes | Allocation MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.1 | 600,572 | 190 | 54,539 → 523 | 19 → 3 | 2,215,632 → 884,688 | 2,656,252 → 884,688 | 3,889,464 → 3,717,296 | 14.09 → 9.15 |
| 0.25 | 1,499,579 | 501 | 135,985 → 1,378 | 24 → 8 | 6,511,056 → 2,522,064 | 6,934,472 → 2,522,064 | 4,885,304 → 3,766,488 | 30.47 → 21.41 |
| 0.5 | 2,999,671 | 1,050 | 271,511 → 2,797 | 32 → 16 | 13,029,520 → 5,090,472 | 16,298,764 → 7,479,288 | 4,885,304 → 4,727,592 | 66.51 → 41.73 |

These are the first AC comparisons. Baseline bytes written varied slightly by partition. At SF 0.25, keeping the submitted order or disabling runtime filters on C restored the 24-run plan. The shared index only rejects groups after evaluating their sums.

## Q20 latency

Each leg used one cold call and three separate profiles. SF 0.25 used ten warm calls, six for AA. SF 0.5 used five. Cold includes the first action. Warm excludes it. CPU is worker process CPU per profiled action.

| SF and order | Cold | Warm | Warm pairs | Session | CPU |
| --- | ---: | ---: | ---: | ---: | ---: |
| 0.25 AA | 327.9 → 326.8 | 198.4 → 207.3 (+4.5%) | +14.8%, −5.4% | 1,488.4 → 1,516.4 (+1.9%) | 317.8 → 271.1 (−14.7%) |
| 0.25 AC | 378.4 → 338.7 | 215.2 → 167.8 (−22.0%) | −38.2%, +1.2% | 2,415.9 → 1,993.1 (−17.5%) | 313.8 → 222.0 (−29.3%) |
| 0.25 CA | 386.8 → 399.3 | 221.6 → 189.0 (−14.7%) | −5.5%, −22.7% | 2,647.1 → 2,324.0 (−12.2%) | 362.1 → 201.8 (−44.3%) |
| 0.5 AA | 601.0 → 600.9 | 592.5 → 547.5 (−7.6%) | −37.3%, +29.5% | 3,485.2 → 3,296.6 (−5.4%) | 909.9 → 847.6 (−6.8%) |
| 0.5 AC | 792.8 → 545.8 | 692.7 → 443.0 (−36.0%) | −42.0%, −29.2% | 4,271.2 → 2,941.1 (−31.1%) | 1,082.8 → 789.6 (−27.1%) |
| 0.5 CA | 642.3 → 703.2 | 597.5 → 518.4 (−13.2%) | −4.9%, −26.7% | 3,601.9 → 3,326.4 (−7.6%) | 999.6 → 574.6 (−42.5%) |

Warm Q20 improved in both orders at both scales. One SF 0.25 pair slowed by 1.2%. Unchanged SF 0.5 pairs swung from −37.3% to +29.5%. The resource reductions are more repeatable than the size of the latency improvement.

Schema arrival is inside the first pull. The interval between them includes blocking aggregation, merging and join construction. Python measures warm conversion. Join and scan are sums of exclusive operator times by name. GC is worker pause time. RSS is the worker process high-water mark in MiB. Allocation above covers the worker during the profile, including background threads. At SF 0.25 the shared index cut exclusive join time from 43–45 ms to 2–3 ms.

| SF and order | Cold schema | First pull | Warm pull | Python | Join chain | Scan pipeline | GC | RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.25 AC | 127.5 → 122.1 | 377.2 → 337.7 | 214.8 → 167.5 | 0.082 → 0.083 | 45.4 → 2.6 | 123.2 → 100.6 | 12.4 → 11.4 | 267.1 → 250.0 |
| 0.25 CA | 127.7 → 138.5 | 386.4 → 398.4 | 221.2 → 188.6 | 0.085 → 0.078 | 43.4 → 2.1 | 147.1 → 86.9 | 12.2 → 9.0 | 264.6 → 245.1 |
| 0.5 AC | 125.0 → 139.2 | 791.9 → 544.9 | 692.3 → 442.7 | 0.112 → 0.125 | 171.7 → 5.7 | 414.4 → 400.0 | 59.8 → 51.9 | 279.4 → 281.3 |
| 0.5 CA | 138.8 → 132.6 | 641.5 → 702.2 | 597.1 → 517.9 | 0.124 → 0.119 | 189.5 → 5.4 | 349.5 → 268.3 | 60.7 → 49.1 | 282.9 → 264.3 |

## Forty calls per worker

At SF 0.25 each leg ran one fresh worker and one prestarted by parsing. Each executed a first action and 39 warm calls. Every sample kept one process identity and finished with an empty spill directory. First pull covers the first action. CPU sums all action windows. Allocation, GC pauses and JIT time are process lifetime totals including startup. RSS is the highest sampled process peak. The worker totals come from separate diagnostics after timing.

| Order | Worker | First pull | Warm | Session | Session pairs | CPU |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| AA | fresh | 333.7 → 329.6 | 211.6 → 193.0 (−8.8%) | 8,513.6 → 7,961.7 (−6.5%) | −5.3%, −7.5% | 12,805.0 → 11,965.0 (−6.6%) |
| AA | prestarted | 300.2 → 271.9 | 209.6 → 206.7 (−1.4%) | 8,465.6 → 8,362.9 (−1.2%) | −2.1%, −0.4% | 12,235.0 → 12,530.0 (+2.4%) |
| AC | fresh | 376.1 → 322.2 | 238.3 → 193.9 (−18.6%) | 9,776.6 → 7,871.9 (−19.5%) | −19.2%, −19.8% | 14,290.0 → 11,820.0 (−17.3%) |
| AC | prestarted | 336.2 → 300.4 | 207.5 → 178.1 (−14.2%) | 8,654.1 → 7,473.9 (−13.6%) | −11.6%, −15.6% | 12,745.0 → 11,220.0 (−12.0%) |
| CA | fresh | 344.6 → 321.4 | 210.6 → 179.5 (−14.8%) | 8,594.9 → 7,553.4 (−12.1%) | −16.8%, −7.1% | 12,900.0 → 11,595.0 (−10.1%) |
| CA | prestarted | 314.8 → 269.5 | 196.9 → 179.6 (−8.7%) | 8,145.7 → 7,334.4 (−10.0%) | −10.3%, −9.6% | 12,155.0 → 11,085.0 (−8.8%) |

| Order | Worker | Allocation MiB | GC | Gen 2 collections | JIT | RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| AA | fresh | 1,236.8 → 1,236.1 | 389.7 → 346.2 | 529.5 → 509.5 | 2,720.9 → 2,643.5 | 299.1 → 288.6 |
| AA | prestarted | 1,236.6 → 1,236.8 | 349.9 → 378.0 | 521.0 → 533.5 | 2,678.4 → 2,653.4 | 282.0 → 288.2 |
| AC | fresh | 1,236.6 → 874.1 | 450.7 → 443.6 | 530.0 → 513.0 | 3,434.1 → 2,634.2 | 269.8 → 281.1 |
| AC | prestarted | 1,236.8 → 874.8 | 409.8 → 411.4 | 519.5 → 510.5 | 2,834.6 → 2,574.6 | 283.7 → 274.6 |
| CA | fresh | 1,236.8 → 873.7 | 400.1 → 415.8 | 520.5 → 498.0 | 2,857.1 → 2,329.6 | 286.0 → 278.6 |
| CA | prestarted | 1,236.6 → 874.2 | 393.9 → 381.4 | 516.5 → 493.5 | 2,760.6 → 2,264.7 | 287.7 → 274.7 |

All eight adjacent session comparisons favored C. Prestarted CPU fell 12.0% and 8.8%. The prestarted pause total rose by 1.6 ms in AC. Fresh peak RSS rose 11.3 MiB in AC and fell 7.4 MiB in CA. Shorter sessions did not consistently reduce pauses or peak residency.

## Q17 controls

The grouped join optimization did not apply to Q17. At SF 0.25 both builds wrote 11,559,960 bytes in 53 runs with a 3,700,680-byte peak. At SF 0.5 both wrote 37,367,856 bytes in 131 runs with an 8,170,488-byte peak.

| SF and order | Cold | Warm | Warm pairs | Session | CPU |
| --- | ---: | ---: | ---: | ---: | ---: |
| 0.25 AA | 617.2 → 594.0 | 717.2 → 622.4 (−13.2%) | −25.9%, +1.2% | 4,755.9 → 4,475.1 (−5.9%) | 1,276.9 → 1,127.6 (−11.7%) |
| 0.25 AC | 713.4 → 696.1 | 720.3 → 711.8 (−1.2%) | −8.9%, +7.4% | 7,758.9 → 7,868.5 (+1.4%) | 686.6 → 650.3 (−5.3%) |
| 0.25 CA | 822.5 → 786.0 | 726.3 → 833.5 (+14.7%) | +14.2%, +15.3% | 8,377.8 → 8,455.9 (+0.9%) | 730.5 → 745.8 (+2.1%) |
| 0.5 AA | 1,131.1 → 1,145.7 | 1,205.0 → 1,165.5 (−3.3%) | +9.0%, −13.9% | 7,546.2 → 7,541.6 (−0.1%) | 1,328.7 → 1,289.6 (−2.9%) |
| 0.5 AC | 1,536.5 → 1,420.0 | 1,425.2 → 1,241.7 (−12.9%) | −18.3%, −6.3% | 8,838.1 → 8,474.6 (−4.1%) | 1,282.6 → 1,518.7 (+18.4%) |
| 0.5 CA | 1,565.0 → 1,719.8 | 1,411.4 → 1,356.4 (−3.9%) | −4.2%, −3.6% | 8,673.8 → 8,932.6 (+3.0%) | 1,475.1 → 1,413.4 (−4.2%) |

The SF 0.25 reverse warm median rose 14.7% with total session time up 0.9%. At SF 0.5 one order raised CPU by 18.4% and the other lowered it by 4.2%. Keep the spill checks and investigate resident scheduling separately.

## Individual regression checks

At SF 0.1, AA, AC and CA used two seven-call sessions and three profiles per leg. PC, CP and PP revisited the build before the compact rows change using one 17-call session and five profiles. Each cell below is the change in warm median. The last column measures CPU for separate Q17 profiles.

| Order | Q1 | Q7 | Q10 | Q14 | Q16 | Q17 | Q20 | Q17 CPU |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| AA | +1.1% | +2.0% | −19.3% | +3.0% | +2.5% | +5.8% | −3.2% | +48.1% |
| CA | +5.0% | +1.0% | +4.9% | +1.7% | −7.7% | +48.2% | −20.1% | +113.7% |
| AC | +6.0% | +3.2% | +9.8% | +3.3% | −19.4% | +11.6% | −13.5% | +8.5% |
| PP | — | −2.0% | +12.1% | +6.1% | +15.1% | +16.2% | — | −12.6% |
| PC | — | −8.7% | +7.1% | −4.7% | +1.2% | −17.8% | — | +33.8% |
| CP | — | +32.9% | +8.7% | +0.3% | +5.5% | −1.6% | — | +61.5% |

Q16 warm latency fell in both short comparisons. Q7, Q14 and Q16 changed direction or fell within unchanged-wheel variation across longer sessions. Warm Q10 rose against A and P. The same P wheel also varied by 12.1%. No one operator explains this consistently. Scan timing does not isolate the discount expression.

| Order | Q10 session | CPU | Join chain | Aggregate | Scan pipeline | GC |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| AA | 1,379.8 → 1,347.3 (−2.4%) | 279.7 → 248.8 (−11.1%) | 85.5 → 65.2 | 83.4 → 79.4 | 45.3 → 39.2 | 18.6 → 20.6 |
| CA | 1,500.7 → 1,553.8 (+3.5%) | 289.3 → 254.4 (−12.1%) | 89.9 → 64.9 | 92.4 → 85.5 | 40.1 → 56.0 | 21.1 → 22.7 |
| AC | 1,376.9 → 1,410.8 (+2.5%) | 230.7 → 283.6 (+22.9%) | 66.6 → 75.7 | 74.7 → 86.9 | 37.9 → 45.1 | 19.6 → 20.6 |
| PP | 2,875.0 → 3,146.5 (+9.4%) | 220.3 → 242.6 (+10.1%) | 49.3 → 52.6 | 73.2 → 83.0 | 54.0 → 35.4 | 18.4 → 17.4 |
| PC | 3,481.9 → 3,448.0 (−1.0%) | 210.0 → 265.3 (+26.3%) | 45.9 → 68.0 | 60.2 → 73.1 | 55.2 → 40.1 | 17.1 → 20.9 |
| CP | 3,203.2 → 3,245.2 (+1.3%) | 247.1 → 257.7 (+4.3%) | 66.7 → 54.9 | 83.9 → 89.4 | 29.9 → 52.4 | 19.6 → 21.3 |

### Resident Q17

The seven-call comparison showed a 48.2% warm increase with C first and 11.6% with A first. The query kept 20,000 groups resident and consumed 600,572 rows. All its build and spill counts matched. We checked the same query in independent 16-call sessions. Switches sum the worker's observable involuntary context switches across the action windows. The host did not expose runnable wait time. These counts are lower bounds.

| Order | Worker | Warm | Session | CPU | Switches | GC | Allocation MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| AA | fresh | 166.8 → 150.4 (−9.9%) | 2,859.3 → 2,716.1 (−5.0%) | 5,825.0 → 5,465.0 (−6.2%) | 1,200 → 1,876 | 194.2 → 184.0 | 180.9 → 180.9 |
| AA | prestarted | 159.1 → 188.7 (+18.6%) | 2,604.3 → 3,426.1 (+31.6%) | 5,220.0 → 7,240.0 (+38.7%) | 2,030 → 2,114 | 173.7 → 224.0 | 181.4 → 180.8 |
| AC | fresh | 213.0 → 112.3 (−47.3%) | 3,492.4 → 2,186.7 (−37.4%) | 7,085.0 → 4,025.0 (−43.2%) | 2,686 → 1,421 | 205.8 → 171.0 | 180.8 → 181.2 |
| AC | prestarted | 160.7 → 167.5 (+4.2%) | 2,783.3 → 2,759.4 (−0.9%) | 5,555.0 → 5,325.0 (−4.1%) | 1,475 → 1,369 | 182.2 → 190.6 | 180.9 → 180.9 |
| CA | fresh | 128.9 → 178.3 (+38.4%) | 2,349.1 → 2,970.3 (+26.4%) | 4,225.0 → 5,605.0 (+32.7%) | 1,141 → 1,197 | 157.6 → 189.6 | 181.3 → 181.4 |
| CA | prestarted | 159.2 → 164.1 (+3.1%) | 2,604.8 → 2,777.3 (+6.6%) | 5,135.0 → 5,515.0 (+7.4%) | 1,208 → 1,567 | 182.5 → 195.8 | 181.0 → 180.8 |

Even on the same wheel, prestarted sessions changed by 31.6%. We held Parquet readers and CPU affinity at four and varied execution parallelism on C. Each leg used one cold call, 12 warm calls and four profiles. The comparison always reads four execution workers → one.

| Order | Query | Warm | CPU | Allocation MiB | GC | RSS MiB | Runs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 first | 17 | 157.3 → 99.5 (−36.7%) | 441.5 → 158.2 (−64.2%) | 10.95 → 10.98 | 15.0 → 11.6 | 232.1 → 219.6 | 0 → 0 |
| 4 first | 10 | 177.0 → 138.7 (−21.6%) | 310.5 → 268.4 (−13.6%) | 24.60 → 24.59 | 22.7 → 20.6 | 306.1 → 273.1 | 0 → 0 |
| 4 first | 1 | 58.2 → 55.0 (−5.4%) | 87.6 → 90.4 (+3.2%) | 0.54 → 0.53 | 8.8 → 8.5 | 199.5 → 207.6 | 0 → 0 |
| 1 first | 17 | 163.0 → 76.1 (−53.3%) | 517.3 → 131.0 (−74.7%) | 10.95 → 10.98 | 15.3 → 10.9 | 231.9 → 223.5 | 0 → 0 |
| 1 first | 10 | 175.0 → 185.0 (+5.7%) | 257.5 → 347.2 (+34.8%) | 24.59 → 24.59 | 21.5 → 21.8 | 266.2 → 270.7 | 0 → 0 |
| 1 first | 1 | 50.3 → 52.1 (+3.6%) | 99.7 → 98.9 (−0.8%) | 0.53 → 0.53 | 8.8 → 8.6 | 202.8 → 202.0 | 0 → 0 |

### Direct updates to resident shards

On the join-only wheel, Q17 used parallel windows for all 600,572 rows at width four. Reducing execution parallelism to one shortened its warm calls in both orders. Q10 and Q1 changed direction. The [C# change](../../src/RePark/Operators/Aggregates/ParallelAggregate.cs) keeps the four-way configuration. Only an integer group table that expanded after observing repeated keys can take this path. For a matching Decimal128 sum and count, the driver routes each non-null row straight to its existing shard. It skips the linked lists and task launches. See the [routing rules](../../docs/adaptive-aggregation.md#repeated-integer-keys).

The [equivalence tests](../../tests/RePark.Tests/PartialAggregationTests.cs) compare both output orders with fusion disabled. They interleave a full nullable batch and a return to direct updates, use three or four shards, exercise Int32 and Int64 keys, temporarily exceed Int128 and trigger spill. The original shard assignment, per-shard capacity, input order within each key and spill reservations stay intact.

CD and DC isolate this change with one cold call, 16 warm calls and five profiles per leg. CC checks two installations of C. For Q17 both builds kept 20,000 resident groups, zero runs and a 7,709,296-byte tracked peak.

| Order | Query | Cold | Warm | Warm pairs | Session | CPU | GC | RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| CC | 17 | 304.1 → 322.3 | 153.9 → 181.2 (+17.7%) | +34.2%, −0.8% | 3,369.2 → 3,224.5 (−4.3%) | 436.7 → 458.9 (+5.1%) | 14.0 → 12.7 | 244.0 → 247.4 |
| CC | 10 | 300.9 → 314.9 | 162.4 → 180.2 (+11.0%) | +5.2%, +15.4% | 2,975.3 → 3,190.9 (+7.2%) | 320.4 → 261.4 (−18.4%) | 19.7 → 20.2 | 299.4 → 296.0 |
| CC | 1 | 210.5 → 213.1 | 66.9 → 78.9 (+18.0%) | +34.7%, +3.4% | 1,309.7 → 1,830.6 (+39.8%) | 98.6 → 253.5 (+157.2%) | 9.8 → 12.9 | 208.4 → 209.2 |
| CD | 17 | 327.7 → 279.3 | 211.2 → 117.9 (−44.2%) | −44.1%, −44.3% | 3,759.5 → 2,186.7 (−41.8%) | 184.4 → 191.5 (+3.8%) | 13.3 → 15.8 | 250.4 → 223.0 |
| CD | 10 | 283.3 → 304.9 | 192.8 → 157.2 (−18.4%) | −17.2%, −19.5% | 3,267.9 → 2,903.9 (−11.1%) | 225.1 → 251.2 (+11.6%) | 19.0 → 18.6 | 288.9 → 305.1 |
| CD | 1 | 233.7 → 209.3 | 70.1 → 68.7 (−2.1%) | +6.5%, −9.1% | 1,379.6 → 1,291.3 (−6.4%) | 106.1 → 98.4 (−7.3%) | 11.1 → 9.6 | 202.3 → 189.9 |
| DC | 17 | 307.3 → 297.3 | 196.8 → 136.6 (−30.6%) | −36.3%, −26.2% | 3,507.3 → 2,617.7 (−25.4%) | 333.3 → 237.3 (−28.8%) | 15.1 → 14.0 | 244.7 → 233.4 |
| DC | 10 | 362.7 → 297.4 | 199.4 → 198.1 (−0.7%) | −14.9%, +15.3% | 3,542.0 → 3,446.2 (−2.7%) | 259.0 → 249.4 (−3.7%) | 21.3 → 19.8 | 301.6 → 289.5 |
| DC | 1 | 225.4 → 219.7 | 71.0 → 70.9 (−0.2%) | +6.3%, −6.4% | 1,398.0 → 1,359.0 (−2.8%) | 105.7 → 100.1 (−5.3%) | 11.5 → 10.3 | 207.2 → 199.7 |

## Combined build before the row limit check

AD and DA compare the two optimizations together with the public branch before this work. Each leg at SF 0.25 used one cold call, six warm calls and three profiles. SF 0.5 used one cold call, four warm calls and two profiles.

| SF and order | Query | Cold | Warm | Session | CPU | Allocation MiB | GC | RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.25 AD | 20 | 346.6 → 313.8 | 204.6 → 168.9 (−17.5%) | 1,594.5 → 1,295.0 (−18.8%) | 281.3 → 286.0 (+1.7%) | 30.5 → 21.4 | 12.7 → 11.3 | 242.3 → 241.2 |
| 0.25 AD | 17 | 612.6 → 657.1 | 626.9 → 792.0 (+26.3%) | 4,405.8 → 5,154.1 (+17.0%) | 1,279.1 → 1,057.5 (−17.3%) | 71.1 → 71.3 | 46.5 → 49.9 | 281.8 → 270.4 |
| 0.25 DA | 20 | 327.4 → 338.8 | 216.4 → 141.5 (−34.6%) | 1,605.4 → 1,200.0 (−25.3%) | 321.8 → 280.9 (−12.7%) | 30.5 → 22.0 | 11.8 → 13.2 | 241.2 → 247.1 |
| 0.25 DA | 17 | 696.3 → 638.4 | 754.9 → 783.1 (+3.7%) | 5,179.5 → 5,192.5 (+0.3%) | 1,281.5 → 1,263.0 (−1.4%) | 71.2 → 71.1 | 54.6 → 49.3 | 290.7 → 280.1 |
| 0.5 AD | 20 | 652.9 → 479.3 | 524.6 → 386.0 (−26.4%) | 2,692.4 → 2,050.0 (−23.9%) | 899.3 → 727.4 (−19.1%) | 66.5 → 41.7 | 48.4 → 44.9 | 256.2 → 243.3 |
| 0.5 AD | 17 | 1,328.8 → 1,466.8 | 1,453.1 → 1,443.0 (−0.7%) | 7,162.6 → 7,283.0 (+1.7%) | 1,726.9 → 1,424.7 (−17.5%) | 134.3 → 134.2 | 88.8 → 92.7 | 279.2 → 284.6 |
| 0.5 DA | 20 | 602.1 → 506.1 | 657.5 → 348.6 (−47.0%) | 3,167.7 → 1,925.0 (−39.2%) | 1,093.5 → 633.5 (−42.1%) | 66.5 → 41.7 | 54.0 → 45.7 | 268.7 → 261.5 |
| 0.5 DA | 17 | 1,417.1 → 1,358.0 | 1,385.1 → 1,439.3 (+3.9%) | 6,846.1 → 7,222.3 (+5.5%) | 1,636.8 → 1,604.7 (−2.0%) | 134.2 → 133.9 | 95.6 → 80.9 | 277.2 → 278.6 |

The Q20 sessions below repeat the 40-call check. Resident Q17 repeats the 16-call diagnostic at SF 0.1. Both use the combined wheel. A test build briefly shared CPU affinity during the first Q20 order. These worker measurements supplement the matrix profiles.

| Order | Worker | Query | First pull | Warm | Session | Pairs | CPU | Allocation MiB | GC | RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| AD | fresh | 20 | 341.5 → 323.2 | 230.6 → 194.1 | 9,383.0 → 8,816.4 (−6.0%) | −23.1%, +10.0% | 13,510.0 → 11,160.0 (−17.4%) | 1,237.4 → 874.1 | 409.2 → 436.5 | 287.7 → 280.2 |
| AD | prestarted | 20 | 348.9 → 278.6 | 216.2 → 170.9 | 8,958.7 → 7,256.9 (−19.0%) | −14.3%, −23.4% | 12,765.0 → 10,885.0 (−14.7%) | 1,236.8 → 874.2 | 377.9 → 387.2 | 300.5 → 278.4 |
| DA | fresh | 20 | 383.0 → 350.9 | 214.6 → 185.8 | 8,911.5 → 7,730.9 (−13.2%) | −6.0%, −20.3% | 13,270.0 → 11,495.0 (−13.4%) | 1,236.6 → 874.1 | 409.6 → 393.5 | 286.0 → 278.4 |
| DA | prestarted | 20 | 326.3 → 277.8 | 228.2 → 207.0 | 9,189.8 → 8,388.1 (−8.7%) | −8.1%, −9.3% | 13,385.0 → 11,965.0 (−10.6%) | 1,236.9 → 875.0 | 408.1 → 400.9 | 271.2 → 279.6 |
| AD | fresh | 17 | 308.2 → 268.3 | 252.5 → 130.8 | 3,839.2 → 2,304.8 (−40.0%) | −46.3%, −34.1% | 7,010.0 → 3,090.0 (−55.9%) | 181.1 → 178.4 | 220.0 → 184.1 | 243.1 → 209.2 |
| AD | prestarted | 17 | 270.8 → 252.8 | 180.1 → 138.3 | 3,649.7 → 2,364.8 (−35.2%) | −39.0%, −31.5% | 6,895.0 → 3,270.0 (−52.6%) | 180.9 → 178.7 | 194.3 → 200.2 | 236.7 → 225.6 |
| DA | fresh | 17 | 325.9 → 301.1 | 297.2 → 176.6 | 4,293.6 → 3,172.4 (−26.1%) | −35.8%, −18.5% | 6,755.0 → 3,820.0 (−43.4%) | 180.7 → 178.8 | 188.4 → 211.8 | 232.5 → 227.1 |
| DA | prestarted | 17 | 359.1 → 293.0 | 308.4 → 145.3 | 5,267.1 → 2,581.4 (−51.0%) | −59.6%, −43.1% | 7,085.0 → 3,240.0 (−54.3%) | 180.7 → 178.4 | 250.1 → 193.5 | 236.8 → 222.6 |

### Q10 follow-up

In the selected seven-call comparisons, Q10 warm latency rose 41.7% and 26.7% on D. Total session time rose 6.9% and 2.1%. The query did not enter either new path. We repeated it alone in fresh and prestarted 16-call sessions, using the same settings as the Q17 scheduling diagnostic.

| Order | Worker | Warm | Session | CPU | GC | RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| AA | fresh | 202.0 → 213.8 (+5.8%) | 3,020.7 → 3,394.1 (+12.4%) | 4,095.0 → 4,735.0 (+15.6%) | 277.5 → 303.2 | 278.8 → 284.3 |
| AA | prestarted | 186.5 → 190.6 (+2.2%) | 2,912.7 → 3,178.1 (+9.1%) | 4,190.0 → 4,195.0 (+0.1%) | 286.0 → 299.5 | 290.7 → 281.5 |
| AD | fresh | 186.7 → 187.9 (+0.7%) | 3,036.0 → 3,036.1 (+0.0%) | 4,270.0 → 4,265.0 (−0.1%) | 297.4 → 293.2 | 279.4 → 268.1 |
| AD | prestarted | 170.8 → 160.9 (−5.8%) | 2,984.4 → 3,016.4 (+1.1%) | 4,315.0 → 4,245.0 (−1.6%) | 286.6 → 286.9 | 275.5 → 279.7 |
| DA | fresh | 223.7 → 173.3 (−22.5%) | 3,286.8 → 2,961.8 (−9.9%) | 4,570.0 → 4,035.0 (−11.7%) | 307.4 → 290.6 | 290.0 → 281.0 |
| DA | prestarted | 184.3 → 184.9 (+0.3%) | 2,953.9 → 3,103.0 (+5.0%) | 4,055.0 → 4,360.0 (+7.5%) | 288.8 → 299.8 | 265.5 → 265.7 |

The warm increase did not persist in isolation. Both prestarted session totals were still higher. On identical wheels the prestarted session total moved 9.1%. Keep Q10 open for longer matched runs on quieter hardware.

## When the key build spills

Reducing the SF 0.1 state limit to 128 rows exposed a regression. The 190 filtered keys spilled. No index was borrowed, so the reordered join had to process the unfiltered fact rows. D wrote about 21% more data and used more than twice the tracked memory. All plans still returned the same nine rows. With E the warm change was +14.8% in one order and −12.8% in the other. Both orders brought allocation, peak memory and write volume back close to A.

E keeps the submitted order when the unfiltered dimension exceeds four times the row limit. This requires room for at least a quarter of the footer bound. It limits speculative reordering and leaves every existing runtime limit in force. The threshold is a heuristic. A dimension that qualifies can still spill if too many rows survive the filter or retained buffers exhaust the allowance.

Every leg used one cold query, two warm queries and one profile. All tight runs tested the 128-row cap and the normal 64 MiB memory allowance.

| Order | Warm | CPU | Allocation MiB | Tracked peak bytes | Runs | Peak spill bytes | Written bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| AD | 173.0 → 619.0 (+257.7%) | 239.2 → 702.7 (+193.8%) | 67.23 → 335.16 | 1,366,800 → 2,948,160 | 921 → 921 | 2,373,168 → 3,089,040 | 6,399,396 → 7,713,100 |
| AE | 169.7 → 194.7 (+14.8%) | 229.0 → 242.5 (+5.9%) | 67.20 → 67.26 | 1,372,980 → 1,368,820 | 921 → 921 | 2,345,544 → 2,373,104 | 6,399,468 → 6,399,328 |
| EA | 193.9 → 169.0 (−12.8%) | 315.7 → 260.5 (−17.5%) | 67.23 → 67.26 | 1,367,992 → 1,366,028 | 921 → 921 | 2,400,856 → 2,400,856 | 6,399,564 → 6,399,552 |

## Final wheel

The standard 32,768-row limit kept Q20 eligible at all three scales. The larger comparisons repeated the AD and DA settings with E. All Q17 and Q20 run counts and live spill peaks matched the selected plans above.

| SF and order | Query | Cold | Warm | Warm pairs | Session | CPU | Allocation MiB | GC | RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.25 AE | 20 | 302.9 → 288.2 | 174.7 → 131.2 (−24.9%) | −44.7%, −0.2% | 1,347.1 → 1,048.9 (−22.1%) | 289.5 → 197.0 (−32.0%) | 30.5 → 21.4 | 11.1 → 10.4 | 241.1 → 236.2 |
| 0.25 AE | 17 | 651.4 → 588.8 | 762.1 → 647.5 (−15.0%) | −36.1%, +9.1% | 5,020.2 → 4,466.9 (−11.0%) | 940.9 → 1,072.9 (+14.0%) | 71.2 → 71.2 | 49.6 → 45.3 | 281.6 → 281.9 |
| 0.25 EA | 20 | 313.3 → 285.4 | 196.5 → 130.9 (−33.4%) | −32.8%, −34.1% | 1,422.7 → 1,070.8 (−24.7%) | 206.6 → 213.4 (+3.3%) | 30.5 → 21.4 | 9.4 → 11.2 | 247.2 → 224.7 |
| 0.25 EA | 17 | 587.3 → 591.8 | 661.4 → 634.6 (−4.1%) | −0.4%, −6.7% | 4,422.9 → 4,400.9 (−0.5%) | 1,103.1 → 1,120.6 (+1.6%) | 71.1 → 71.1 | 37.4 → 41.0 | 277.3 → 290.2 |
| 0.5 AE | 20 | 575.4 → 486.5 | 473.3 → 339.9 (−28.2%) | −11.8%, −40.9% | 2,467.0 → 1,829.2 (−25.9%) | 790.9 → 605.8 (−23.4%) | 66.5 → 41.7 | 50.0 → 44.0 | 246.5 → 259.9 |
| 0.5 AE | 17 | 1,277.3 → 1,347.3 | 1,415.4 → 1,314.9 (−7.1%) | −1.9%, −12.3% | 7,042.7 → 6,816.1 (−3.2%) | 1,428.0 → 1,494.3 (+4.6%) | 134.1 → 134.2 | 73.4 → 79.1 | 275.0 → 274.8 |
| 0.5 EA | 20 | 551.5 → 436.4 | 483.7 → 410.5 (−15.1%) | −15.0%, −15.3% | 2,486.3 → 2,053.4 (−17.4%) | 780.7 → 774.7 (−0.8%) | 66.7 → 41.8 | 48.9 → 48.3 | 263.9 → 265.8 |
| 0.5 EA | 17 | 1,430.3 → 1,201.1 | 1,374.1 → 1,346.9 (−2.0%) | +6.2%, −10.2% | 6,950.3 → 6,657.9 (−4.2%) | 1,428.8 → 1,443.9 (+1.1%) | 134.3 → 134.4 | 93.4 → 78.9 | 273.8 → 280.1 |

**Trade-offs.** Q20 warm time fell in both orders at both scales. In the SF 0.25 reverse comparison, Q20 profile CPU rose 3.3% and GC pauses rose 1.8 ms. Q17 kept the same spill footprint and its warm medians fell. Q17 profile CPU rose in all four larger comparisons, from 1.1% to 14.0%. The sampled shard expansion did not apply at these larger scales. The shared host and the difference between timing and profile windows limit attribution. Recheck CPU before claiming an improvement for spill-heavy Q17.

The final worker checks used 40 calls for Q20 at SF 0.25 and 16 calls for Q17 at SF 0.1.

| Order | Worker | Query | First pull | Warm | Session | Session pairs | CPU | Allocation MiB | GC | RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| AE | fresh | 20 | 333.6 → 298.3 | 211.6 → 166.5 | 8,538.1 → 6,891.9 (−19.3%) | −25.5%, −12.1% | 12,600.0 → 10,615.0 (−15.8%) | 1,236.8 → 874.5 | 387.2 → 377.2 | 284.1 → 276.0 |
| AE | prestarted | 20 | 291.4 → 264.8 | 203.6 → 169.0 | 8,341.5 → 6,930.4 (−16.9%) | −18.0%, −15.8% | 12,545.0 → 10,575.0 (−15.7%) | 1,236.9 → 874.1 | 385.1 → 379.0 | 290.8 → 272.4 |
| EA | fresh | 20 | 346.1 → 312.8 | 197.0 → 165.3 | 8,170.9 → 6,898.7 (−15.6%) | −10.2%, −20.7% | 11,990.0 → 10,400.0 (−13.3%) | 1,236.2 → 873.8 | 376.6 → 370.9 | 282.6 → 294.9 |
| EA | prestarted | 20 | 311.5 → 258.9 | 183.9 → 173.3 | 8,042.1 → 7,244.6 (−9.9%) | −15.9%, −3.4% | 11,575.0 → 10,860.0 (−6.2%) | 1,237.2 → 874.3 | 385.0 → 362.9 | 289.4 → 276.3 |
| AE | fresh | 17 | 299.8 → 301.2 | 189.1 → 132.0 | 3,093.7 → 2,388.9 (−22.8%) | −15.5%, −28.3% | 5,875.0 → 3,360.0 (−42.8%) | 181.2 → 178.8 | 182.3 → 202.6 | 230.1 → 232.6 |
| AE | prestarted | 17 | 255.9 → 216.9 | 190.1 → 130.2 | 3,148.4 → 2,253.2 (−28.4%) | −4.9%, −44.1% | 5,745.0 → 3,345.0 (−41.8%) | 181.0 → 178.5 | 196.2 → 185.2 | 229.1 → 240.9 |
| EA | fresh | 17 | 273.1 → 248.7 | 222.0 → 119.8 | 3,678.1 → 2,077.9 (−43.5%) | −37.1%, −49.8% | 7,660.0 → 2,955.0 (−61.4%) | 181.4 → 178.4 | 190.0 → 191.9 | 238.4 → 222.7 |
| EA | prestarted | 17 | 240.7 → 209.6 | 168.8 → 134.9 | 2,922.9 → 2,150.4 (−26.4%) | −29.1%, −22.5% | 5,440.0 → 3,100.0 (−43.0%) | 181.1 → 178.5 | 197.9 → 179.8 | 239.2 → 219.3 |

## All 22 queries

Each SF 0.1 leg used one cold call, two warm calls and one profile per query. The totals sum the 22 individual measurements. A second AC comparison followed the reversed order and unchanged controls. Serial CA, AA and the repeated AC used a different core from the first serial run. In serial CA, warm time on C dropped 64.6% between its own legs. The first bounded AC comparison slowed by 34.8% and repeats were much closer. Those outliers are included.

| Mode and order | Cold | Warm | Warm pairs | CPU | Allocation MiB | GC | Written bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Serial AC, first | 5,534.9 → 5,380.6 | 1,162.6 → 1,141.3 (−1.8%) | −3.1%, −0.6% | 1,165.1 → 1,122.2 (−3.7%) | 192.2 → 189.5 | 88.6 → 93.2 | 0 → 0 |
| Serial CA | 7,388.9 → 9,540.9 | 1,283.1 → 1,851.9 (+44.3%) | +74.4%, −3.0% | 1,026.5 → 1,005.9 (−2.0%) | 189.5 → 189.6 | 69.9 → 137.3 | 0 → 0 |
| Serial AA | 5,244.4 → 5,064.3 | 1,052.5 → 1,049.8 (−0.3%) | +3.7%, −4.0% | 1,049.4 → 1,041.1 (−0.8%) | 189.5 → 189.8 | 81.0 → 77.9 | 0 → 0 |
| Serial AC, repeat | 5,268.7 → 4,939.4 | 1,126.5 → 1,044.4 (−7.3%) | −3.8%, −10.4% | 1,070.2 → 1,040.4 (−2.8%) | 189.5 → 189.7 | 79.3 → 73.8 | 0 → 0 |
| Serial AD | 5,158.9 → 4,996.4 | 1,086.0 → 1,039.9 (−4.3%) | −7.6%, −0.6% | 1,065.2 → 1,028.5 (−3.4%) | 189.7 → 189.6 | 77.6 → 74.3 | 0 → 0 |
| Serial AE | 4,805.0 → 4,792.1 | 999.3 → 991.2 (−0.8%) | −2.2%, +0.6% | 989.0 → 990.9 (+0.2%) | 189.6 → 189.7 | 68.6 → 71.4 | 0 → 0 |
| Bounded AC, first | 6,304.2 → 7,703.4 | 2,369.2 → 3,194.1 (+34.8%) | +36.1%, +33.3% | 2,733.5 → 3,545.3 (+29.7%) | 267.4 → 262.6 | 202.5 → 214.6 | 29,347,136 → 27,575,580 |
| Bounded CA | 5,281.8 → 5,294.3 | 1,755.1 → 1,823.9 (+3.9%) | +0.7%, +7.5% | 2,306.8 → 2,468.9 (+7.0%) | 267.2 → 263.2 | 172.7 → 165.4 | 29,347,200 → 27,575,592 |
| Bounded AA | 5,284.2 → 5,182.8 | 1,718.8 → 1,707.5 (−0.7%) | −2.2%, +1.0% | 2,135.2 → 2,193.2 (+2.7%) | 267.2 → 267.5 | 157.4 → 159.6 | 29,347,512 → 29,345,104 |
| Bounded AC, repeat | 5,311.7 → 5,517.3 | 1,875.9 → 1,917.0 (+2.2%) | +4.2%, +0.2% | 2,168.9 → 2,511.4 (+15.8%) | 267.4 → 262.1 | 171.5 → 175.3 | 29,347,396 → 27,575,588 |
| Bounded AD | 5,694.5 → 5,418.5 | 1,973.6 → 1,804.0 (−8.6%) | −7.2%, −9.9% | 2,649.4 → 2,181.7 (−17.7%) | 267.1 → 262.4 | 176.8 → 170.5 | 29,347,224 → 27,573,372 |
| Bounded DA | 5,629.9 → 5,493.3 | 1,845.4 → 1,828.9 (−0.9%) | −3.2%, +1.6% | 2,267.3 → 2,341.5 (+3.3%) | 266.9 → 262.3 | 172.4 → 171.6 | 29,347,480 → 27,575,580 |
| Bounded AE | 5,250.5 → 5,280.4 | 1,774.6 → 1,731.5 (−2.4%) | −3.3%, −1.5% | 2,212.3 → 2,153.5 (−2.7%) | 267.3 → 263.0 | 165.1 → 168.4 | 29,347,260 → 27,575,564 |
| Bounded EA | 5,279.7 → 5,225.2 | 1,750.1 → 1,701.3 (−2.8%) | −0.1%, −5.3% | 2,385.7 → 2,089.4 (−12.4%) | 267.4 → 262.8 | 171.0 → 159.8 | 29,347,100 → 27,575,608 |

Changes below compare E with A. Each cell shows warm latency / profile CPU. The last two columns repeat the seven selected queries over two seven-call sessions and three profiles per leg. The serial screen has a single order.

| Query | Serial AE | Bounded AE | Bounded EA | Selected AE | Selected EA |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | +1.0% / +1.9% | +6.7% / +1.9% | −10.2% / +11.9% | +17.0% / −4.1% | −0.1% / −1.7% |
| 2 | −0.8% / −1.9% | +7.2% / +23.4% | +2.5% / −0.5% | — | — |
| 3 | −1.3% / −6.2% | +0.1% / +8.5% | +10.6% / −8.6% | — | — |
| 4 | +10.4% / +5.9% | −2.8% / −9.6% | −10.0% / +5.7% | — | — |
| 5 | +0.7% / +5.3% | −7.3% / +0.3% | +12.1% / −3.1% | — | — |
| 6 | −1.1% / +4.1% | −2.4% / −12.4% | +5.4% / −1.7% | — | — |
| 7 | −0.4% / +1.8% | +0.6% / +5.0% | +3.1% / −4.4% | +15.3% / +14.2% | +2.8% / −4.6% |
| 8 | −2.0% / −3.7% | −3.1% / +3.6% | −1.1% / +2.7% | — | — |
| 9 | +0.5% / +0.3% | −5.7% / +16.6% | +1.2% / +11.2% | — | — |
| 10 | −2.0% / +2.5% | −5.3% / +16.0% | +18.0% / +2.4% | −18.2% / −11.6% | −9.2% / −24.0% |
| 11 | −3.2% / −4.6% | −4.9% / −4.2% | −1.1% / −7.9% | — | — |
| 12 | +3.2% / −4.0% | −5.5% / +3.6% | +3.0% / −8.1% | — | — |
| 13 | −5.3% / +2.3% | −3.7% / −15.6% | +1.3% / +21.4% | — | — |
| 14 | +2.1% / +0.9% | −5.1% / −11.9% | −6.5% / +26.4% | −0.1% / +3.0% | +5.6% / −10.3% |
| 15 | −1.3% / −0.4% | −6.8% / +3.2% | −4.5% / −16.3% | — | — |
| 16 | −5.1% / −2.1% | −7.2% / −25.0% | −1.9% / +2.0% | −19.6% / +7.0% | −1.1% / +16.0% |
| 17 | −0.0% / +2.2% | −17.3% / −35.7% | −29.5% / −71.3% | −27.4% / −30.1% | −25.1% / −51.2% |
| 18 | −5.3% / +4.0% | +17.6% / −1.6% | −1.4% / −5.3% | — | — |
| 19 | −0.4% / −3.5% | +3.8% / −7.5% | −10.1% / −1.7% | — | — |
| 20 | −5.8% / +2.2% | −18.7% / −13.4% | −5.8% / −12.4% | −27.5% / −36.9% | −24.3% / −4.0% |
| 21 | −0.5% / −1.6% | +7.9% / +1.5% | −12.1% / +6.4% | — | — |
| 22 | +1.1% / −1.0% | −9.2% / −3.2% | +12.0% / +4.8% | — | — |

**Remaining regressions.** Q2, Q3 and Q7 warm medians rose in both bounded orders. Q7 also rose in both selected comparisons. Q1, Q8, Q9, Q10 and Q21 used more profile CPU in both bounded orders. Q9 rose 16.6% and 11.2%. Q10 warm time rose 18.0% in the reverse screen but fell in both selected checks. Q18 rose 17.6% in the first screen. Serial warm time fell 0.8% in aggregate while Q4 rose 10.4%. None of these queries used the new grouped join. Recheck Q7 latency and Q9 CPU before drawing a workload-wide speed conclusion.

## Verification

- All 818 paired query comparisons matched on output hashes and schema across 8,832 timed queries and 2,604 separate profiles. The opt-outs, width experiment and tight-limit runs added 358 timed queries and 112 profiles with matching rows and schemas. The worker diagnostics checked another 3,520 actions in 136 sessions. Generated input hashes matched by table and scale. All profiles ended with zero tracked memory and live spill. Only Q20 reported `filtered-group-keys`. The counts exclude an exploratory build replaced before validation of empty-index overflow.
- The final build passed 4,277 Release .NET tests and 2,783 installed-wheel Python tests. The 495 benchmark tests also passed separately. No Python source or runtime dependency changed. The suite used generated data and disposable local catalogs.
- The resource supervisor guarded 40 GiB available RAM and 18 GiB free space on each checked filesystem. The monitored commands kept at least 90 GiB available RAM, 54 GiB free on temporary RAM storage and 167 GiB free on the checkout filesystem. The system swap-out counter did not increase. The peak sampled process tree for a single command was below 4 GiB. These measurements do not establish physical SSD write volume.

## Reproduction

Use the [RAM-backed setup](ram-backed-analytical-checks.md) and the [matrix and Q20 session helpers](../../docs/analytical-execution-handoff.md). Set each uppercase letter to the Python executable of a separate installed wheel. A2, C2 and P2 are second installations for unchanged controls. Choose four available CPUs and use the same placement within each comparison. Use a fresh scratch directory. The first two commands below run the main 40-call comparison.

```bash
q20_sessions q20ae "$A" "$E"
q20_sessions q20ea "$E" "$A"
bounded_pair() {
    local name=$1 left=$2 right=$3 scale=$4 sessions=$5 warm=$6 profiles=$7 queries=$8
    matrix "$name" "$left" "$right" "$scale" "$sessions" "$warm" "$profiles" \
        "${bounded[@]}" --queries "$queries" --schema-timings
}
bounded_pair ae "$A" "$E" .25 1 6 3 20,17
bounded_pair ea "$E" "$A" .25 1 6 3 17,20
bounded_pair bigae "$A" "$E" .5 1 4 2 20,17
bounded_pair bigea "$E" "$A" .5 1 4 2 17,20
bounded_pair fixe "$A" "$E" .1 2 6 3 1,7,10,14,16,17,20
bounded_pair fixerev "$E" "$A" .1 2 6 3 20,17,16,14,10,7,1
bounded_pair cd "$C" "$D" .1 1 16 5 17,10,1
bounded_pair dc "$D" "$C" .1 1 16 5 1,10,17
bounded_pair cc "$C" "$C2" .1 1 16 5 17,10,1
matrix seriale "$A" "$E" .1 1 2 1 --mode serial
matrix fulle "$A" "$E" .1 1 2 1 "${bounded[@]}"
matrix fullerev "$E" "$A" .1 1 2 1 "${bounded[@]}"
```

For earlier wheels substitute the label pairs and repetition counts in each table. PC and PP used `7,10,14,16,17`, CP used the reverse. For the 16-call diagnostics replace the Q20 helper's query number with 17 or 10, use SF 0.1 and 15 warm calls and add `--thread-scheduler`. The tight case used the following command for each interpreter in the stated order.

```bash
tight_leg() {
    local name=$1 python_bin=$2
    run_checked "$name" taskset -c "$cores" "$python_bin" -m tools.benchmarks.tpch \
        --queries 20 --scale-factor .1 --runs 1 --warm-repeats 2 --profile-repeats 1 \
        --phase-timings --schema-timings --batch-size 8192 --max-memory-bytes 67108864 \
        --max-state-rows 128 --execution-parallelism 4 --parquet-parallelism 4 \
        --duckdb-threads 4 --output "$scratch/$name.json"
}
tight_leg tight1 "$A"
tight_leg tight2 "$E"
tight_leg tight3 "$E"
tight_leg tight4 "$A"
```

For the two opt-outs use C at SF 0.25 with 32,768 state rows, four warm calls and two profiles. Add `--preserve-join-order` or `--no-runtime-join-filters` separately. For the execution-width check use C at SF 0.1 with 32,768 state rows, `--queries 17,10,1`, 12 warm calls and four profiles. Set `--execution-parallelism` to 4, 1, 1, 4, 1, 4, 4, 1 in successive runs. Keep the reader count at four.
