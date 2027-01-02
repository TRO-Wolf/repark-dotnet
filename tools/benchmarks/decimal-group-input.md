# Batch input for ordered decimal sums

**Keep the batch reader for repeated integer keys.** Ten-action sessions with 864 recurring keys and no spill took 35–38% less time. In the four-core Q17 diagnostic the same number of actions took 6.6% less time. Q20's first call was faster in a long diagnostic, while complete sessions remained within repeat variation. We removed a second change that initialized groups in blocks.

## What changed

The [previous work](decimal-merge-cursors-and-eof.md) reduced the cost of reading sorted spill files. The original [handoff](../../docs/analytical-execution-handoff.md) predates those changes and the subsequent audit. This experiment concerns the input to the sorter. The previous stage traces measured 88.6 ms per Q17 action and 15.1 ms per Q20 action in accumulation. We tested whether selecting Arrow buffers once per batch would improve complete sessions at the same memory and spill limits.

| Build | Revision | Linux x64 Release wheel SHA-256 |
| --- | --- | --- |
| B, original handoff | `b40d8e4` | `dc1acd084698ac9ba6cb5e365764f3fb36c8e951b3bd0676095a408c8755747e` |
| F, audited baseline | `a93672f` | `b974de849e8a51d5cf80edbf56dc557c94449a27a426a9eaaebcacd66bf86fa1` |
| G, batch input | `ff1e937` | `7bec378b8d7b33641f67de59695c9b48be37a254fb244dd2ab9cc6cef1a641e9` |
| H, block trial | `f2ebe7a` | `7b2623d8ade78f9bf5079be1aa328d919079283c8018ec1951e6213c76f5180c` |

G selects the Int32 or Int64 spans for either one grouping key with a matching count (Q17) or two grouping keys (Q20). For a null-free batch on a little-endian host it reads signed Int128 coefficients directly from the Decimal128 buffer at its own array offset. It retains the nullable reader otherwise. Growth, compaction, merge order, reservations and output types are unchanged.

The [six sliced-input cases](../../tests/RePark.Tests/DecimalGroupInputTests.cs) alternate null-free batches, batches with one nullable column and empty batches. They use different offsets for each column, force intermediate merges and compare schemas and ordered values against the general reducer. A 38-digit coefficient cancels across runs.

## Comparisons at SF 0.25

Each comparison used four legs in left, right, right, left order. We averaged the two leg results per build. Session time is the sum of elapsed actions, averaged across sessions. Warm time uses the median within each leg. Paired percentages compare the first occurrences, then the second. Repeat variation compares the second occurrence of one build to its first. The host was shared. Profiles run separately after timing.

The four-action historical control compared B to F. Q20 sessions fell from 1.40 to 0.99 s and Q17 from 4.13 to 2.94 s. Q17 used 54 runs instead of 55. The Q17 CPU sample from two profiles per leg rose 55.5% while elapsed time fell 28.8%. We followed up by measuring CPU during the actions. The B to F comparison includes multiple earlier changes.

All SF 0.25 comparisons used 1,499,579 generated lineitem rows, batches of 8,192, 32,768 state rows, 64 MiB tracked memory and 1 GiB live spill. Four execution lanes and four readers shared four physical cores, except in the one-core control with one reader. The F, G and H profiles all recorded the same run counts and peaks. These are logical Arrow IPC bytes measured on tmpfs.

| Query | Runs | Total written | Peak live spill | Peak tracked state |
| --- | ---: | ---: | ---: | ---: |
| Q17 | 54 | 14.24 MiB | 4.64 MiB | 12.60 MiB |
| Q20 | 24 | 6.61 MiB | 6.21 MiB | 4.78 MiB |

Q17 wrote exactly 14,935,552 bytes. Q20 varied by less than 1 KiB. In the first four-core comparison with G, profiled worker allocations held at 89.5 MiB on Q17 and 38.1 MiB on Q20. Peak process RSS rose 4.3% and 3.0%, and GC pauses rose 1.8% and 4.4%, respectively. In the reversed comparison RSS moved the other way for both queries.

## Reading the spans in the row loop

The first comparison ran Q20 then Q17 with eight warm calls per session. The repeat reversed both query and build order and used twelve warm calls. Each had one first action and three separate profiles per query per leg. All values below compare F to G, regardless of launch order.

| Run | Session, s | Paired changes | Repeat variation, F and G | First, ms | Warm, ms | Profile CPU, ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| focus, Q20 | 2.24 → 2.32 (+3.7%) | +3.8%, +3.7% | +5.1%, +5.0% | 365 → 387 | 234 → 245 | 375 → 425 |
| focus, Q17 | 6.65 → 6.37 (-4.2%) | -5.2%, -3.2% | -0.9%, +1.2% | 722 → 637 | 740 → 693 | 793 → 689 |
| swapped, Q20 | 3.74 → 3.50 (-6.5%) | -3.8%, -8.9% | +15.5%, +9.3% | 381 → 374 | 279 → 257 | 498 → 394 |
| swapped, Q17 | 9.09 → 9.01 (-0.8%) | +1.1%, -2.7% | -3.3%, -6.9% | 983 → 800 | 684 → 669 | 652 → 658 |

Q17 first actions improved in both comparisons. The longer Q17 session comparison had mixed pairs. Q20 changed direction as the wheel order changed. Profile CPU was also sensitive to when the sample was taken. For example, Q20 profile JIT time for F rose from 47 ms in the first comparison to 130 ms in the second.

On one core with 30 warm repeats, Q20 profile CPU fell from 282 to 242 ms (-14.3% in each pair). Elapsed time fell 3.3% (+0.1%, -6.9%), within repeat variation of 4.5% and 11.1%.

## CPU during actions

The [action diagnostic](tpch-cold-actions.md) measures elapsed time and worker CPU on the same calls. Each leg used a fresh worker and another worker that parsed two SQL statements before its first query. We averaged the two worker totals per leg. Q20 ran 40 calls per worker, Q17 ran ten. Each timed result matched DuckDB. Each worker ID and start tick matched the observations after every call. Each session left zero spill files.

- Q17 from B to F took 8.47 → 7.99 s per session (-5.6%). CPU changed from 12.79 to 12.44 s (-2.7%) with paired changes of +0.4% and -5.8% and up to 6.5% repeat variation. The earlier 55.5% CPU increase did not repeat. The last three warm calls still averaged 605 ms on F versus 525 ms on B.
- Q20 from F to G took 10.42 → 10.49 s (+1.0%, +0.4%) with 1.7% and 1.2% repeat variation. CPU changed from 15.39 to 15.17 s (-3.2%, +0.3%). First calls improved from 411 to 365 ms (-10.6%, -11.5%). Warm medians were 249 and 250 ms. Process peak RSS was 281 and 279 MiB. Allocation was 1,536 MiB on both builds and GC pauses rose from 726 to 743 ms.
- Q17 ran G, F, F, G. From F to G the session fell from 7.42 to 6.93 s (-4.6%, -8.5%) with 0.6% variation on F and 4.7% on G. CPU fell from 11.42 to 11.08 s. First calls fell from 677 to 640 ms and warm medians from 728 to 655 ms. The last three calls averaged 585 ms on G versus 521 ms on F, within 27.9% variation on G. Process peak RSS fell from 284 to 280 MiB, allocation stayed at 900 MiB and GC pauses changed from 581 to 576 ms.

## Why the block trial was removed

H initialized new groups directly in blocks of up to 1,024 rows. It stopped at buffer growth, compaction and cancellation boundaries. When a dense index was active, it used F's original row reader. Compared with F in the same two orders, the extra branching and second input loop produced no reliable session gain.

| Run | Session, s | Paired changes | Repeat variation, F and H | First, ms | Warm, ms | Profile CPU, ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| blocks, Q20 | 2.23 → 2.63 (+18.1%) | +22.5%, +14.3% | +17.5%, +9.6% | 378 → 463 | 231 → 272 | 364 → 381 |
| blocks, Q17 | 6.77 → 6.69 (-1.1%) | -13.9%, +13.1% | -10.8%, +17.2% | 720 → 672 | 742 → 733 | 779 → 822 |
| reverse, Q20 | 3.26 → 3.25 (-0.2%) | +10.3%, -10.4% | +3.1%, -16.3% | 390 → 363 | 233 → 236 | 550 → 388 |
| reverse, Q17 | 9.45 → 9.10 (-3.7%) | -5.0%, -2.3% | -5.7%, -3.1% | 848 → 949 | 753 → 661 | 847 → 603 |

Q20 slowed in both pairs of the first comparison. In the repeat one pair improved and the other worsened. Q17's reverse-order session changes were within 5.7% baseline variation. Revision `28dfc6c` restores the exact G tree.

## Repeated groups without spill

We ran the [recurring-key fixture](dense-refill-and-worker-counters.md#recurring-keys) with 655,360 rows and 864 distinct integer keys. Once the buffer compacts, most later rows add to an existing group. G keeps using the cached spans during those refills. Each leg used one worker, one first action, nine warm calls and three profiles. All builds returned exact ordered keys, counts and sums with 166,944 bytes of peak tracked memory and zero spills.

| Order | Session, ms | Paired session changes | Same-build changes | First, ms | Warm, ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| F G G F, F to G | 549 → 340 | -39.1%, -37.4% | +9.2%, +12.4% | 135 → 115 | 47.1 → 21.7 |
| G F F G, F to G | 552 → 361 | -44.3%, -25.3% | +6.1%, +42.3% | 159 → 121 | 38.8 → 21.8 |
| G H H G, G to H | 419 → 611 | +23.0%, +81.2% | -34.8%, -3.9% | 193 → 192 | 22.1 → 41.5 |

The repeat had substantial variation in G's first calls. Both F to G pairs in both orders improved by more than F's repeat variation. This workload measures frequent reuse of a small key set. Q17 outgrows the index and Q20 has two keys, so neither should be expected to see the same reduction.

## Regression controls at SF 0.1

These sessions compare F to G on 600,572 generated lineitem rows. Run order in the commands below changes which build the driver labels as baseline. The table always reads from F to G.

- The bounded repeat used three sessions with seven warm calls each. Q7 and Q15 session times changed by -0.1% and -7.2% with mixed pairs. Q17 did not spill. Q18 and Q20 first actions rose 3.4% and 7.1%. Q18 warm time rose 10.2% with up to 24.1% repeat variation. Q20 warm time fell 12.1% with up to 29.5% variation.
- A second bounded comparison used two sessions and eight warm calls each. Q19 CPU rose 11.5% (+22.7%, +0.2%) against 18.5% variation on G. Q4 CPU rose 5.8% with mixed signs. Q9 session time fell 7.5%, CPU fell 7.8% and RSS fell 3.7%, also with mixed signs.
- Across seven serial sessions per leg, first actions changed from 232 to 230 ms for Q20, 259 to 251 ms for Q18 and 254 to 244 ms for Q3. None exercises the changed path in this configuration.

For each full suite we used one first action, two warm calls and one profile per query per leg. We summed query results for times, allocation and writes, and took the highest peak per leg for resident memory and live spill.

| F to G across all 22 queries | Serial | Bounded |
| --- | ---: | ---: |
| Session total, s | 7.10 → 6.93 | 8.38 → 7.94 |
| Paired changes | -3.1%, -1.7% | -6.3%, -4.1% |
| Repeat variation, F and G | +1.5%, +3.0% | -8.4%, -6.2% |
| First actions, s | 5.00 → 4.89 | 5.05 → 4.96 |
| Warm medians, s | 1.049 → 1.020 | 1.666 → 1.486 |
| Profile CPU, s | 1.045 → 1.027 | 2.369 → 2.148 |
| Worker allocations, MiB | 189.59 → 189.62 | 272.78 → 273.30 |
| GC pauses, ms | 75.6 → 77.7 | 160.8 → 157.3 |
| Peak worker RSS, MiB | 169.3 → 154.0 | 213.9 → 221.2 |
| Writes, MiB | 0 → 0 | 27.99 → 27.99 |
| Peak live spill, MiB | 0 → 0 | 6.89 → 7.08 |

The session differences fall within repeat variation in at least one pair. Q17 alone contributed 92 ms of the 179 ms reduction in the sum of bounded warm medians. It did not spill at this scale and its longer control showed only a 2.5% drop in warm time. Q9 set the peak spill in every bounded leg, with a higher value in just one G leg. Q21 CPU fell 17.7% while RSS rose 3.5%. These broader changes need independent confirmation.

### Rechecking outliers

The bounded repeat started with G and used five four-action sessions per leg. Q20 first calls changed from 243 to 245 ms and Q18 from 240 to 236 ms. Both had mixed signs. Warm times fell 11.7% on Q20 and 10.6% on Q18. Q19 profile CPU moved from 94 to 90 ms and Q7 warm time fell from 65 to 57 ms. The earlier startup and CPU increases did not persist.

In the serial suite Q16 and Q22 first calls rose 7.6% and 9.5%. With the order reversed across five sessions, Q16 went from 194 to 186 ms and Q22 from 201 to 203 ms. Neither increase persisted.

Q14 profile CPU rose 48.4% in the bounded suite. In reverse order, with two sessions and six warm calls, it fell from 60 to 47 ms, while Q14 session time rose from 442 to 563 ms. The two G session times differed by 51.2%. Q22 sessions changed by less than 1%. Q3 and Q4 first calls rose from 236 to 287 ms and 205 to 291 ms. G's own first calls varied by 59.3% and 94.8% respectively. Repeat these on a quiet host before drawing conclusions.

## Verification and limits

The 14 matrices verified 2,928 timed calls against DuckDB and collected 520 separate profiles. Three action comparisons checked another 480 calls. The three paired recurring-key comparisons added 120 exact results and 36 profiles. Every profile finished with zero tracked memory and live spill. These totals include H. They exclude initial fixture checks and the baseline smoke test.

On G, all 4,220 Release .NET tests passed after locked solution restore, including 67 focused decimal tests. All 2,783 installed-wheel Python tests passed, including the 495 benchmark tests also run separately. The native Iceberg installation check passed. H passed the 67 focused tests.

The shared Linux host used private executable tmpfs scratch and loopback-only data tests. We monitored available memory and free space on tmpfs and the checkout filesystem at 250 ms intervals with the [resource supervisor](../../scripts/ci/watch_resources.py). Some builds and correctness tests ran on separate CPUs while benchmarks ran. We ran the comparisons sequentially. We used no production tables or external services for data tests.

The supervisor used thresholds of 40 GiB available RAM and 18 GiB of free space per filesystem. Across the successful runs, available RAM stayed above 80 GiB and free scratch space above 58 GiB. The monitored comparison processes peaked below 0.8 GiB of sampled tree RSS. The wheel builds used more, up to 3.90 GiB. Sampling can miss short peaks.

## Reproduction

Use the [Linux RAM-backed setup](ram-backed-analytical-checks.md#reproduce-safely-on-linux) through the definition of `run_checked`. Prepare separate source archives and [Release wheels](decimal-spill-sort-startup.md#reproduction) with SDK 11.0.100, Python 3.12.3, build 1.6.1 and setuptools 84.2.1. All report package 0.100.0. Install PyArrow 26.0.1, DuckDB 2.0.0 and duckdb-extension-tpch 2.0.0 in each environment. Set B, F, G and H to the absolute paths of the corresponding Python interpreters. Use the benchmark drivers from `a93672f` throughout.

The [handoff](../../docs/analytical-execution-handoff.md) defines `q20_sessions`, `matrix` and `bounded`. Load the definitions only. To define `q17_sessions`, copy `q20_sessions` and change `--query 20` to `--query 17` and `--warm-repeats 39` to `--warm-repeats 9`. Choose four allowed physical cores for your host. The matrix arguments after the interpreters are scale factor, sessions per leg, warm calls per session and additional profile executions per leg.

```bash
cpus=(28 25 26 13)
cores=$(IFS=,; echo "${cpus[*]}")
matrix historical "$B" "$F" .25 1 3 2 "${bounded[@]}" --queries 20,17 --schema-timings
matrix focus "$F" "$G" .25 1 8 3 "${bounded[@]}" --queries 20,17 --schema-timings
matrix swapped "$G" "$F" .25 1 12 3 "${bounded[@]}" --queries 17,20 --schema-timings
q20_sessions q20fg "$F" "$G"
q17_sessions q17bf "$B" "$F"
q17_sessions q17gf "$G" "$F"
matrix blocks "$F" "$H" .25 1 8 3 "${bounded[@]}" --queries 20,17 --schema-timings
matrix reverse "$H" "$F" .25 1 12 3 "${bounded[@]}" --queries 17,20 --schema-timings
matrix single "$F" "$G" .25 1 30 3 --mode bounded --queries 20 --schema-timings
matrix repeat "$F" "$G" .1 3 7 2 "${bounded[@]}" --queries 7,15,17,18,20 --schema-timings
matrix cpu "$F" "$G" .1 2 8 3 "${bounded[@]}" --queries 19,11,9,4
matrix startup "$G" "$F" .1 7 4 3 --mode serial --queries 20,18,3 --schema-timings
matrix all-serial "$F" "$G" .1 1 2 1 --mode serial
matrix all-bounded "$F" "$G" .1 1 2 1 "${bounded[@]}"
matrix recheck "$G" "$F" .1 5 3 3 "${bounded[@]}" --queries 20,18,19,7 --schema-timings
matrix serial-recheck "$G" "$F" .1 5 3 2 --mode serial --queries 22,16 --schema-timings
matrix pressure-recheck "$G" "$F" .1 2 6 2 "${bounded[@]}" --queries 14,3,22,4 --schema-timings
```

For the recurring-key checks, use the [fixture script](dense-refill-and-worker-counters.md#reproduction) and the first CPU. Reuse the same uncompressed file. Run F G G F, G F F G, then G H H G with a separate label for each leg. Verify zero current memory, current spill, runs and writes after each profile.
