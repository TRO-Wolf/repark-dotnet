# Smaller decimal spill files and the Q20 latency check

**Keep the narrower Arrow columns.** At scale factor 0.25, total Q20 spill writes fell 26.5% and peak live spill fell 27.7%. Q17 writes fell 22.7% and peak live spill fell 24.8%, more than offsetting the [previous increase](dense-refill-and-worker-counters.md#q17-at-sf-025). Long Q20 sessions cost 6.4% more elapsed time and 7.1% more worker CPU. We dropped a second change to sorting after it slowed complete Q20 sessions.

## Builds and method

| Wheel | Revision | Linux x64 Release SHA-256 |
| --- | --- | --- |
| P, before indexed refills | `802eedb` | `912b166b68a8960e5c1d980a30dc45b9a6568f7ebc6a5af198f287f210211cc3` |
| A, baseline | `2b201d2` | `2c516b9352736f6153ab85e2cbda099d2f05a57a25a448cdd200a36859716d98` |
| B, selected | `b40d8e4` | `dc1acd084698ac9ba6cb5e365764f3fb36c8e951b3bd0676095a408c8755747e` |
| C, sorting trial | `66b951b` | `0d1ef0e3fd21839e8ffc8ea81ae7f3c279c1968b9e192cfb081735d7b25330ce` |

Rebuilding P and A matched the previous digests. The tree at `83f4613` matches B exactly. We used package 0.100.0, SDK 11.0.100, Python 3.12.3, PyArrow 26.0.1 and DuckDB 2.0.0 with its matching TPC-H extension. Generated Parquet inputs included 1,499,579 lineitem rows at SF 0.25 and 600,572 at SF 0.1. The data tests used loopback isolation and tmpfs. Several checks shared the host on different cores. Spill bytes measure logical IPC writes.

Each comparison ran one build, then the other twice, then the first again. We report the mean of each build's two leg medians, or the mean of session totals per leg. Paired changes compare first appearances, then second appearances. Same-build changes compare the second leg to the first. First calls include worker startup after table registration and end after Python row conversion. CPU, GC, allocation and worker lifetime peak RSS come from separate profiles unless marked as timed actions.

Bounded mode used four cores, four Parquet readers, 32,768 state rows, 64 MiB tracked memory and 1 GiB live spill. The one-core bounded repeats used one reader. Serial mode disabled spill and used one core. Batch size was 8,192.

## Where the time went

The [previous Q20 study](dense-refill-and-worker-counters.md#q18-and-q20-startup-and-bounded-q20) saw higher warm latency in A. The two-key grouping loop shared code with Q17's single-key refill. We first compared P's original loop to A on the same generated inputs and limits.

* With one cold and twelve warm calls per leg at SF 0.25, Q20 warm time went from 303 to 278 ms. Paired changes were −38.1% and +40.9%. The thirteen-action total moved from 4.00 to 3.98 s.
* A separate 120-action comparison used one fresh and one parse-prestarted worker per leg with fifteen calls per worker. Session CPU moved from 7.26 to 6.81 s (+0.5%, −11.6%) and peak RSS rose 1.9%. Warm time fell 8.8% with 23.7% repeat variation on P. These checks could not tie the earlier slowdown to the refill branch.

For attribution we built separate Release CLIs with temporary stopwatch counters in [DecimalGroupRuns](../../src/RePark/Operators/Aggregates/DecimalGroupRuns.cs). We measured batch processing after each input pull, subtracted nested work and timed `Compact`, `WriteRun`, `Consolidate` and final merge enumeration separately. We paused the final timer while yielding a batch to the caller. The merge includes reading IPC and building Arrow output. We logged completed file sizes and bounds after the action. The installed wheels had no timers.

| Warm stage medians on A, ms | Q20, two runs | Q17, two runs |
| --- | ---: | ---: |
| Accumulate rows and grow buffer | 24.5, 10.2 | 74.8, 33.5 |
| Order and combine | 25.0, 90.9 | 31.3, 33.1 |
| Initial writes | 15.2, 27.7 | 76.4, 47.4 |
| Intermediate merges | 0, 0 | 86.7, 95.2 |
| Final merge | 108.4, 97.0 | 16.8, 23.1 |

Each run had a first action, six warm calls and a profile. On P, Q20 accumulation took 38.7 and 10.5 ms and final merging took 143.4 and 74.7 ms. Q20 needed eight decimal files, so all eight went straight to the final merge. All eight files had coefficients within Int32. Q17 had 34 initial decimal files and five intermediate files. Both queries used Int64 input keys. This suggested reducing the bytes written and read at the same group and reader limits.

## Run widths

The [writer](../../src/RePark/Operators/Aggregates/DecimalGroupPages.cs) now checks key width while measuring subtotal bounds. An Int32 subtotal can use Int32 keys when all keys in the run fit. For a matching count, both coefficient and count must fit. A larger key preserves the original key types without forcing a wider subtotal. A merge can narrow keys only if every input permits it. The existing conservative bounds still widen subtotal storage before the merge. Null keys and absent amounts retain their own validity bits. Public schemas and limits stay unchanged.

| Per action at SF 0.25 | Files | Bytes A → B |
| --- | ---: | ---: |
| Q20 initial decimal runs | 8 | 5,018,256 → 2,522,832 |
| Q17 initial decimal runs | 34 | 14,670,208 → 11,033,600 |
| Q17 intermediate decimal runs | 5 | 3,469,792 → 2,609,248 |

The [width tests](../../tests/RePark.Tests/DecimalRunWidthTests.cs) compare with the general reducer and cover both aggregate shapes, signed boundaries, nullable keys and sums, mixed-width inputs across carries, and widening before addition. The two tests for lower write volume failed on A and passed on B.

## End-to-end impact at SF 0.25

We ran Q20 then Q17 with A first, one first action, eight warm calls and three profiles per query and leg. The repeat reversed query and build order and used twelve warm calls. The following totals include other operators, including joins.

| A → B | Q20 | Q17 |
| --- | ---: | ---: |
| Runs per action | 24 → 24 | 55 → 55 |
| Written, MiB | 8.99 → 6.61 | 18.90 → 14.61 |
| Peak live spill, MiB | 8.59 → 6.21 | 6.17 → 4.64 |
| Peak tracked state, MiB | 4.78 → 4.78 | 12.41 → 12.41 |
| Worker allocation, MiB | 40.75 → 38.36 | 95.47 → 91.15 |
| Peak worker RSS, MiB | 255.8 → 251.4 | 287.6 → 270.0 |
| GC pauses, ms | 32.7 → 30.6 | 58.7 → 56.9 |

The file counts and peak live bytes were identical across all twelve profiles per query and build. Q20 writes varied by less than 1 KiB within each build. The repeat confirmed the reductions in worker allocation (5.9% for Q20, 4.6% for Q17). Peak worker RSS fell 8.8% and 3.5%, respectively. GC pauses rose 9.8% on Q20 and fell 15.0% on Q17. The reducer retains the original conservative memory reservation for each frame.

| Query and order | First action, ms | Warm, ms | Paired warm changes | Same-build warm changes, A and B | Session, s | Profiled CPU, ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q20, A first | 387 → 410 | 327 → 319 | −21.9%, +18.7% | −7.2%, +41.1% | 3.10 → 2.96 | 459 → 464 |
| Q20, B first | 386 → 402 | 235 → 262 | +17.8%, +5.5% | +5.9%, −5.1% | 3.39 → 3.62 | 386 → 465 |
| Q17, A first | 856 → 877 | 760 → 689 | −7.6%, −11.3% | +0.7%, −3.3% | 7.10 → 7.12 | 818 → 809 |
| Q17, B first | 852 → 803 | 668 → 612 | −14.1%, −3.1% | +3.8%, +17.1% | 8.74 → 8.85 | 777 → 735 |

Q17 warm medians fell 9.5% and 8.5%. Total session time rose 0.2% and 1.2%. Q20's first-call wait between schema and first batch rose from 275 to 300 ms and 273 to 288 ms. Through first batch the changes were +5.8% and +4.3%. Warm times and total times differed by order.

The [action diagnostic](tpch-cold-actions.md) ran B, A, A, B on Q20. In 120 timed calls, worker allocation per fifteen-action session fell from 616 to 580 MiB and GC pauses from 332 to 311 ms. CPU rose 2.9% (6.99 → 7.20 s) and elapsed time rose 1.8% (4.84 → 4.92 s). Warm time rose 8.3% (+10.7%, +6.3%) against 16.5% and 11.9% repeat variation. We need further evidence before attributing the warm slowdown to a particular stage.

### Q20 startup and repeated actions

We repeated Q20 with five four-action sessions per leg in both build orders, for 40 first calls. With A first, the first call went from 383 to 381 ms and the warm median rose 12.9% (+31.1%, −3.9%). With B first, the first call went from 417 to 376 ms and the warm median rose 15.7% (+12.9%, +18.8%), beyond 8.5% and 3.6% same-build variation. Four-action totals rose 5.9% and 2.6%, with mixed signs within each comparison.

On one core with 30 warm calls, both builds took 374 ms for the first action and 216 ms for the median warm action. Session time went from 7.71 to 8.55 s (+22.2%, +1.3%). A's two legs differed by 19.4%. The first ten warm calls averaged 214 and 214 ms on A and 213 and 215 ms on B. The last ten averaged 229 and 337 ms on A and 354 and 345 ms on B.

The four-core action diagnostic ran A, B, B, A with 40 calls per worker, 320 calls in all. We averaged the two worker modes per leg. Total time rose from 9.56 to 10.17 s (+6.3%, +6.5%) beyond 2.6% and 2.8% repeat variation. Worker CPU rose from 14.90 to 15.96 s (+6.4%, +7.7%). First calls rose 0.3%. Warm medians rose 2.8% (−1.6%, +7.1%) with 9.3% variation on B. Allocation fell 5.8%, GC pauses fell 4.3% and peak RSS rose 0.2%.

| Mean elapsed per warm action, ms | A first leg | B first leg | B second leg | A second leg |
| --- | ---: | ---: | ---: | ---: |
| Warm calls 1–13 | 280 | 290 | 341 | 281 |
| Warm calls 14–26 | 229 | 253 | 238 | 242 |
| Warm calls 27–39 | 188 | 200 | 185 | 193 |

The four-core gap was largest early in the session. The one-core pattern differed. Scheduler wait counters were unavailable. Keep the smaller files for the repeatable spill reduction, and treat the longer Q20 sessions as a regression. Compare IPC decoding, final merge CPU and compilation across the same action ranges before drawing a conclusion about the cause.

## Why we kept the existing sort

C packed two 24-bit offsets and a 16-bit source position into one unsigned value. It sorted the packed values and permuted the larger subtotal rows once. It used a charged pool rental and fell back for nulls, large distances, unavailable scratch space or more than 65,536 rows. Focused tests passed, including signed extremes, a long permutation cycle and wide subtotals that cancel.

The first ordering pass summed across Q20 files fell from 68.6 and 67.2 ms on B to 20.0 and 20.2 ms on C in the temporary CLIs. The complete query did worse. With four cores, the thirteen-action comparison rose from 3.58 to 4.16 s (+20.4%, +12.3%) beyond 7.6% and 0.3% repeat variation. First actions rose 4.4% and profile CPU rose 43.8%. Worker JIT compilation rose from 37 to 154 ms in the profiles. These observations do not establish the cause.

One-core bounded tests with two eleven-action sessions per leg showed a 1.9% increase in total time (+2.4%, +1.3%) against 0.8% and 0.3% variation. The reversed 25-action repeat changed by +0.4% with mixed signs. First calls rose 2.3% and 2.8%.

The [isolated filtered sum](decimal_pair_sum.py) checked 135,985 groups against DuckDB after each Arrow result. Each leg warmed once, timed seven pulls and profiled once. Warm medians changed from 198 to 216 ms (+11.5%, +7.4%) with B first, then 217 to 197 ms (−16.7%, −0.5%) with C first. The two B legs differed by 14.0% in the latter test. CPU fell 5.7% and 6.2%, yet the end-to-end cost and inconsistent warm results did not justify retaining the extra sort.

## Regression controls at SF 0.1

Each 22-query comparison used one session, two warm calls and one profile per query and leg. We summed query medians except for peaks, where we used the highest value in each leg.

| A → B | Serial | Bounded |
| --- | ---: | ---: |
| First actions, s | 4.65 → 4.61 | 4.93 → 4.98 |
| Warm medians, s | 0.984 → 0.969 | 1.506 → 1.479 |
| Paired warm changes | −0.5%, −2.5% | −0.6%, −2.9% |
| Same-build warm changes, A and B | +1.3%, −0.8% | +5.0%, +2.6% |
| Profiled worker CPU, s | 0.972 → 0.967 | 2.176 → 2.111 |
| Worker allocation, MiB | 189.61 → 189.89 | 274.87 → 273.22 |
| GC pauses, ms | 63.7 → 63.7 | 158.9 → 163.4 |
| Peak worker RSS, MiB | 161.2 → 157.2 | 220.9 → 221.9 |
| Written, MiB | 0 → 0 | 28.82 → 27.99 |

The 1.5% serial and 1.8% bounded reductions in warm totals fell within repeat variation in at least one pair. The serial suite cannot exercise the changed IPC layout. With B first, seven serial sessions per leg gave first-action changes of +3.3% on Q20, +0.5% on Q18 and +0.6% on Q3. With A first and query order reversed, the changes were +0.3%, +0.2% and −0.3%. Q20's schema-to-first-batch difference shrank from +5.4% to less than 0.1%. Q3's warm increases were 0.6% and 2.0%.

* Bounded Q7 and Q15 warm times rose 1.0% and 6.5% initially. The repeat with three sessions per leg and seven warm calls per session gave +1.3% and +1.1%. Q7's increases (+1.6%, +1.0%) exceeded the 0.8% repeat variation, a difference of 0.64 ms. Q15 profiled CPU rose 15.8% with up to 24.5% variation. The same repeat gave +1.9% on warm Q17, −0.9% on Q18 and −7.0% on Q20. Q17 did not spill at this scale.
* The largest bounded warm increases affected Q19 (+23.2%), Q4 (+11.9%), Q11 (+8.5%) and Q9 (+7.6%). With two sessions and eight warm repeats these became −6.1%, +5.1%, −13.3% and −4.5%, respectively. Q4 had up to 12.5% repeat variation. Q9's initial 53.1% rise in profiled CPU reversed to −3.6%. Q19 CPU rose 12.2% (+7.7%, +17.1%) and remains a control.

With trial C against A, warm totals changed by −2.4% in the serial suite and −0.3% in the bounded suite. The separate bounded control run gave +9.0% on Q20 (−5.2%, +27.1%) and +38.5% on Q17 (+5.6%, +71.8%), with 61.3% variation on C for Q17. We excluded C from the selected results.

## Verification and resource limits

The 18 matrices checked 3,836 timed calls against DuckDB and collected 684 separate profiles. The action comparisons checked another 560 calls. The isolated pair test verified another 56 timed results and eight profiles. All 692 profiles released tracked state and live spill. Counts include the discarded trial.

The [resource supervisor](../../scripts/ci/watch_resources.py) sampled every 250 ms. Peak sampled process-tree RSS was about 0.75 GiB for the two main Q20 and Q17 comparisons and under 0.62 GiB for the selected 22-query comparisons. Successful runs retained over 94 GiB of available RAM, 57 GiB of free scratch space and 450 GiB of free checkout space. Sampling can miss short peaks. The measurements establish file sizes and result equivalence on generated inputs. They do not establish physical disk throughput or production latency.

## Reproduction

Follow the [RAM-backed setup](ram-backed-analytical-checks.md#reproduce-safely-on-linux) through `run_checked` and build the [Release wheels](decimal-spill-sort-startup.md#reproduction). Set P, A, B and C to the corresponding installed Python paths. Use the drivers at `b40d8e4` and the [matrix helper](decimal-refill-and-pair-index.md#reproduction) through the definition of `bounded`. After the two interpreter paths, each call specifies scale, sessions per leg, warm calls per session and separate profiles per leg. Select physical cores available to the process.

```bash
cpus=(1 3 2 5)
matrix before "$P" "$A" .25 1 12 3 "${bounded[@]}" --queries 20 --schema-timings
matrix narrow "$A" "$B" .25 1 8 3 "${bounded[@]}" --queries 20,17 --schema-timings
matrix sort "$C" "$B" .25 1 12 3 "${bounded[@]}" --queries 20 --schema-timings
matrix reverse "$B" "$A" .25 1 12 3 "${bounded[@]}" --queries 17,20 --schema-timings
matrix slow "$B" "$A" .1 2 8 3 "${bounded[@]}" --queries 19,11,9,4
cpus=(8 9 10 11)
matrix cold-ab "$A" "$B" .25 5 3 3 "${bounded[@]}" --queries 20 --schema-timings
matrix cold-ba "$B" "$A" .25 5 3 3 "${bounded[@]}" --queries 20 --schema-timings
cpus=(8)
matrix single "$B" "$C" .25 2 10 3 --mode bounded --queries 20 --schema-timings
matrix back "$C" "$B" .25 1 24 3 --mode bounded --queries 20 --schema-timings
matrix steady "$A" "$B" .25 1 30 3 --mode bounded --queries 20 --schema-timings
cpus=(7)
matrix first "$B" "$A" .1 7 4 3 --mode serial --queries 20,18,3 --schema-timings
matrix fresh "$A" "$B" .1 7 4 3 --mode serial --queries 3,18,20 --schema-timings
cpus=(18 19 20 21)
matrix base-serial "$A" "$B" .1 1 2 1 --mode serial
matrix base-bounded "$A" "$B" .1 1 2 1 "${bounded[@]}"
matrix repeat-b "$B" "$A" .1 3 7 2 "${bounded[@]}" --queries 7,15,17,18,20 --schema-timings
cpus=(12 13 14 15)
matrix serial "$A" "$C" .1 1 2 1 --mode serial
matrix bounded "$A" "$C" .1 1 2 1 "${bounded[@]}"
matrix controls "$C" "$A" .1 3 6 2 "${bounded[@]}" --queries 15,7,20,18,17 --schema-timings
```

For the three Q20 action comparisons use paired fresh and parse-prestarted workers. Each call below runs a complete four-leg comparison. The worker counter observations follow each timed call.

```bash
q20_actions() {
    local name=$1 warm=$2 leg=0
    shift 2
    for interpreter in "$@"; do
        leg=$((leg+1))
        run_checked "$name-$leg" taskset -c 1,3,2,5 "$interpreter" \
            -m tools.benchmarks.tpch_cold_actions --query 20 --scale-factor .25 \
            --runs 1 --warm-repeats "$warm" --max-memory-bytes 67108864 --max-state-rows 32768 \
            --execution-parallelism 4 --parquet-parallelism 4 --worker-totals --worker-residency \
            --output "$scratch/$name-$leg.json"
    done
}
q20_actions old 14 "$A" "$P" "$P" "$A"
q20_actions new 14 "$B" "$A" "$A" "$B"
q20_actions long 39 "$A" "$B" "$B" "$A"
```

For the isolated pair sum, run one invocation per leg on the same core. Each invocation generates and hashes its lineitem input and compares each group against DuckDB after pulling the Arrow result.

```bash
leg=0
for interpreter in "$B" "$C" "$C" "$B" "$C" "$B" "$B" "$C"; do
    leg=$((leg+1))
    run_checked "pair-$leg" taskset -c 6 "$interpreter" \
        -m tools.benchmarks.decimal_pair_sum --scale-factor .25 --runs 7
done
```
