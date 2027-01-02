# Dense decimal refills and worker counters

**Keep the refill index for repeated groups.** On generated data with 864 recurring keys it eliminated all 584 spill runs. Bounded Q17 at SF 0.25 wrote 4.5% fewer bytes across 55 runs, down from 60. Its larger runs raised peak live spill by 4.7%. Provision for peak live bytes even when total writes fall.

| Wheel | Revision | Linux x64 Release SHA-256 |
| --- | --- | --- |
| T, PR #100 | `174efa6` | `8a00cfb5c5eaa9836e16d836a42c97e3f917c7d536d20acdbb7fa6ea0cabedca` |
| P, earlier PR #101 | `3861b71` | `9bdd5fe1a8b33ce830b58bc23c071426658ae25210a670742f15f361807c1a5f` |
| A, baseline | `802eedb` | `912b166b68a8960e5c1d980a30dc45b9a6568f7ebc6a5af198f287f210211cc3` |
| D, selected | `6e9219d` | `2c516b9352736f6153ab85e2cbda099d2f05a57a25a448cdd200a36859716d98` |

The three previous wheels matched their [recorded digests](decimal-refill-and-pair-index.md). All use package 0.100.0, SDK 11.0.100, Python 3.12.3 and PyArrow 26.0.1. DuckDB and its TPC-H extension were both 2.0.0. We used generated Parquet inputs, including 600,572 lineitem rows at SF 0.1 and 1,499,579 at SF 0.25, under loopback-only isolation. All input data and spill files lived on tmpfs. These are logical writes on a shared Linux host. Other checks ran on separate cores during part of the study.

Each comparison runs one wheel, the other twice, then the first again. We average each wheel's two leg medians and compare first appearances, then second appearances. Same-wheel variation compares the second leg to the first for each wheel. Sessions use the mean total time per session in each leg. Separate profiles report worker CPU, managed allocation, GC pauses, process lifetime peak RSS and tracked query resources. Serial matrices use one core without spill. Bounded matrices use four cores and four readers per client, 32,768 state rows, 64 MiB of tracked memory and 1 GiB of live spill. Both use 8,192-row batches.

## What changed

The [previous reducer](decimal-refill-and-pair-index.md#q17-spill-runs-at-sf-025) could reclaim slots when duplicate keys occupied at least a fifth of a full run. It appended one row per subsequent input, including duplicates. The [range sorter](../../src/RePark/Operators/Aggregates/DecimalGroupRangeSort.cs) now copies the key positions into reclaimed space at the end of the charged buffer. The pooled array returns before the next input pull. If the index would leave at most four fifths of the buffer available for groups, the reducer keeps the original append behavior.

A repeated key updates its exact sum and non-null count in place. The index includes a null bucket and some space beyond the observed keys. A key outside the range or a new group that would overlap the index gives the tail back to [ordinary appends](../../src/RePark/Operators/Aggregates/DecimalGroupRuns.cs). A surviving index orders the last groups directly. Two-key sums keep their existing strategy.

The [regression cases](../../tests/RePark.Tests/DecimalSumCountSpillTests.cs) exposed two errors during development. An unsigned subtraction could map the smallest signed key into the padding above the largest key. A signed lower-bound check now rejects it. Flushing a full index after one refill could also force a spill after long stretches of duplicates. D always returns the index storage first. The cases with 256 and 1,024 extra duplicates both finish under a one-byte spill limit.

## Recurring keys

We disabled adaptive grouping to isolate ordered aggregation on a single CPU. One 1,280-row block starts with 1,024 rows across 768 even keys and adds 256 rows across 96 odd keys. Repeating the block 512 times gives 655,360 rows. The first pass leaves 768 groups in 1,024 slots. At the next full buffer A has 864 groups, above its 819-group refill threshold. D can still update all 864 groups directly.

| Metric per action, A → D | A first | D first |
| --- | ---: | ---: |
| First SQL action through Arrow, ms | 276.6 → 150.2 | 276.4 → 129.8 |
| Median warm, ms | 412.6 → 47.0 | 357.0 → 46.0 |
| Paired warm changes | −88.6%, −88.6% | −86.5%, −87.8% |
| Same-wheel warm changes, A and D | +1.8%, +1.3% | +2.3%, −7.8% |
| Total for ten actions, s | 3.65 → 0.57 | 3.49 → 0.57 |
| Worker CPU, ms | 159.5 → 42.3 | 184.9 → 69.0 |
| Worker allocation, MiB | 45.72 → 0.21 | 45.72 → 0.21 |
| GC pause, ms | 9.05 → 3.94 | 8.10 → 4.70 |
| Peak worker RSS, MiB | 126.7 → 109.4 | 122.2 → 113.4 |

All 80 timed results matched the expected keys in order, sums and counts. All 24 profiles released tracked resources. Peak tracked memory fell from 933,920 to 166,944 bytes. Writes fell from 8,344,192 bytes to zero and peak live spill from 328,624 bytes to zero. This fixture deliberately keeps the distinct keys within index capacity. Q17 below outgrows it.

## Q17 at SF 0.25

| Per action | Runs A → D | Bytes A → D |
| --- | ---: | ---: |
| Initial decimal files | 39 → 34 | 15,376,720 → 14,670,208 |
| Intermediate decimal merges | 5 → 5 | 3,689,264 → 3,469,792 |
| Other operators | 16 → 16 | 1,680,168 → 1,680,168 |
| Total | 60 → 55 | 20,746,152 → 19,820,168 |

We repeated the [earlier attribution](decimal-refill-and-pair-index.md#q17-spill-runs-at-sf-025) with temporary Release CLIs. We timed successful `TryCompactRange` calls with a stopwatch, logging counts after stopping it. On D we also recorded `FileBytes` after the initial and intermediate writes. One first action, three warm calls and one profile gave identical row counts for each build. Timing the calls excludes subsequent index lookups and I/O.

A made 38 refill passes and 38 ordering passes per action. Their median summed times were 13.0 and 21.0 ms. D made 33 refill passes and 34 ordering passes including a shorter final run. Median sums were 16.4 and 21.7 ms. **Fewer files did not reduce total compaction time here.** Peak tracked state held at 12.41 MiB. Peak live spill increased from 6,178,688 to 6,471,552 bytes.

| Installed wheels, A → D | Nine actions, A first | Thirteen actions, D first |
| --- | ---: | ---: |
| Through first schema, ms | 115.9 → 110.1 | 117.1 → 113.4 |
| Through first batch, ms | 918.7 → 1,049.6 | 945.5 → 944.2 |
| Python row conversion, ms | 0.15 → 0.19 | 0.19 → 0.19 |
| Complete first action, ms | 919.5 → 1,050.6 | 946.2 → 945.6 |
| Median warm, ms | 803.8 → 780.3 | 684.3 → 687.6 |
| Paired warm changes | −5.1%, −1.0% | −10.6%, +14.1% |
| Same-wheel warm changes, A and D | +10.8%, +15.6% | −18.9%, +3.4% |
| Session total, s | 7.50 → 7.71 | 9.55 → 9.71 |
| Paired session changes | +12.8%, −6.0% | −4.8%, +8.5% |
| Same-wheel session changes, A and D | +14.2%, −4.8% | −6.3%, +6.8% |
| Worker CPU, ms | 852.8 → 849.7 | 799.0 → 817.3 |
| Worker allocation, MiB | 96.70 → 95.45 | 96.71 → 95.45 |
| GC pause, ms | 74.7 → 62.4 | 75.5 → 67.0 |
| Peak worker RSS, MiB | 299.3 → 282.9 | 295.4 → 308.5 |

The write and allocation reductions held in both orders. First actions changed by +38.6% and −6.5% in the first comparison, then −20.0% and +23.4% in the second. Total session time rose 2.8% and 1.6%, with mixed changes between pairs. We saw no reliable Q17 latency gain. Keep the original state and spill limits.

## CPU and memory during the same actions

The [earlier comparison](decimal-refill-and-pair-index.md) reported 10.2% more Q9 peak RSS and 20.8% more Q21 CPU in separate profiles. To check the same revisions, we ran P and A with the [action diagnostic](tpch-cold-actions.md). The new `--worker-residency` flag reads Linux `VmRSS` and `VmHWM` after each timer, without sending an extra request. It checks process start ticks against the CPU observation. RSS is approximate. The high-water mark covers the lifetime of that worker through the read. Process CPU covers the enclosing counter interval at OS tick resolution.

Each of six legs ran Q9, Q21 and Q20 in that order. We ran A twice as a control, then P, A, A, P. Every invocation used a fresh worker and one with two previous parse requests. For each leg we averaged their session CPU sums, elapsed sums, warm medians and final high-water marks. The 36 workers returned 552 verified results with matching schemas and no spill files left over.

| Per session | A controls | P → A | Paired changes | P and A repeat changes |
| --- | ---: | ---: | ---: | ---: |
| Q9 CPU, s | 3.83, 3.32 | 3.667 → 3.780 | −0.4%, +6.9% | −10.7%, −4.1% |
| Q9 peak RSS, MiB | 254.2, 260.5 | 250.1 → 252.5 | +0.6%, +1.3% | +3.2%, +3.9% |
| Q21 CPU, s | 3.50, 3.53 | 3.373 → 3.150 | −2.6%, −10.5% | +3.5%, −5.0% |
| Q21 peak RSS, MiB | 200.8, 194.2 | 200.9 → 202.4 | +1.6%, 0.0% | +3.2%, +1.5% |
| Q20 CPU, s | 9.94, 8.71 | 8.895 → 8.915 | +6.6%, −5.9% | +3.9%, −8.3% |
| Q20 peak RSS, MiB | 254.3, 279.2 | 275.2 → 258.0 | −4.5%, −8.0% | +0.9%, −2.9% |

Q9 and Q21 each ran thirteen actions per worker at SF 0.1. Q9 elapsed time rose 3.7% and its warm median rose 6.3%. The two unchanged controls differed by 11.9% and 19.4%, respectively. Q21 elapsed time fell 6.6% and warm time fell 10.8%. Q20 ran twenty actions at SF 0.25. Its total time stayed near 5.86 s, while the warm median rose 4.6% with 15.9% variation on the controls.

The large Q9 RSS and Q21 CPU increases did not recur. The diagnostic measures whole-worker behavior and cannot attribute CPU to individual IPC reads. Keep the current join buffers and reader settings. Check IPC page counts in a separate trace before revisiting buffer reuse.

## Q18 and Q20 startup and bounded Q20

At SF 0.1 the serial check ran six sessions per leg with three warm calls and two profiles per query. First actions include launching the worker after registration. The wait for data subtracts the schema interval from the first pull within each action. Independent medians need not add up.

| A → D, ms | Q18 | Q20 |
| --- | ---: | ---: |
| Through schema | 80.5 → 81.8 | 117.9 → 118.3 |
| Schema to first batch | 167.5 → 169.2 | 107.5 → 105.2 |
| Through first batch | 248.8 → 249.8 | 225.2 → 223.3 |
| Complete first action | 249.5 → 250.5 | 225.8 → 224.1 |
| Warm | 51.5 → 50.7 | 46.5 → 45.4 |

First-action changes were +4.2% and −3.3% for Q18, +3.0% and −4.5% for Q20. Worker allocation held at 22.95 and 12.18 MiB, respectively. Python row conversion took less than 0.15 ms. Neither query shows a reliable startup change.

**Bounded Q20 needs a quieter repeat.** At SF 0.25, 223,984 rows took the two-key ordered path in each profile. They bypass the new single-key index but use the same row loop. The first comparison used one session with eight warm calls per leg. The repeat used two sessions with ten warm calls each on another set of four cores. Both took three profiles per leg.

| A → D | A first | D first |
| --- | ---: | ---: |
| Complete first action, ms | 428 → 422 | 671 → 747 |
| Warm, ms | 265 → 299 | 435 → 539 |
| Paired warm changes | +43.5%, −10.8% | +17.4%, +31.7% |
| Same-wheel warm changes, A and D | +30.2%, −19.0% | −17.8%, −7.8% |
| Worker CPU, ms | 402 → 791 | 590 → 600 |
| Paired CPU changes | +130.7%, +72.9% | −27.4%, +36.2% |
| Same-wheel CPU changes, A and D | +43.0%, +7.2% | −15.2%, +59.1% |

Each profile wrote 24 runs, around 8.99 MiB. Worker allocation stayed near 40.75 MiB and peak tracked state stayed at 4.78 MiB. Peak worker RSS rose 3.4% and 2.8%. GC pauses rose 9.0% and 7.4%. The 96.7% profiled CPU increase in the first comparison shrank to 1.8% in the repeat.

On the second CPU set we also ran D, A, A, D with the action diagnostic, two workers per leg and twenty actions per worker. Across 160 calls the session CPU sum rose 3.7% (13.08 → 13.56 s), within A's 8.8% variation. Elapsed time rose 7.8% (8.63 → 9.31 s). Warm time rose 10.0% (+7.6%, +12.4%) with 5.0% and 9.7% same-wheel variation. Peak RSS rose 1.4%. The profiled CPU spike failed to repeat, while the warm slowdown merits a separate control.

The pipeline producing 135,985 groups accounted for 179 → 374 ms of self time in the first comparison and 253 → 202 ms in the second. Worker JIT compilation moved from 67 → 234 ms and 109 → 185 ms. These intervals can overlap and should not be added. Profile the two-key loop separately from reader work and compilation before attributing the slowdown.

We then synchronized Q20 actions across two clients on disjoint CPU sets, swapping A and D between them. Each of six rounds included one cold action, twelve warm calls and three profiles on each worker. All 96 pairs overlapped. With identical wheels the second client's warm median differed by −22.4% on A and −1.4% on D. In the four mixed rounds paired warm changes for D relative to A were +36.5%, +12.3%, −3.4% and +0.7%. The mean of the four medians rose 11.2% (312 → 347 ms). Session totals rose 4.7% with mixed signs. Profiled CPU fell 2.8%, allocation stayed at 40.74 MiB and peak RSS fell 2.7%. Isolate two-key accumulation and the merge in the next study. These measurements cannot distinguish a code regression from host contention.

## Two simultaneous clients on Q7 and Q8

This compares T with D across the full PR at SF 0.1. Each client used four separate physical cores. The [matrix driver](run_tpch_matrix.py) synchronized every action and verified a positive overlap for each pair. We ran Q7 then Q8 with T first, then reversed both query order and wheel order. Each leg used three sessions with ten warm repeats plus three profiles per client and query. We averaged the two client medians in each leg. The 1,056 timed actions and 96 profiles gave 576 overlapping pairs. The shortest overlap was 21.3 ms. Neither query spilled.

| T → D | First action, ms | Warm, ms | Paired warm changes | Same-wheel warm changes, T and D | Peak worker RSS, MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q7, T first | 351 → 287 | 60.3 → 57.9 | −7.8%, +0.2% | −10.3%, −2.5% | 214.0 → 210.9 |
| Q7, D first | 258 → 246 | 58.9 → 55.0 | −4.0%, −9.5% | −7.0%, −12.4% | 218.7 → 210.5 |
| Q8, T first | 264 → 389 | 54.5 → 55.5 | +13.9%, −8.3% | +17.7%, −5.2% | 226.2 → 220.3 |
| Q8, D first | 310 → 245 | 56.9 → 51.3 | −2.4%, −16.3% | +11.1%, −4.7% | 226.4 → 230.8 |

Q7 peak RSS fell in all four pairs. Q8 first-action time rose 47.6% initially (+107.3%, −6.5%) and fell 20.8% in reverse order. The Q8 CPU change also reversed (+20.8%, −7.7%), as did GC pause time (+19.1%, −26.9%). Worker allocation stayed within 0.1% on both queries. We did not reproduce a consistent slowdown or an increase in Q7 memory under concurrent load. Leave the reader and allocator defaults alone.

## All 22 queries at SF 0.1

Each leg used one session per query with two warm calls and one profile. We summed per-query medians within each leg except for peaks, where we used the largest query value. These short checks help choose what to repeat.

| A → D | Serial | Bounded |
| --- | ---: | ---: |
| First actions, s | 6.51 → 5.99 | 5.30 → 5.29 |
| Warm medians, s | 1.306 → 1.239 | 1.697 → 1.534 |
| Paired warm changes | −6.0%, −4.0% | −5.0%, −13.9% |
| Same-wheel warm changes, A and D | −11.9%, −10.0% | +7.1%, −3.0% |
| Worker CPU, s | 1.28 → 1.22 | 2.68 → 2.16 |
| Worker allocation, MiB | 189.54 → 189.65 | 274.49 → 274.64 |
| GC pauses, ms | 111.9 → 108.0 | 175.8 → 172.9 |
| Peak worker RSS, MiB | 157.2 → 159.6 | 247.5 → 228.9 |
| Peak tracked state, MiB | 58.46 → 58.46 | 9.96 → 9.96 |
| Written, MiB | 0 → 0 | 28.82 → 28.82 |

The serial warm total fell 5.1% and the bounded total fell 9.6%. Neither improved beyond repeat variation in both pairs. Q17 did not spill at this scale. Its short bounded warm change of −40.8% does not measure the spill optimization.

Serial warm increases over 10% affected Q2 (+38.3%), Q3 (+42.1%), Q4 (+30.0%) and Q11 (+21.1%). Reversing both query and wheel order with four sessions and six repeats gave +6.0%, +3.7%, −2.0% and −2.6%, respectively. Q3 moved from 40.8 to 42.3 ms (+3.8%, +3.6%) with 2.4% or less repeat variation. Carry it as a control. Serial Q3 cannot use the changed spill path.

Bounded warm increases over 10% affected Q7 (+11.3%), Q15 (+23.5%) and Q19 (+20.4%). Reversing the order with three sessions and six repeats gave +10.4%, +17.9% and −12.3%. Q7's two changes (+1.4%, +19.5%) straddled 18.0% repeat variation. Q15 rose in both pairs (+25.7%, +10.0%), with 12.5% repeat variation on D. Q12 first actions rose 11.7% at first and 4.5% in the repeat. Recheck Q15 and single-client Q7 with a stable host load.

A separate bounded repeat with two sessions and six warm calls changed warm medians by −5.8% for Q9, −15.3% for Q17, −15.5% for Q20 and −0.6% for Q21. The Q20 result at SF 0.1 goes in the opposite direction from SF 0.25. Q9 profiled CPU rose 39.2% (+41.2%, +37.2%). Q21 profiled CPU rose 13.7% with opposite signs in the two pairs.

The same D, A, A, D worker diagnostic as Q20 covered 208 more timed calls at SF 0.1. Q9 CPU rose 2.2% (3.900 → 3.988 s) and session time rose 0.3%. Q21 CPU fell 3.0% (3.705 → 3.595 s) and session time fell 5.8%. Peak RSS changed by −5.8% and −1.6%, respectively. The large profile differences did not recur during these calls.

## Verification and limits

The eleven matrices verified 2,996 timed results against DuckDB. The simultaneous Q20 comparison added 156 and the action diagnostics added 920. The repeated-key fixture checked another 80 results against exact expected values. All 492 separate profiles returned tracked memory and spill to zero.

The [resource supervisor](../../scripts/ci/watch_resources.py) sampled at 250 ms. The largest sampled process tree was 0.76 GiB across the two Q17 matrices, 0.63 GiB across both 22-query suites and 1.20 GiB across the two Q7 and Q8 matrices. We observed at least 71 GiB of available memory, 56 GiB free in scratch and 447 GiB free on the checkout volume in successful runs. Samples can miss short peaks. These checks do not establish SSD throughput, isolated machine performance or a release-wide speedup.

## Reproduction

Follow the [RAM-backed setup](ram-backed-analytical-checks.md#reproduce-safely-on-linux) through `run_checked`. Build [Release wheels](decimal-spill-sort-startup.md#reproduction), set T, P, A and D to the corresponding absolute interpreter paths and use drivers from `6e9219d`. Choose distinct physical cores available on the host.

Use the [matrix helper](decimal-refill-and-pair-index.md#reproduction) through the definition of `bounded`. Its numeric arguments after the interpreters are scale factor, sessions per leg, warm calls per session and separate profiles per leg.

```bash
cpus=(1 3 2 5)
matrix spill "$A" "$D" .25 1 8 3 "${bounded[@]}" --queries 17,20 --schema-timings
matrix rev "$D" "$A" .25 1 12 3 "${bounded[@]}" --queries 17 --schema-timings
matrix serial "$A" "$D" .1 1 2 1 --mode serial
matrix bounded "$A" "$D" .1 1 2 1 "${bounded[@]}"
matrix confirm "$D" "$A" .1 2 6 2 "${bounded[@]}" --queries 9,17,20,21
cpus=(6)
matrix short "$D" "$A" .1 4 6 2 --mode serial --queries 11,4,3,2 --schema-timings
cpus=(8 9 10 11 12 13 14 15)
shared=("${bounded[@]}" --clients 2 --synchronize-clients)
matrix clients "$T" "$D" .1 3 10 3 "${shared[@]}" --queries 7,8
matrix reverseclients "$D" "$T" .1 3 10 3 "${shared[@]}" --queries 8,7
cpus=(12)
matrix startup "$A" "$D" .1 6 3 2 --mode serial --queries 18,20 --schema-timings
cpus=(16 17 18 19)
matrix follow20 "$D" "$A" .25 2 10 3 "${bounded[@]}" --queries 20 --schema-timings
matrix controls "$D" "$A" .1 3 6 2 "${bounded[@]}" --queries 19,15,12,7
```

For simultaneous CPU and RSS observations, run the following from the same shell.

```bash
action_check() {
    local label=$1 interpreter=$2 query=$3 scale=.1 warm=12
    if [[ "$query" == 20 ]]; then scale=.25; warm=19; fi
    run_checked "$label-$query" taskset -c "$cores" "$interpreter" \
        -m tools.benchmarks.tpch_cold_actions --query "$query" --scale-factor "$scale" \
        --runs 1 --warm-repeats "$warm" --max-memory-bytes 67108864 --max-state-rows 32768 \
        --execution-parallelism 4 --parquet-parallelism 4 --worker-totals --worker-residency \
        --output "$scratch/$label-$query.json"
}
cores=1,3,2,5
for leg in ctrl1 ctrl2 p1 a1 a2 p2; do
    interpreter=$A
    if [[ "$leg" == p* ]]; then interpreter=$P; fi
    for query in 9 21 20; do action_check "$leg" "$interpreter" "$query"; done
done
cores=16,17,18,19
action_check new1 "$D" 20
action_check base1 "$A" 20
action_check base2 "$A" 20
action_check new2 "$D" 20
cores=1,3,2,5
for leg in new1 base1 base2 new2; do
    interpreter=$A
    if [[ "$leg" == new* ]]; then interpreter=$D; fi
    for query in 9 21; do action_check "$leg" "$interpreter" "$query"; done
done
```

For the mixed-wheel check, save this script as `twins.sh` in scratch. Both workers must share the process group and the synchronization directory for each round.

```bash
set -euo pipefail
mkdir "$1/gate"
run_client() {
 local cpus=$1 python=$2 tag=$3 index=$4
 taskset -c "$cpus" "$python" -I tools/benchmarks/tpch.py \
    --runs 1 --warm-repeats 12 --profile-repeats 3 --phase-timings --schema-timings \
    --memory-phases --synchronize-directory "$tag/gate" --synchronize-client "$index" \
    --synchronize-clients 2 --synchronize-timeout 120 \
    --queries 20 --scale-factor .25 --batch-size 8192 --duckdb-threads 4 \
    --execution-parallelism 4 --parquet-parallelism 4 --max-state-rows 32768 \
    --max-memory-bytes 67108864 --output "$tag/$index.json" > /dev/null
}
run_client 8,9,10,11 "$2" "$1" 0 &
left=$!
run_client 12,13,14,15 "$3" "$1" 1 &
right=$!
wait "$left"
wait "$right"
python3 - "$1" <<'PY'
from pathlib import Path
from sys import argv
from tools.benchmarks.run_tpch_matrix import load_artifact, synchronized_evidence
assert len(synchronized_evidence([load_artifact(Path(argv[1]) / f"{c}.json") for c in range(2)])["actions"])==16
PY
```

Launch each round from the checkout with the same limits and guard.

```bash
for leg in aa ad1 da1 da2 ad2 dd; do
    left=$A
    right=$A
    if [[ "${leg:0:1}" == d ]]; then left=$D; fi
    if [[ "${leg:1:1}" == d ]]; then right=$D; fi
    mkdir "$scratch/$leg"
    run_checked "paired-$leg" bash "$scratch/twins.sh" "$scratch/$leg" "$left" "$right"
done
```

For the recurring-key fixture, write one uncompressed file with dictionary encoding disabled. Use the same file for all eight legs. Run on one CPU in A, D, D, A then D, A, A, D order. Each leg uses a fresh session, one cold call, nine warm calls and three separate profiles. Verify results outside the timed section.

```python
import sys
from collections import Counter
from pathlib import Path
from time import perf_counter

import pyarrow as pa
import pyarrow.parquet as pq
from repark_dotnet import Session


def recurring_keys(root: Path) -> None:
    path = root / "dense.parquet"
    block = [2 * (i % 768) for i in range(1024)] + [2 * (i % 96) + 1 for i in range(256)]
    if not path.exists():
        keys = block * 512
        table = pa.table({
            "k": pa.array(keys, type=pa.int64()),
            "v": pa.array([1] * len(keys), type=pa.decimal128(18, 0)),
        })
        pq.write_table(table, path, compression="NONE", use_dictionary=False)
    expected = [(k, n * 512, n * 512) for k, n in sorted(Counter(block).items())]
    sql = "SELECT k,SUM(v) AS total,COUNT(v) AS n FROM t GROUP BY k"
    spill = root / "dense-spill"
    spill.mkdir(exist_ok=True)
    with Session(
        max_state_rows=1024, max_memory_bytes=4 << 20,
        adaptive_aggregation=False, spill_directory=spill, reuse_worker=True,
    ) as session:
        session.read.parquet(path).createOrReplaceTempView("t")
        for _ in range(10):
            start = perf_counter()
            result = session.sql(sql).toArrow()
            print(perf_counter() - start)
            assert [(r["k"], r["total"], r["n"]) for r in result.to_pylist()] == expected
        for _ in range(3):
            print(session.sql(sql).profile())
    assert not list(spill.rglob("*"))


if __name__ == "__main__":
    recurring_keys(Path(sys.argv[1]))
```

Save the snippet as `dense.py` in scratch. Run each leg with a unique label and the corresponding interpreter.

```bash
for leg in A1 D1 D2 A2 D3 A3 A4 D4; do
    interpreter=$A
    if [[ "$leg" == D* ]]; then interpreter=$D; fi
    run_checked "dense-$leg" taskset -c 21 "$interpreter" "$scratch/dense.py" "$scratch"
done
```
