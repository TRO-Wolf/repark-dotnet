# Bounded decimal aggregation, single-batch sort and startup

This study follows the [integer grouping comparison](integer-group-pages.md#larger-bounded-input). It targets three observed costs on generated data. Q17 allocated about 1,494 MiB and spilled 180 MiB per bounded execution. Serial Q16 lost time in its final sort. For small requests the worker paid for serialization metadata before executing a plan.

## Decisions and controls

- Keep a typed spill reducer if it lowers worker allocation and spill in both orders without a repeatable slowdown. Check exact coefficients, matching non-null counts, quota failures and cleanup.
- Keep the resident sort specialization if its self time and Q16 warm medians improve beyond same-build drift in both orders. Preserve null placement, UTF-8 ordering, stable ties, sliced inputs and cancellation.
- Keep the worker cache change if fresh first actions improve in both orders. Check cache identity and reuse, new source binding, warm requests and the independent parse-only probe.

All three changes are in C#. They leave the Python API and runtime defaults intact. Measurements compare the combined changes against A. Only the pre-comparison diagnostic isolates the decimal change, and it uses an unbundled CLI. Exclude that diagnostic from timing comparisons.

| Linux x64 wheel | Revision | SHA-256 |
| --- | --- | --- |
| A, baseline | `4e13950` | `0d1d2457731393edce1d54045f71bc3523b712992d08842731bd2a608ec52e33` |
| B, candidate | `47c1874` | `8a00cfb5c5eaa9836e16d836a42c97e3f917c7d536d20acdbb7fa6ea0cabedca` |

Both Release wheels report version 0.100.0. The shared Linux host used .NET SDK 11.0.100, Python 3.12.3, PyArrow 26.0.1 and DuckDB 2.0.0 with the matching TPC-H extension wheel. A rebuilt to the exact checksum in the previous study. Runs alternated A1, B1, B2, A2 on fixed cores. The two comparisons are A1 versus B1 and A2 versus B2. We report the mean of the two leg medians for each build, including profile medians when repeated. Changes are relative to A. Times include the Python call and result conversion. The independent parse-only worker is outside those timings.
## Q17 under a state limit

At SF 0.25, Q17 reads 1,499,579 line items. The four-core bounded run used 64 MiB of tracked memory, 32,768 state rows, a 1 GiB live spill limit and 8,192-row batches. Each leg ran Q16 then Q17, with one fresh session, two warm actions and two separate profiles per query.

Both wheels kept 4,096 groups resident and routed 1,373,564 rows to overflow. The cost was in reducing that overflow. With the [typed reducer](../../src/RePark/Operators/Aggregates/DecimalGroupRuns.cs), a run can carry a checked count of non-null inputs alongside the exact decimal sum. Equal keys combine before writing and again during the merge. The [aggregation guide](../../docs/adaptive-aggregation.md#spilling-a-decimal-sum-and-matching-count) lists eligibility and fallbacks. The [tests](../../tests/RePark.Tests/DecimalSumCountSpillTests.cs) check wide signed subtotals, nulls, reversed outputs, a count over a different column, precision, quotas and cancellation.

| Q17 per execution | A | B | Change |
| --- | ---: | ---: | ---: |
| First action, ms | 4,342.75 | 1,663.00 | −61.7% |
| Warm, ms | 2,899.41 | 1,430.67 | −50.7% |
| Profiled CPU, ms | 3,417.60 | 1,506.53 | −55.9% |
| Worker allocation, MiB | 1,494.11 | 113.93 | −92.4% |
| GC pauses, ms | 550.97 | 81.49 | −85.2% |
| Peak tracked memory, MiB | 13.58 | 12.60 | −7.2% |
| Worker peak RSS, MiB | 243.30 | 244.94 | +0.7% |
| Spill written, MiB | 180.24 | 35.62 | −80.2% |
| Peak live spill, MiB | 42.10 | 14.37 | −65.9% |
| Spill runs | 110 | 70 | −36.4% |

Warm time fell 52.4% and 49.0% against same-build variation of 2.8% and 10.0%. Cold time was noisier, with B2 taking 37.7% longer than B1. The pipeline producing 50,000 groups emitted 7 batches instead of 380. Its mean self time fell from 2,704 to 676 ms. The earlier isolated reducer check also reduced spill from 180.24 to 35.62 MiB and worker allocation from 1,494 to 114 MiB. Keep the change for the lower allocation, spill and elapsed time. Peak process memory barely moved. These RAM-backed runs cannot quantify storage-device latency or write endurance.

**Resident control.** At the same scale with four cores, 256 MiB, a million state rows and spill disabled, each leg ran Q1, Q16, Q17 and Q19 with one fresh session, four warm actions and two profiles each. Q17 warm time was 191.98 → 161.35 ms (−6.1%, −24.0%), within baseline variation of 22.4% in the first order. CPU moved in opposite directions. Allocation was 31.37 → 31.47 MiB and tracked memory stayed at 39.54 MiB. The new spill path does not run here. Q1 improved 5.4% and Q19 rose 2.3% with mixed signs across orders.

Q16 produced 6,451 rows. With spill disabled, sort self time fell from 25.61 to 7.26 ms and warm time from 45.71 to 30.93 ms (−31.0%, −33.6%). Under the tighter limits, Q16 warm time was 231.47 → 189.75 ms (−9.5%, −27.3%). Same-build variation reached 25.8% in that configuration. Treat the latter result as inconclusive.


## Q16 and startup

Serial SF 0.1 ran Q6, Q13, Q16 and Q19 in that order with four fresh sessions per query per leg, seven warm actions per session and three separate profiles in the final session. The total of the first-action medians fell from 825.09 to 780.00 ms. Of that, time through first pull was 821.29 → 776.40 ms. Conversion to Python totaled 1.31 → 1.37 ms. The four separate first-parse probes totaled 191.25 → 191.32 ms.

| Query | First action A → B, ms | Warm A → B, ms | Warm change by order |
| --- | ---: | ---: | ---: |
| Q6 | 179.28 → 168.62 | 33.60 → 33.44 | −1.9%, +1.0% |
| Q13 | 191.90 → 173.05 | 55.45 → 55.72 | +0.4%, +0.6% |
| Q16 | 200.65 → 195.55 | 17.92 → 13.56 | −23.4%, −25.3% |
| Q19 | 253.26 → 242.78 | 73.48 → 73.30 | +0.3%, −0.8% |

**Q16.** The [resident sorter](../../src/RePark/Operators/Sort/StatefulSort.cs) binds the columns once if the input is one batch and all keys are non-null Int32, Int64 or UTF-8 strings. It reads UTF-8 bytes using the Arrow offsets and uses the original ordinal for ties. Keys containing nulls and multiple input batches keep the general path. The [tests](../../tests/RePark.Tests/SingleBatchSortTests.cs) exercise slicing, supplementary characters, embedded zeros and both sort directions.

The final 2,762-row sort fell from 6.77 to 2.46 ms of self time (−63.8%, −63.6%). Warm Q16 fell 24.3% against same-build variation of 0.0% and 2.4%. Profiled CPU fell from 17.53 to 13.49 ms. Worker allocation stayed at 2.89 MiB and peak tracked state at 1.16 MiB. Worker peak RSS was 126.40 → 124.16 MiB, GC pauses were 1.75 → 1.76 ms and neither wheel spilled. Q13's small warm increase is worth watching.

**Startup.** The [worker cache](../../src/RePark.Cli/WorkerPlanCache.cs) now writes the existing key fields with a UTF-8 JSON writer. This avoids creating serializer metadata for an anonymous type on the first request. The [cache tests](../../tests/RePark.Tests/WorkerPlanCacheTests.cs) cover numeric spelling, escaped names, bindings, size limits and failed requests. The cache still holds one expanded plan, and each action binds its own sources.

In a separate three-row Arrow IPC test, 12 fresh sessions per leg each ran one first action and five repeats. We took the median of the 12 first actions and the median of the per-session warm medians. Setup and a final cache-hit profile are outside the timed interval.

| Small SQL request | A | B | Change by order |
| --- | ---: | ---: | ---: |
| First action through stream open, ms | 76.02 | 66.16 | −13.3%, −12.6% |
| First action through Python rows, ms | 90.58 | 80.78 | −11.1%, −10.6% |
| Repeat through Python rows, ms | 0.826 | 0.863 | +2.1%, +6.8% |

First actions improved beyond the 0.1% and 0.5% repeat variation. Warm actions took an extra 0.037 ms on average, within same-build variation of 6.3% and 11.1%. The timing starts at the SQL call after registering the table. It excludes Python import, session construction and data staging.
## Full workload checks

Both 22-query matrices ran at SF 0.1 with one fresh session, two warm actions and a separate profile for each query per leg. Serial used one core and the resident limits above. Bounded used four cores and the tighter limits from the Q17 comparison. Both used 8,192-row batches. Times and cumulative metrics sum per-query medians, with peaks taken as the highest per-query value in each leg. Allocation covers all managed worker threads. Operator self time comes from separate profiles.

| Measure | Serial A → B | Bounded A → B |
| --- | ---: | ---: |
| First actions, ms | 5,317.51 → 5,095.08 | 5,644.02 → 5,436.02 |
| Warm, ms | 1,083.56 → 1,063.39 | 1,769.83 → 1,761.85 |
| Profiled CPU, ms | 1,085.89 → 1,077.50 | 2,837.58 → 2,527.16 |
| Worker allocation, MiB | 195.27 → 195.41 | 274.70 → 274.30 |
| GC pauses, ms | 76.89 → 72.58 | 185.80 → 173.17 |
| Peak tracked memory, MiB | 58.46 → 58.46 | 9.96 → 9.96 |
| Peak worker RSS, MiB | 166.36 → 165.48 | 242.94 → 238.23 |
| Spill written, MiB | 0 → 0 | 28.82 → 28.82 |

First-action totals improved in both orders for serial (−3.9%, −4.4%) and bounded (−4.7%, −2.7%). Serial warm totals fell 2.3% and 1.4%, against same-build variation of 0.3% and 0.6%. Q16 accounted for 4.63 ms of the 20.17 ms reduction. Bounded warm totals moved in opposite directions (−4.5%, +3.8%), as did CPU (−25.4%, +7.8%). At this smaller scale Q17 did not spill. When spill is enabled, Q16 uses the external sorter even if it writes no runs. Neither change targets those two cases.

**Regressions.** No first action got slower in both orders. Serial warm increases were Q4 (+0.5%) and Q21 (+0.9%), both with mixed signs. Bounded warm increases with mixed signs were Q1 (+0.6%), Q3 (+2.9%), Q6 (+4.5%), Q8 (+3.6%), Q13 (+0.1%), Q14 (+1.6%), Q15 (+5.3%) and Q21 (+1.5%). Three bounded queries slowed in both orders, so we repeated them with three sessions per query, six warm actions per session and three separate profiles.

| Bounded query | Initial warm A → B, ms | Longer repeat A → B, ms | Repeat change by order |
| --- | ---: | ---: | ---: |
| Q5 | 68.35 → 71.33 | 67.52 → 70.78 | +0.4%, +9.2% |
| Q10 | 133.00 → 156.40 | 205.40 → 152.96 | −29.2%, −21.6% |
| Q19 | 75.38 → 84.79 | 73.93 → 73.31 | −10.1%, +9.0% |

Q10 reversed direction and Q19 split by order. Q5 rose in all four pairs, though the repeat changes were smaller than B's 9.7% same-build variation. We isolated Q5 for five sessions per leg, each with 12 warm actions and five profiles in the final session.

Isolated Q5 warm time then fell from 90.88 to 83.97 ms (−3.3%, −11.4%), within A's 14.6% variation. Profiled CPU rose from 162.83 to 180.62 ms (+2.0%, +22.6%) against 23.6% variation on A. Scan pipeline self time rose from 16.65 to 22.72 ms. The five-row sort took less than 0.03 ms on both wheels and Q5 wrote no spill. Keep the Q5 CPU and scan measurements on the list for a quieter host. There is no consistent warm result across these runs.

## Remaining work and test scope

The largest warm gaps versus DuckDB in the SF 0.1 candidate legs were Q1 and Q19 in serial (49.94 and 49.51 ms) and Q9, Q21 and Q10 under the tighter limits (145.60, 138.58 and 134.74 ms). Use these to choose follow-up queries. The reference runs DuckDB in process with a 512 MB memory limit. RePark uses a separate worker and its own state and spill limits. The two engines also convert rows through different APIs. At SF 0.25, the candidate's bounded Q17 still spent over a second more than the resident control. Measure run generation, consolidation and the final merge separately before another change.

The installed wheels passed 232 query comparisons across seven matrices. All 1,656 timed results matched the DuckDB reference using the driver's type, ordering and normalization checks. Arrow output schemas matched across wheels, and all 328 profiles ended with zero tracked memory and zero live spill. Separate from the matrices, the new wheel passed 324 focused Python tests. The Release engine passed 492 focused .NET tests for decimal, aggregate, sort and worker behavior.

The tests used generated data and loopback-only networking. Builds, installations, bundle extraction, data, logs and spills used private RAM-backed scratch. The resource supervisor sampled every 250 ms. It recorded at least 107 GiB of available memory, 60 GiB free on tmpfs and 577 GiB free on the checkout filesystem. Peak sampled process-tree RSS was 3.23 GiB across the guarded commands, including builds. The largest sampled tree during any matrix was 775 MiB. Swap was unused at the checks. Git and package caches can still write to disk. No production tables or external services were involved in the data tests.


## Reproduction

Use the [Linux setup and resource guard](ram-backed-analytical-checks.md#reproduce-safely-on-linux) through the definition of `run_checked`. Keep temporary output and extraction paths on executable tmpfs. Build each wheel from a clean source archive with `python scripts/build_wheel.py --no-isolation --out "$scratch/dist"`, build 1.6.1 and setuptools 84.2.1. Use a separate output directory for each wheel. Set `A` and `B` to absolute interpreter paths with the installed baseline and candidate. Use the same four physical cores in both orders. Serial runs use just the first core.

```bash
matrix() {
    local name=$1 scale=$2 sessions=$3 warm=$4 profiles=$5
    shift 5
    run_checked "$name" python3 -m tools.benchmarks.run_tpch_matrix \
        --baseline "$A" --candidate "$B" --cpus "${cpus[@]}" \
        --scale-factor "$scale" --runs "$sessions" --warm-repeats "$warm" \
        --profile-repeats "$profiles" --output-dir "$scratch/$name" "$@"
}
matrix focus 0.1 4 7 3 --mode serial --queries 6,13,16,19
matrix pressure 0.25 1 2 2 --mode parallel-spill --spill bounded --queries 16,17
matrix resident 0.25 1 4 2 --mode parallel --queries 1,16,17,19
matrix serial 0.1 1 2 1 --mode serial
matrix tight 0.1 1 2 1 --mode parallel-spill --spill bounded
matrix followup 0.1 3 6 3 --mode parallel-spill --spill bounded --queries 5,10,19
matrix q5 0.1 5 12 5 --mode parallel-spill --spill bounded --queries 5
```

To repeat the small-request check, save this script in the scratch directory and invoke it with each interpreter in A, B, B, A order using `run_checked`, `taskset -c "${cpus[0]}"` and Python's `-I` flag. Times are in milliseconds.

```python
from statistics import median
from time import perf_counter_ns

import pyarrow as pa
from repark_dotnet import Session

table = pa.table({"k": pa.array([2, 1, 3], type=pa.int64())})
samples: list[list[tuple[float, float]]] = []
for _ in range(12):
    with Session(reuse_worker=True) as session:
        session.createDataFrame(table).createOrReplaceTempView("tiny")
        times: list[tuple[float, float]] = []
        for _ in range(6):
            start = perf_counter_ns()
            frame = session.sql("SELECT k FROM tiny WHERE k > 1")
            with frame.iter_batches() as batches:
                opened = perf_counter_ns()
                rows = next(batches).to_pylist()
                for batch in batches:
                    rows += batch.to_pylist()
            end = perf_counter_ns()
            assert rows == [{"k": 2}, {"k": 3}]
            times.append(((opened - start) / 1e6, (end - start) / 1e6))
        assert frame.profile()["workerPlanReused"]
        samples.append(times)
for index, label in enumerate(("open", "complete")):
    print(label, median(s[0][index] for s in samples),
          median(median(r[index] for r in s[1:]) for s in samples))
```
