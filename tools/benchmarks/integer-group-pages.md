# Integer grouping with paged state and consecutive keys

## Question and decision criteria

The [previous comparison](ram-backed-analytical-checks.md#isolate-typed-integer-output) cut the cost of writing Arrow columns. The next target was building the groups. In a diagnostic build, growing a list and dictionary for 250,000 groups allocated 32.72 MiB on the driving thread. The final backing arrays accounted for 16.66 MiB. This left 16.06 MiB in superseded arrays. The diagnostic counted bytes around capacity changes and was excluded from timing.

The goal was to cut worker allocation by at least 25% in both orders on one million rows with 250,000 consecutive keys. Keep the change only with identical results and no repeatable warm-time or peak RSS regression outside same-build variation. Check the 128-key skewed workload and a sparse workload separately. Report first actions independently.

## What changed

| Release build | Revision | Linux x64 wheel SHA-256 |
| --- | --- | --- |
| A, baseline | `302e771` | `cbd3d006643395b10eb4618edec7617a6ebbdf623858e572236b74af32afb2e6` |
| Pages only | `5bef6ca` | `bdfe9616cc4ed1bdc44a0a87119d9e2e8dabaab4b0b362e54bd686cf3387a31d` |
| B, pages and direct lookup | `260cbf5` | `0d1d2457731393edce1d54045f71bc3523b712992d08842731bd2a608ec52e33` |

- [IntegerGroups](../../src/RePark/Operators/Aggregates/IntegerGroups.cs) uses the existing [GroupPages](../../src/RePark/Operators/Aggregates/GroupPages.cs). The first page starts with four entries. Subsequent pages hold 2,048 groups each. Appending a page leaves prior groups in place. Optional metric arrays follow the same slot numbering.
- When distinct keys first appear in consecutive order, subtracting the first key gives the group slot. A null or gap ends the run permanently. Existing slots stay valid. New non-null keys use the dictionary and its optional dense cache. Serial and [parallel reduction](../../src/RePark/Operators/Aggregates/ParallelIntegerGroups.cs) share the lookup. Sparse domains never allocate an array spanning the key range.
- Each insertion still checks the configured row and memory limits. Spilling continues to use the ordered aggregate. [Tests](../../tests/RePark.Tests/ParallelIntegerGroupTests.cs) compare with the general aggregate across page and output boundaries, nulls, signed wraparound and mixed parallel batches. They also exercise tight budgets, checked overflow and cancellation.

## Reproduce with RAM-backed storage

Use the [isolated Linux setup](ram-backed-analytical-checks.md#reproduce-safely-on-linux) through the definition of `run_checked`. Set `A` and `B` to absolute Python interpreter paths with the respective installed wheels. Both expose the same capabilities. The host used .NET SDK 11.0.100, Python 3.12.3, PyArrow 26.0.1, DuckDB 2.0.0 and Polars 2.2.0. Build from clean source archives with `scripts/build_wheel.py --no-isolation`, build 1.6.1 and setuptools 84.2.1. Keep build and test artifacts under the scratch directory.

```bash
for leg in a1 b1 b2 a2; do
    py=$A
    if [[ $leg == b* ]]; then py=$B; fi
    run_checked "groups-$leg" taskset -c "$(IFS=,; echo "${cpus[*]}")" \
        "$py" -I tools/benchmarks/competitive.py --rows 1000000 \
        --scenarios skewed high_cardinality --warmups 2 --samples 7 \
        --work-dir "$scratch" --output "$scratch/groups-$leg.json"
done
```

The high-cardinality query groups by `id % 250000`, orders all groups by key and returns the first 256. The skewed query assigns 90% of rows to key zero and returns all 128 groups. All three engines use the same generated Parquet files. Each leg rotates the engines, measures seven fresh-process first actions, then measures seven warm actions after two warmups. Timings span query construction through materialized Python tuples. Profiles run separately. RePark uses four execution lanes, four readers, 8,192-row batches, an 8 GiB retained-state budget, no spill and no page reuse. DuckDB uses an 8 GiB buffer limit. Polars uses its default memory policy.

## One million rows

Every ordered result digest and input hash matched across the four runs. Each time below averages the two leg medians for a build. CPU and GC values come from one separate profile per leg. Worker peak RSS is a process-lifetime peak. The last column compares A1 with B1 and A2 with B2.

| 250,000 consecutive groups | A | B | Change by order |
| --- | ---: | ---: | ---: |
| Worker GC allocation, MiB | 38.93 | 14.00 | −64.0%, −64.0% |
| Driving-thread scan pipeline allocation, MiB | 38.62 | 13.64 | −64.7%, −64.7% |
| Peak tracked state, MiB | 74.43 | 74.43 | unchanged |
| Worker peak RSS, MiB | 236.15 | 201.95 | −3.8%, −24.1% |
| Profiled CPU, ms | 232.53 | 172.57 | −35.9%, −15.3% |
| GC pause, ms | 1.87 | 4.66 | +47.3%, +370.3% |
| First action, ms | 226.55 | 213.91 | −5.7%, −5.5% |
| Warm action, ms | 103.82 | 100.44 | −5.5%, −0.6% |

**Keep the allocation reduction.** First actions also improved in both orders, beyond the 1.5% and 1.7% same-build changes. Warm medians moved by 14.0% on A and 9.5% on B between repeats. That variation exceeds the observed warm improvement. In the B legs Polars averaged 35.21 ms warm and DuckDB 36.95 ms. The average of the sampled process-tree peaks across both scenarios, including peer engines, fell from 829 to 814 MiB. The unchanged tracked peak reflects conservative admission. The longer GC pauses deserve further checks.

A preliminary five-sample measurement put worker allocation at 38.94 MiB on A and 30.68 MiB with pages alone. The pages-only leg overlapped a separate build. Use this diagnostic to distinguish the two allocation sources and exclude it from speed comparisons.

### Skewed control

The seven-sample skewed comparison showed warm medians of 38.28 → 40.56 ms (+9.8%, +2.0% by order). The same-build changes were −3.1% and −10.0%. First actions were flat at 164.94 → 165.11 ms. CPU rose 3.6% and GC pauses rose from 2.06 to 2.32 ms. Worker allocation fell from 0.298 to 0.280 MiB. Worker peak RSS moved from 162.15 to 163.02 MiB and changed direction by order.

To check variation, I repeated RePark alone on the same generated inputs using the [competitive harness](competitive.py). Each fresh `Runner` performed one first action and four additional warmups followed by 21 timed actions and five profiles. I checked every result with the arithmetic oracle, then averaged the per-process medians.

| Repeat | Order | Warm A → B, ms | CPU A → B, ms | Worker allocation A → B, MiB |
| --- | --- | ---: | ---: | ---: |
| 128 skewed keys | ABBA BAAB | 36.70 → 35.01 | 55.73 → 60.61 | 0.297 → 0.279 |
| 250,000 consecutive keys | ABBA | 123.86 → 103.87 | 134.09 → 115.04 | 38.94 → 13.98 |

The skewed slowdown reversed on average. Two of the four pairs still took longer and average CPU rose 8.8%. The larger allocation saving repeated. For consecutive keys, GC pauses in this repeat rose from 2.58 to 5.77 ms.

### Sparse control

A separate temporary copy of the generator multiplied `high_key` by 17 and multiplied the key in the expected tuples by 17. The value progression used the original residue. Repeat the same four legs with `--scenarios high_cardinality --samples 5`. All ordered digests matched. The gap after the first key forces dictionary lookup for the remaining 249,999 groups.

- Allocation fell 21.2% in both orders, 38.92 → 30.68 MiB. Peak worker RSS fell 237.45 → 220.96 MiB. Peak tracked state stayed at 74.43 MiB.
- Warm times changed +2.5% and −7.9%, with same-build variation of 19.1% and 7.1%. First actions changed +2.9% and −3.5%. CPU rose 7.8% and GC pauses rose 0.64 → 4.38 ms. Monitor this cost before expanding the optimization.
## Query controls

Run the same workload on both installed wheels under the resource supervisor with loopback isolation. Use one client per run. Keep the paired comparison strict. Each command alternates A, B, B, A.

```bash
matrix() {
    local name=$1 scale=$2 sessions=$3 repeats=$4 profiles=$5
    shift 5
    run_checked "$name" python3 -m tools.benchmarks.run_tpch_matrix \
        --baseline "$A" --candidate "$B" --cpus "${cpus[@]}" \
        --scale-factor "$scale" --runs "$sessions" --warm-repeats "$repeats" \
        --profile-repeats "$profiles" --output-dir "$scratch/$name" "$@"
}
matrix serial 0.1 1 3 1 --mode serial
matrix bounded 0.1 1 3 1 --mode parallel-spill --spill bounded
matrix follow 0.25 2 5 3 --mode parallel-spill --spill bounded --queries 1,6,17,19
matrix serial-repeat 0.1 2 7 3 --mode serial --queries 12,13,16,19
matrix tight-repeat 0.1 2 7 3 --mode parallel-spill --spill bounded --queries 15,16,19,20
```

The first suite allows 256 MiB of tracked state, one million rows and no spill. The bounded runs use four readers and execution lanes, a 64 MiB state budget, 32,768 state rows and a 1 GiB live spill limit. All spill goes to tmpfs. The bounded runs check other execution paths because the ordered aggregate handles spilling.

Each suite sums per-query medians in a leg and averages the two legs per build. For memory peaks, take the maximum per leg before averaging. Take the median of each query's three profiles in the focused repeats. The full suites use one profile per query per leg.

| SF 0.1, all 22 queries | Serial A → B | Bounded A → B |
| --- | ---: | ---: |
| Warm sum, ms | 1,063.53 → 1,069.18 | 1,809.05 → 1,792.29 |
| Warm change by order | −0.2%, +1.3% | +6.5%, −7.8% |
| First actions, ms | 5,307 → 5,358 | 5,781 → 5,656 |
| DuckDB warm sum, ms | 562.43 → 572.02 | 373.21 → 374.07 |
| CPU, ms | 1,066 → 1,079 | 2,873 → 3,147 |
| Worker allocation, MiB | 196.86 → 195.37 | 273.80 → 274.03 |
| Worker peak RSS, MiB | 168.57 → 160.60 | 241.63 → 239.93 |
| Peak tracked state, MiB | 58.46 → 58.46 | 9.96 → 9.96 |
| GC pause, ms | 69.14 → 72.69 | 191.97 → 196.09 |
| Spill written, MiB | 0 → 0 | 28.82 → 28.82 |

Neither suite supports a general latency claim. Bounded CPU rose 9.5% on average with pair changes of −5.3% and +24.6%. Q17 alone moved from 453 to 605 ms CPU, with a 284% swing between B profiles. Treat this as noisy. Serial first actions rose 1.0% while bounded first actions fell 2.2%. In the serial suite, the average time to the first pull was 240.34 → 242.65 ms per query. Python result conversion averaged 0.27 ms on both. The independent first parse on a new worker took 48.55 → 49.05 ms. This separate probe is outside query timings.

### Which queries moved

- Serial Q13 cut driving-thread allocation in the inner aggregate from 3.55 to 2.00 MiB. Its first actions slowed in both orders. Serial Q12 and Q16 rose 5.6% and 8.9% warm.
- Bounded Q15 and Q19 slowed in both orders, by 12.2% and 12.6% on average. Q16 rose 4.5% and Q20 rose 15.5%. Q1 and Q17 improved in both orders within same-build variation.

The longer serial comparison used two sessions with seven warm actions each and three separate profiles per leg.

| Serial repeat at SF 0.1 | Warm A → B, ms | Change by order | First action A → B, ms |
| --- | ---: | ---: | ---: |
| Q12 | 56.39 → 50.07 | −21.2%, +1.6% | 265.54 → 249.51 |
| Q13 | 58.18 → 58.14 | −1.3%, +1.2% | 199.20 → 216.54 |
| Q16 | 17.03 → 18.38 | +6.4%, +9.5% | 202.78 → 236.87 |
| Q19 | 73.05 → 73.25 | −0.3%, +0.9% | 256.04 → 256.00 |

Q13 again saved 43.8% in the inner aggregate and 14.2% of worker allocation, from 10.95 to 9.39 MiB. First-action time increased 0.8% and 17.0%. **Investigate serial Q16.** Its warm regression exceeded same-build changes of 0.04% and 3.0%. CPU rose 6.0%. Sort self time rose from 6.15 to 6.86 ms while aggregate self time stayed near 1.56 ms. Q16 uses a three-key distinct count outside the new single-key reduction. These profiles locate extra time without establishing a cause.

The longer bounded repeat used the same number of sessions, repeats and profiles. Q15 and Q20 reversed their slowdowns in both orders. Q16 changed +11.8% and −12.6%. Q19 changed +3.3% and −9.9%, with worker CPU down 4.4% and 2.2%. Keep the serial Q16 result separate from this bounded workload.

### Larger bounded input

At SF 0.25, each leg used two sessions and five warm repeats per session. The table averages the two leg medians. Q1 reversed its smaller-input gain, and Q6 remained mixed. Q19 moved in the opposite direction from the short SF 0.1 comparison. Its profiled CPU changed +18.5% and −4.2%, with zero Q19 spill.

| Query | First action A → B, ms | Warm A → B, ms | Warm by order | Profiled CPU A → B, ms |
| --- | ---: | ---: | ---: | ---: |
| Q1 | 321 → 336 | 173.72 → 181.13 | +0.3%, +8.3% | 336 → 319 |
| Q6 | 248 → 239 | 89.57 → 89.81 | +7.5%, −7.4% | 126 → 129 |
| Q17 | 4,061 → 4,324 | 2,947.87 → 2,863.65 | +0.6%, −6.2% | 3,569 → 3,464 |
| Q19 | 380 → 359 | 195.22 → 190.68 | −2.1%, −2.5% | 285 → 304 |

**Prioritize Q17 under pressure.** Both builds kept 4,096 groups resident, sent 1,373,564 rows through overflow and wrote 180.24 MiB in 110 spill runs per profiled execution. Worker allocation was 1,494.05 → 1,494.23 MiB per query. This is cumulative allocation. Peak tracked state was 13.58 MiB. GC pauses averaged 632 → 597 ms. The scan pipeline emitting 50,000 groups accounted for about 1,460 MiB of driving-thread allocation on both builds. Q17 uses a decimal sum and count, outside this integer grouping change.

Next, separate allocation during [adaptive routing](../../src/RePark/Operators/Aggregates/AdaptiveAggregate.cs), partial reduction, run creation and [ordered merging](../../src/RePark/Operators/Aggregates/StatefulOrderedAggregate.cs). Keep the same 32,768-row limit and 64 MiB budget. Compare with an in-memory control and verify exact decimal results, first actions, spill cleanup and cancellation before changing execution policy.

## Safety and scope

All 224 query comparisons against DuckDB passed across five matrices. The paired reports agreed on ordered results and Arrow schemas. All profiles finished with zero tracked memory and live spill. The 254 focused .NET tests passed. Local data tests used generated inputs and loopback isolation. No production tables or external catalogs were used.

The supervisor sampled every 250 ms. Across 26 local runs the minimum available RAM was 105 GiB, minimum free space on the checkout filesystem was 577 GiB and the largest sampled process tree used 3.34 GiB. Temporary builds, wheels, data, logs and spills lived in RAM. Swap was unused at the checks. Git and local package caches may still write to disk. This shared-host experiment cannot establish SSD throughput or a general release speedup.
