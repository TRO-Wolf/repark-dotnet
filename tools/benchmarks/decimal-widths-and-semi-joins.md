# Decimal spill widths, semi-join startup and Parquet read-ahead

The [previous study](merge-and-join-replay.md) found 70 spills in bounded Q17, slower first actions on serial Q18 and Q20, and higher warm medians for bounded Q7 and Q8. We compared Linux x64 Release wheels on queries derived from TPC-H on generated data. Rebuilding both P and A reproduced their previous checksums.

**We selected B.** It cut Q17 spill writes by 39.5% at SF 0.25 and reduced first-action time on a three-row semi join by 32.2%. Q18 and Q20 received their schemas sooner. End-to-end results varied by query and run. We dropped C after the Q7 repeat used more memory and took longer. The Python API, reader settings and execution limits stay the same.

| Build | Commit | Scope | SHA-256 |
| --- | --- | --- | --- |
| P | `174efa6` | PR #100 | `8a00cfb5c5eaa9836e16d836a42c97e3f917c7d536d20acdbb7fa6ea0cabedca` |
| A | `36819b6` | Baseline | `76c7be59c7f4b05c4a9bfd9332103a925828218562ddf0b6e903de69609207c7` |
| B | `9abd036` | Decimal runs and semi/anti joins | `9bdd5fe1a8b33ce830b58bc23c071426658ae25210a670742f15f361807c1a5f` |
| C | `e6f0ad5` | B with additional Parquet read-ahead | `206c301abbd574b779a537d780f0499eebf4f0bb4ac06f7f62153e73fab4a3e7` |

We used package 0.100.0, .NET SDK 11.0.100, Python 3.12.3, PyArrow 26.0.1 and DuckDB 2.0.0 on a shared Linux host. Bounded runs used four cores, 64 MiB of tracked state, 32,768 state rows, a 1 GiB live spill limit and 8,192-row batches. Serial runs disabled spill. The measurements start with the SQL call after registering the inputs and include conversion of the result to Python. Profiles run separately.

Each comparison runs one build, the other twice, then the first again. Times are means of the two leg medians per build. Paired changes compare each build's first leg, then each build's second leg. Same-build variation compares the second leg to the first. We look for improvements larger than this variation in both orders. CPU and allocation cover the worker process. Peak RSS covers the worker's lifetime. Queue bytes count exposed Arrow buffers.

## Q17 spill writes at SF 0.25

The [decimal writer](../../src/RePark/Operators/Aggregates/DecimalGroupPages.cs) measures the range of exact subtotals and counts when it decides how to encode an initial run. During consolidation each input contributes at most one partial per key. Adding the ranges including zero gives safe bounds even when keys are absent from some inputs. Small sums and counts use two Int32 columns. The writer falls back to Int64 or three exact limbs when necessary. The public decimal and count types stay the same.

| Writes per action | Runs | A bytes | B bytes | Change |
| --- | ---: | ---: | ---: | ---: |
| Initial decimal runs | 48 | 24,678,096 | 16,499,536 | −33.1% |
| Consolidated decimal runs | 6 | 10,989,680 | 4,411,168 | −59.9% |
| Other operators | 16 | 1,680,168 | 1,680,168 | 0% |
| Total | 70 | 37,347,944 | 22,590,872 | −39.5% |

For attribution we recorded the returned file length after each call to `files.Write` in [WriteRun and Consolidate](../../src/RePark/Operators/Aggregates/DecimalGroupRuns.cs) in separate temporary Release builds of A and B. We ran one first action, one repeat and one profile on 1,499,579 line items. Each produced the same 54 decimal file sizes within a build. Subtracting those bytes from the total gives the other operators. All timing and memory comparisons use uninstrumented wheels.

With five warm actions and two profiles, peak live spill fell from 14.37 to 6.81 MiB (−52.6%). Peak tracked state remained 12.60 MiB. Worker allocation fell from 113.92 to 99.45 MiB, GC pauses from 74.7 to 71.8 ms and peak worker RSS from 261.4 to 255.1 MiB. First actions fell from 1,011 to 920 ms. Warm medians rose from 932 to 1,065 ms (+38.1%, −4.1%) with 29.1% variation on A. CPU time rose from 1,086 to 1,132 ms (+10.6%, −2.3%). Total time for all six actions rose 10.3% (+15.4%, +5.5%). This warranted a longer repeat with B first.

With twelve warm actions and three profiles, **writes again fell 39.5% and peak live spill fell 52.6%**. Worker allocation fell from 113.88 to 99.38 MiB (−12.7%). Peak tracked state stayed at 12.60 MiB. GC pauses moved from 65.7 to 63.8 ms and peak worker RSS from 297.5 to 298.9 MiB.

| Q17, B first | A → B, ms | Paired changes | Same-build changes, A and B |
| --- | ---: | ---: | ---: |
| First action | 857 → 1,048 | +24.9%, +19.5% | −7.7%, −11.7% |
| Warm median | 729 → 638 | −3.9%, −20.1% | +9.4%, −9.1% |
| All 13 actions | 9,665 → 9,644 | +1.1%, −1.6% | −3.3%, −5.9% |
| Profiled CPU | 824 → 778 | +6.6%, −16.0% | +17.7%, −7.2% |

The first action took 22.3% longer in this repeat, with both increases larger than same-build variation. Nearly all the difference was through the first batch. First parse moved from 41.1 to 41.6 ms and Python conversion stayed under 0.2 ms. The startup and warm changes reversed between experiments. Keep the smaller files for their repeatable reduction in writes, peak spill and allocation. Revisit first-action cost and the 70 runs before claiming a latency win.

## Q18 and Q20 startup at SF 0.1

Both plans use left semi joins. The [join binder](../../src/RePark/Operators/Joins/StatefulJoin.cs) used to serialize an anonymous object and an enumerable of projection fields to keep only the right-hand keys. It now writes the validated JSON keys and input directly. The [semi and anti join tests](../../tests/RePark.Tests/JoinKernelPerfTests.cs) cover escaped multi-column names and a limited build input. Each first action includes a fresh worker.

| First wheel | Query | First A → B, ms | Paired changes | Warm A → B, ms | CPU, ms | Worker peak RSS, MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| A | Q18 | 242.18 → 232.46 | −7.3%, −0.7% | 47.29 → 48.24 | 45.4 → 47.1 | 156.2 → 154.4 |
| A | Q20 | 224.19 → 205.99 | −5.9%, −10.3% | 44.42 → 45.27 | 43.8 → 40.7 | 141.7 → 136.1 |
| B | Q18 | 247.42 → 251.11 | −6.7%, +10.0% | 47.51 → 48.58 | 46.8 → 43.8 | 156.8 → 157.3 |
| B | Q20 | 233.01 → 230.23 | −0.3%, −2.0% | 43.17 → 48.56 | 45.6 → 43.7 | 137.2 → 134.0 |

The initial Q20 startup improvement exceeded repeat variation in both orders. The second comparison used nine sessions per leg and reversed both orders. The startup difference on Q20 shrank inside the 4.8% baseline variation. Warm Q20 rose 12.5% (+8.7%, +16.2%). Q18's first-action result changed direction. We repeated both queries on another core using the [paired runner's schema timings](tpch.md).

The bounded SF 0.25 check alongside Q17 also covered Q20. First actions fell from 423 to 383 ms (−7.9%, −10.9%). Warm medians moved from 285 to 298 ms (−2.1%, +11.3%). Worker CPU fell from 432 to 409 ms. Both builds allocated 40.75 MiB and wrote 8.99 MiB of spill per action.

### Schema arrival and the first batch

On the second core, nine sessions per leg separated the first action into the intervals below. The separate first-parse probe uses a trivial SQL request on its own worker. Schema time starts at the SQL call and includes launch and planning. We subtracted schema time from first-pull time **within each action** to measure the next interval. Medians of the intervals need not add up to the total. Scheduling and execution can overlap schema transfer.

| Serial first action | Q18 A → B, ms | Q18 paired changes | Q20 A → B, ms | Q20 paired changes |
| --- | ---: | ---: | ---: | ---: |
| Through schema | 103.43 → 70.99 | −32.0%, −30.7% | 117.67 → 110.30 | −5.0%, −7.5% |
| Schema to first batch | 134.35 → 149.83 | +11.1%, +11.9% | 95.82 → 101.70 | +11.1%, +1.3% |
| Through first batch | 236.90 → 221.83 | −6.7%, −6.0% | 212.67 → 213.86 | +4.1%, −2.9% |
| Complete | 237.60 → 222.82 | −6.7%, −5.7% | 213.46 → 214.39 | +3.8%, −2.8% |
| Separate first parse | 43.22 → 42.99 | −0.1%, −1.0% | 42.64 → 43.04 | +2.8%, −0.9% |

Q18 finished 6.2% sooner in this comparison, beyond same-build variation of 1.2% and 2.3%. Q20 finished within 1 ms of baseline on average. Schema arrival improved beyond same-build variation in all four pairs, but the longer interval to the first batch offset some or all of the saving. Python row conversion took 0.11 ms for Q18 and 0.05 ms for Q20. Warm actions moved from 45.78 to 46.32 ms for Q18 and 41.97 to 42.92 ms for Q20. Profiled worker CPU moved from 43.6 to 42.1 ms and 42.0 to 40.8 ms, respectively. Allocation stayed within 0.05 MiB on both.

To isolate a semi join without Parquet or decimal aggregation, we ran a three-row IPC query in 128 fresh sessions. Each had five warm calls. Time through schema fell from 72.71 to 57.13 ms (−21.8%, −21.1%). **Complete first actions fell from 106.96 to 72.50 ms** (−31.8%, −32.6%), with under 1% same-build variation. Warm calls moved from 0.842 to 0.833 ms. This supports keeping the simpler binding path. For larger plans, measure the blocking work between schema and first batch, especially on Q20.

## Q7 and Q8 at SF 0.1

Neither query spilled. The four-reader baseline decoded 766,622 rows for Q7 and 786,627 for Q8, including the dimension inputs. The largest scan took about 20 and 18 ms of self time in initial profiles. C used up to 1/32 of available headroom for extra whole batches on wide fixed-width decimal projections. Peak queued buffers doubled from 1.625 to 3.25 MiB on Q7 and 1.75 to 3.50 MiB on Q8.

| First wheel | Query | Warm B → C, ms | Paired changes | CPU, ms | Worker peak RSS, MiB |
| --- | --- | ---: | ---: | ---: | ---: |
| B | Q7 | 47.47 → 46.74 | −0.2%, −2.8% | 94.8 → 78.3 | 219.6 → 231.6 |
| B | Q8 | 51.46 → 42.26 | −23.2%, −11.3% | 84.9 → 71.0 | 237.2 → 225.2 |
| C | Q7 | 46.16 → 51.82 | +10.1%, +14.4% | 86.9 → 92.3 | 214.1 → 239.8 |
| C | Q8 | 46.51 → 46.48 | −3.1%, +2.9% | 77.8 → 80.2 | 237.0 → 227.5 |

The second comparison reversed query and wheel order. Worker allocations stayed within 0.4% of the baseline. Q7 reader wait fell from 15.4 to 7.4 ms on the repeat, but warm latency and RSS increased beyond their same-build variation in both pairs. Q8's first improvement disappeared. We removed the extra buffering in `90296e3`. The selected runtime is identical to B.

### Comparison with PR #100

To recheck the original regressions, we compared B to the parent wheel P in both orders. Each leg used four sessions, twelve repeats per session and three profiles. P first ran Q7 then Q8. B first ran Q8 then Q7.

| First wheel | Query | Warm P → B, ms | Paired changes | Session total, ms | Worker CPU, ms | Worker peak RSS, MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| P | Q7 | 46.40 → 45.74 | −7.1%, +4.6% | 797 → 794 | 96.2 → 92.4 | 205.9 → 227.3 |
| B | Q7 | 50.39 → 51.25 | +4.0%, −0.4% | 830 → 837 | 79.9 → 92.2 | 204.0 → 215.5 |
| P | Q8 | 46.98 → 49.70 | +12.3%, −0.5% | 801 → 830 | 83.5 → 81.1 | 214.7 → 228.7 |
| B | Q8 | 54.02 → 47.67 | −9.1%, −14.2% | 870 → 812 | 82.7 → 82.9 | 234.3 → 226.2 |

The earlier warm regression did not reproduce consistently on either query. **Q7 peak worker RSS rose in all four pairs** (+16.1%, +5.2%, +7.8%, +3.6%). The last two changes both exceeded same-build variation of 3.4% and 0.6%. Worker allocation held near 14.02 MiB on Q7 and 6.59 MiB on Q8. Peak tracked state stayed at 2.19 and 3.35 MiB respectively, with the original queue sizes. Q7 decoder time moved from 50.8 to 49.1 ms in the first comparison and 36.3 to 48.2 ms in the second. Compare Q7 process mappings and reader lifetimes on an idle host. Keep Q8 as a control and check the same wheel in both slots before attributing the difference to a commit.

## All 22 queries at SF 0.1

We ran A, B, B, A in each mode, with one first action, two repeats and one profile per query per leg. Times, allocations and bytes written are sums across queries. For peak metrics we took the maximum across queries in each leg, then averaged the two legs.

| Measure | Serial A → B | Bounded A → B |
| --- | ---: | ---: |
| First actions, ms | 5,205 → 4,774 | 5,039 → 4,792 |
| Warm medians, ms | 1,074 → 986 | 1,512 → 1,539 |
| Warm paired changes | −9.6%, −6.7% | −7.7%, +11.3% |
| Profiled CPU, ms | 1,016 → 974 | 2,246 → 2,204 |
| Worker allocation, MiB | 195.33 → 195.28 | 274.44 → 274.10 |
| GC pauses, ms | 72.8 → 65.4 | 169.7 → 157.7 |
| Peak tracked state, MiB | 58.46 → 58.46 | 9.96 → 9.96 |
| Peak worker RSS, MiB | 159.9 → 163.4 | 229.9 → 222.0 |
| Spill written, MiB | 0 → 0 | 28.82 → 28.82 |
| Peak live spill, MiB | 0 → 0 | 6.98 → 7.13 |

The bounded suites wrote 120 runs apiece. Warm Q7 (+12.6%), Q11 (+9.6%), Q17 (+57.9%), Q19 (+30.4%) and Q21 (+48.9%) all slowed on average. For Q17 the paired changes were −0.7% and +106.9% with 149% same-build variation. For Q19 and Q21 the smaller increases were 1.6% and 15.0% against up to 49% and 70% variation. First actions rose on bounded Q19 (+11.4%, +5.1%). Serial warm Q5 and Q14 rose 2.8% and 2.2% on average. No individual increase exceeded both builds' variation in both pairs. These short checks flag queries for longer repeats. They cannot establish a suite-wide speedup.

### Verification and resources

All 2,764 timed results across eleven matrices, including the discarded experiment, matched the DuckDB reference under the driver's normalization and ordering rules. The 244 query comparisons used matching inputs and RePark Arrow schemas across legs. All 348 profiles ended with zero tracked memory, live spill, queued batches, retained parent bytes and reader pool bytes. The selected engine passed 2,826 Release .NET tests and 683 installed Python tests covering joins, Parquet, spill, aggregation, worker plans and Spark 4.3.0 parity on JDK 21. All 216 benchmark tests, Ruff and both mypy checks passed.

Data tests ran on generated inputs with loopback-only networking. Builds, installations, bundle extraction, test data, spills and measurement logs used private tmpfs. No production tables were accessed. The resource supervisor sampled every 250 ms and saw at least 90 GiB available RAM, 57 GiB free on tmpfs and 473 GiB free on the checkout filesystem. Peak sampled process-tree RSS was 3,342 MiB across guarded commands and 771 MiB for the largest matrix. Some earlier runs overlapped preparation or tests on this shared host. The longer Q17 repeat, parent comparisons and final startup tests ran sequentially after the Python tests finished. The spill counters measure logical file writes. They cannot establish physical SSD traffic.

## Reproduction

Follow the [RAM-backed Linux setup](ram-backed-analytical-checks.md#reproduce-safely-on-linux) through the definition of `run_checked` and the [wheel build instructions](decimal-spill-sort-startup.md#reproduction). Set `P`, `A`, `B` and `C` to the absolute paths of the four installed Python interpreters. Use the [matrix driver](run_tpch_matrix.py) at `acc1b1f` or later for schema timing. It records the requested flags and checks them against each client report. The first two arguments after the run name select the first and second wheel. The next four select scale, sessions per leg, warm actions per session and profiles per leg. Profile collection follows the last timed action.

```bash
cpus=(1 3 2 5)
matrix() {
    local name=$1 first=$2 second=$3 scale=$4 sessions=$5 warm=$6 profiles=$7
    shift 7
    run_checked "$name" python3 -m tools.benchmarks.run_tpch_matrix \
        --baseline "$first" --candidate "$second" --cpus "${cpus[@]}" \
        --scale-factor "$scale" --runs "$sessions" --warm-repeats "$warm" \
        --profile-repeats "$profiles" --output-dir "$scratch/$name" "$@"
}
bounded=(--mode parallel-spill --spill bounded)
matrix start "$A" "$B" 0.1 6 2 2 --mode serial --queries 18,20
matrix spill "$A" "$B" 0.25 1 5 2 "${bounded[@]}" --queries 17,20
matrix reads "$B" "$C" 0.1 3 12 3 "${bounded[@]}" --queries 7,8
matrix readback "$C" "$B" 0.1 2 16 3 "${bounded[@]}" --queries 8,7
matrix coldback "$B" "$A" 0.1 9 3 2 --mode serial --queries 20,18
matrix serial "$A" "$B" 0.1 1 2 1 --mode serial
matrix bounded "$A" "$B" 0.1 1 2 1 "${bounded[@]}"
matrix longspill "$B" "$A" 0.25 1 12 3 "${bounded[@]}" --queries 17
matrix parent "$P" "$B" 0.1 4 12 3 "${bounded[@]}" --queries 7,8
matrix parentback "$B" "$P" 0.1 4 12 3 "${bounded[@]}" --queries 8,7
cpus=(12 4 11 5)
matrix schematime "$A" "$B" 0.1 9 3 2 --mode serial --queries 18,20 --schema-timings
```

For the three-row semi-join control, use the [small-request script](decimal-spill-sort-startup.md#reproduction) with 32 sessions per leg, six actions per session, CPU 12 and B, A, A, B order. Keep the row and cache assertions. Replace only the query string with `SELECT k FROM tiny LEFT SEMI JOIN (SELECT k FROM tiny WHERE k > 1) AS keepers USING (k)`.
