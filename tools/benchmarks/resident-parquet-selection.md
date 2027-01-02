# Filtering resident Parquet joins before gathering rows

The [Q3 first-action profile](count-key-and-replay-buffers.md#first-execution) traced 12.7 MiB of allocation on the driving thread to the first scan. With spill disabled, the scan copied 324,322 filtered line items to the join. Only 3,321 matched. The engine already had the complete order lookup before it requested these rows.

The [planner](../../src/RePark/Execution/JoinSequence.cs) now lets a no-spill scan test its selected positions against the existing sparse lookup or bitset before gathering prices and other columns. The predicate still runs first. The join still checks the exact key and expands duplicates. The [eligibility rules](../../docs/join-planning.md#testing-membership-before-gathering-a-filtered-scan) exclude incomplete and overly broad lookups. No second index, change to spill execution or new setting is required.

**Keep for allocation.** At SF 0.1, serial worker allocation fell by 82% on Q3, 72% on Q7 and 44% on Q10. Four-lane warm times for all three improved beyond unchanged-wheel movement in both orders in the focused test. Serial timing was mixed. Dense probes, cached scans and other workloads still need separate controls.

## Where the savings came from

| Query | First scan rows at SF 0.1 | First scan rows at SF 0.25 | Serial scan allocation KiB at SF 0.1 | Peak tracked MiB at SF 0.1 |
| --- | --- | --- | --- | --- |
| Q3 | 324,322 → 3,321 | 810,212 → 7,816 | 12,971 → 432 | 2.88 on both |
| Q7 | 182,762 → 15,631 | 457,747 → 37,930 | 9,732 → 1,245 | 1.94 on both |
| Q10 | 148,301 → 11,439 | 369,766 → 28,712 | 6,079 → 733 | 6.26 on both |

The scan counters are from the first forward profile on each build. Operator allocation includes only the driving thread. The tables below use worker-wide GC allocation from separate profiles. Both engines read the same input and returned the same typed rows. Q3 kept all 10 final rows and the join still emitted 3,321 intermediate rows.

## Focused comparisons

C is the engine with the count and partition changes. D also enables the resident filter. Warm time is the mean of four session medians per build. MAD averages the within-session median absolute deviations. Changes compare D with C separately in each order. The control repeats both orders using a second installation of C. CPU and allocation are pooled medians of separate profiles.

| Mode | Query | Warm ms C / D | MAD ms | Change by order | Control by order | CPU ms C / D | Allocated MiB C / D |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Serial | 3 | 37.78 / 37.90 | 0.73 / 1.09 | -1.5% / +2.1% | +2.2% / -6.2% | 40.54 / 40.11 | 15.15 / 2.76 |
| Serial | 7 | 44.90 / 43.79 | 0.58 / 0.68 | -2.6% / -2.3% | -40.2% / -2.1% | 46.60 / 45.72 | 12.71 / 3.61 |
| Serial | 8 | 55.03 / 70.20 | 0.70 / 6.77 | -3.9% / +61.8% | -6.8% / -0.8% | 57.05 / 57.16 | 5.38 / 5.38 |
| Serial | 10 | 59.54 / 61.82 | 1.06 / 2.13 | +0.7% / +7.1% | -1.8% / -11.9% | 61.35 / 62.04 | 12.89 / 7.21 |
| Serial | 18 | 43.25 / 46.40 | 1.78 / 2.10 | +8.5% / +6.1% | -1.5% / -6.1% | 47.04 / 48.22 | 22.95 / 22.95 |
| Four lanes | 3 | 29.08 / 26.31 | 2.65 / 1.27 | -11.8% / -7.2% | -2.0% / +5.4% | 56.89 / 52.96 | 15.20 / 2.81 |
| Four lanes | 7 | 36.08 / 33.55 | 2.47 / 1.49 | -6.2% / -7.7% | +1.2% / +3.4% | 68.92 / 61.18 | 12.76 / 3.67 |
| Four lanes | 8 | 36.33 / 35.71 | 1.28 / 1.30 | -7.8% / +4.7% | -8.2% / +6.7% | 65.89 / 67.12 | 3.95 / 3.95 |
| Four lanes | 10 | 43.54 / 39.02 | 2.44 / 1.52 | -9.5% / -11.2% | -1.8% / -1.7% | 93.71 / 72.91 | 12.94 / 7.27 |
| Four lanes | 18 | 46.50 / 45.16 | 6.36 / 3.23 | +7.5% / -13.4% | +16.9% / -9.2% | 96.52 / 86.49 | 18.71 / 18.70 |

Serial Q8 had one 117.3 ms candidate session among seven medians of 52.4–58.5 ms. Both scans still produced 600,572 rows. Unchanged serial Q7 also had large timing variation. The serial results do not support a general speedup.

With four lanes Q3, Q7 and Q10 used less CPU in both orders. Their median worker GC pauses changed from 5.89 to 5.30 ms, 6.55 to 5.19 ms and 9.62 to 7.69 ms respectively. Peak worker RSS in MiB was 223 / 218, 222 / 217 and 244 / 245. The allocation savings need not reduce peak resident memory.

## Q3 first actions

Each mode used 12 new workers per build. Each worker ran a first action and four warm calls. Each time below averages the same phase across workers. First actions include Python conversion. The schema interval starts at action entry. Prestarting moves worker launch outside the action.

| Mode | First action ms C / D | Change by order | Unchanged by order | Schema ms C / D | Schema to first pull ms C / D | Warm ms C / D |
| --- | --- | --- | --- | --- | --- | --- |
| Fresh | 208.87 / 207.31 | +0.3% / -1.8% | +0.6% / -0.7% | 89.46 / 85.18 | 117.95 / 120.69 | 41.70 / 40.08 |
| Prestarted | 167.53 / 164.05 | +0.6% / -4.6% | +1.6% / +5.7% | 42.75 / 42.79 | 123.64 / 120.13 | 42.12 / 39.87 |

Prestarted warm median changes of -5.4% / -5.3% exceeded the +0.7% / +2.0% control. First-action changes split by order. Do not infer a startup improvement from fewer gathered rows.

## Larger serial inputs

SF 0.25 used 1,499,579 line items. Q3 and Q7 improved beyond control variation in both orders. The Q10 timing improvement was smaller than control variation in reverse order. Q10 peak worker RSS grew from 187 to 201 MiB despite lower allocation. Tracked peaks stayed at 6.98 MiB on Q3, 4.89 MiB on Q7 and 17.00 MiB on Q10.

| Scale | Query | Warm ms C / D | MAD ms | Change by order | Control by order | CPU ms C / D | Allocated MiB C / D |
| --- | --- | --- | --- | --- | --- | --- | --- |
| SF 0.25 | 3 | 97.93 / 88.50 | 1.57 / 1.53 | -9.7% / -9.6% | -0.6% / -3.5% | 101.02 / 90.59 | 37.40 / 6.45 |
| SF 0.25 | 7 | 108.70 / 98.70 | 1.38 / 2.06 | -8.7% / -9.7% | +4.1% / +0.0% | 112.13 / 101.00 | 31.32 / 8.55 |
| SF 0.25 | 10 | 160.92 / 156.33 | 2.83 / 1.94 | -5.1% / -0.6% | +4.1% / -4.3% | 168.49 / 155.09 | 34.40 / 20.24 |

## All 22 queries with spill disabled

These are short SF 0.1 comparisons with three warm calls and one profile per leg. Sum the per-query session means for elapsed times and per-query profile medians for CPU, pauses and allocation. First pull includes schema delivery. Python conversion is part of first-action time.

| Mode | First ms | First pull ms | Python ms | Warm ms | CPU ms | GC pause ms | Allocated MiB | Peak worker RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Serial C | 4,484.81 | 4,465.32 | 5.55 | 963.60 | 961.71 | 63.25 | 186.19 | 166.01 |
| Serial D | 4,424.90 | 4,406.37 | 5.48 | 946.63 | 952.61 | 64.77 | 159.01 | 163.56 |
| Four lanes C | 4,550.60 | 4,523.26 | 5.67 | 890.22 | 1,429.21 | 80.20 | 173.83 | 236.91 |
| Four lanes D | 4,411.72 | 4,384.54 | 5.76 | 806.89 | 1,372.36 | 72.10 | 144.71 | 239.45 |

Serial warm sums fell 1.8% (+1.4% / -4.8% by order). Four-lane warm sums fell 9.4% (-13.6% / -4.9%). One baseline leg took 1,009 ms against 828 ms for its counterpart. Large movements on Q17 and Q20 also contributed to the total. Use the focused comparisons above to assess the three targeted queries.

All four peak tracked values were 58.46 MiB. Peak queued data on four lanes rose from 9.41 to 9.75 MiB. Peak sampled process trees were 635 MiB serial and 632 MiB parallel. Profiles finished with zero outstanding tracked bytes.

### Checking individual regressions

Serial Q11, Q14 and Q19 lost time in both orders. The same happened on four lanes for Q6, Q8, Q9 and Q15. Repeat those on the same parallel cores or a second serial core, plus the three serial queries that warranted another check after the focused run.

| Repeat | Query | Warm ms C / D | MAD ms | Change by order | Control by order | CPU ms C / D | Allocated MiB C / D |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Serial | 8 | 57.88 / 56.55 | 0.86 / 1.10 | -5.6% / +1.4% | +3.6% / -0.3% | 59.02 / 58.23 | 5.38 / 5.38 |
| Serial | 10 | 64.03 / 63.82 | 1.43 / 0.92 | -3.2% / +2.9% | -0.2% / +5.2% | 67.46 / 69.08 | 12.89 / 7.21 |
| Serial | 18 | 44.32 / 45.54 | 2.83 / 3.14 | +2.9% / +2.6% | +0.2% / -0.8% | 45.46 / 44.29 | 22.95 / 22.95 |
| Serial | 11 | 25.95 / 26.83 | 1.18 / 0.83 | +4.8% / +2.0% | -5.9% / +19.0% | 23.91 / 24.07 | 3.70 / 3.70 |
| Serial | 14 | 35.81 / 35.81 | 1.18 / 1.15 | +1.4% / -1.5% | -2.4% / -1.0% | 36.84 / 38.09 | 1.67 / 1.67 |
| Serial | 19 | 65.47 / 66.03 | 0.99 / 0.75 | +0.4% / +1.3% | -1.7% / -0.9% | 70.68 / 69.44 | 2.52 / 2.52 |
| Four lanes | 6 | 20.80 / 21.22 | 1.22 / 1.28 | +1.0% / +3.0% | +9.3% / -2.0% | 41.83 / 38.01 | 0.29 / 0.29 |
| Four lanes | 8 | 34.87 / 34.45 | 1.67 / 1.53 | -0.5% / -1.9% | -7.4% / -6.9% | 66.31 / 66.16 | 3.95 / 3.95 |
| Four lanes | 9 | 50.92 / 47.47 | 5.03 / 3.13 | -9.0% / -4.6% | +6.0% / -14.2% | 92.22 / 96.96 | 5.78 / 8.42 |
| Four lanes | 15 | 16.64 / 15.82 | 1.33 / 0.73 | -6.6% / -3.1% | +0.3% / -9.4% | 32.08 / 34.19 | 2.84 / 2.84 |

Serial Q18 still lost more time than either control. The loss was concentrated before first pull (44.04 / 45.21 ms), with schema delivery at 2.17 / 2.19 ms and Python conversion at 0.11 ms on both. Every repeat profile recorded zero chain filter rows. The first forward profiles reused the same 600,572 input rows. Compare scan reuse and scheduling under fixed load before assigning a cause.

Serial Q8's outlier did not recur. Of the parallel losses only Q6 was slower in both orders on repeat, within control movement in one order. Parallel Q9 deserves an allocation check. Four of eight D profiles allocated about 11 MiB, compared with one of eight on C. The others allocated about 5.8 MiB. The short sweep moved in the opposite direction. Two forward D profiles emitted the same 32,160 rows but recorded 4.59 and 10.09 million bytes on the join chain's driving thread. Track how frequently the higher allocation occurs in longer sessions.

## How to reproduce

Use the [same release setup, RAM-backed wrapper, input hashes and timing definitions](count-key-and-replay-buffers.md#verification-and-reproduction). The candidate is a one-condition planner change. The baseline C already includes the count and Arrow partition changes. Results here isolate that last planner change. The earlier bounded comparisons still apply because the spill-enabled condition is unchanged.

| Wheel | Engine revision | SHA-256 |
| --- | --- | --- |
| C | `be2e977` | `650bf09e87970aa46a08c32536cd5f131586a2fb19b0da48aee7a024d7eccfed` |
| D | `ca20d8f` | `6a85f84790241e58300999768c553ba08613992ee2890a6bd930ab42c24c6b9c` |

Run C D D C, then swap interpreters for D C C D and reverse explicit lists. Controls use two installations of C. Keep the default order for all 22 queries. Use one reader per lane, 8,192-row batches, 256 MiB tracked state, one million state rows and no spill. Each matrix uses one cold action per leg. Jobs overlapped on separate CPU sets on a shared Linux machine.

```bash
run_checked "$tag" python3 -m tools.benchmarks.run_tpch_matrix \
  --baseline "$C" --candidate "$D" --cpus 7 --scale-factor 0.1 \
  --duckdb-threads 1 --runs 1 --warm-repeats 10 --profile-repeats 3 \
  --schema-timings --output-dir "$scratch/$tag" --mode serial --queries 3,7,8,10,18
```

| Queries | Mode | CPUs | Scale | Warm / profiles | Control |
| --- | --- | --- | --- | --- | --- |
| 3,7,8,10,18 | serial | 7 | 0.1 | 10 / 3 | Yes |
| 3,7,8,10,18 | parallel | 20–23 | 0.1 | 6 / 2 | Yes |
| 3,7,10 | serial | 24 | 0.25 | 4 / 2 | Yes |
| All 22 | serial | 28 | 0.1 | 3 / 1 | No |
| All 22 | parallel | 20–23 | 0.1 | 3 / 1 | No |
| 8,10,18 | serial | 25 | 0.1 | 12 / 2 | Yes |
| 11,14,19 | serial | 26 | 0.1 | 12 / 2 | Yes |
| 6,8,9,15 | parallel | 20–23 | 0.1 | 10 / 2 | Yes |

For the first-action study run the following command in the same eight-leg order for C/D and for the C/C control. Set `py` to the leg's interpreter. Give each output a unique name.

```bash
run_checked "$tag" taskset -c 29 "$py" -m tools.benchmarks.tpch_cold_actions \
  --query 3 --scale-factor 0.1 --runs 3 --warm-repeats 4 --batch-size 8192 \
  --max-memory-bytes 268435456 --max-state-rows 1000000 --no-spill \
  --worker-totals --worker-residency --schema-timings --output "$scratch/$tag.json"
```

The final Release build passed 4,503 .NET tests. The installed wheel passed 1,627 Python tests in the engine, join, aggregation and benchmark suites and 1,162 in the remaining suites. The [focused .NET cases](../../tests/RePark.Tests/ParquetJoinFilterTests.cs) check nulls, duplicates, reordered projections, shared scans, disabled filters, broad lookups and a dense lookup with a hash collision. The first collision test expected early filtering. Its three keys span 11, below the sparse cutoff of 12. The corrected test checks ordinary probing and exact output.

The [local Iceberg drills](count-key-and-replay-buffers.md#verification-and-reproduction) also passed using D and the original A wheel for cross-build checks. No production tables or credentials were used. The resource supervisor sampled every 250 ms. Across both studies the minima were 95.50 GiB available RAM, 57.45 GiB free on tmpfs and 655.68 GiB free on the checkout volume. The host swap-out counter stayed constant.
