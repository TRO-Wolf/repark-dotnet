# 0.91 string filters and decimal group state

**Keep the short-string filter and paged decimal groups.** In the 22-query test the final wheel reduced warm time on Q12 by 6.0%, Q17 by 2.7% and Q18 by 17.8%. Q20 used about 23% fewer managed bytes at essentially unchanged pooled warm latency. Results varied with query order. The tables below include the earlier regression, the longer repeats and the controls.

## What changed

The [0.90 study](q1-q21-followup.md#q18-and-q20-in-isolation) found a small but repeatable warm Q12 slowdown and mixed results on Q18 and Q20. The new measurements separate timing from managed allocation. All inputs are synthetic.

- **Q12** filters 600,572 rows to 3,155 before the join. For two equal-width strings of at most eight bytes, the [predicate](../../src/QEngine/Expressions/FilterKernel.String.cs) can reject a different width using offsets and compare the remaining values without a candidate loop. [Differential tests](../../tests/QEngine.Tests/StringPredicateTests.cs) include malformed UTF-8, embedded zeros, sliced arrays, nulls and negation.
- **Q18** groups those 600,572 rows into 150,000 order keys. A growing contiguous list repeatedly copied the existing aggregate states. [Paged slots](../../src/QEngine/Operators/Aggregates/GroupPages.cs) bound growth to a page at a time. The reducer also reserves the Arrow builders and reads short runs from the batch's bound decimal coefficient span.
- **Q17** aggregates by 20,000 part keys. On disordered input the final reducer goes straight to a dictionary of non-null integers. A separate slot represents a null key. The singleton case adds one coefficient without running a loop.
- **Q20** packs both validity bits in one byte. It uses 92,040 selected rows and 54,539 pairs of integers. Its reducer shares the page layout and binds null-free decimal buffers once per batch. The [typed and general path tests](../../tests/test_decimal_groups.py) cross page and output boundaries, revisit old keys after disorder and cancel intermediate sums that exceed Int128. The existing state limits and spill dispatch are unchanged.

### Regression that changed the implementation

We first tried paged state with the original nullable-key lookup. In a full comparison against A, this build increased Q17's warm median by 4.1%. A repeat with `--queries 1,5,10,11,12,15,16,17,18,20,21 --runs 5` showed +7.1%. We then used `--queries 16,17,20 --runs 8` in A, candidate, candidate, A order, pooling 16 observations per build. Both comparisons verified the outputs.

| Query | Warm A ms | Warm intermediate ms | Cold A ms | Cold intermediate ms |
| ---: | ---: | ---: | ---: | ---: |
| 16 | 44.90 | 45.48 | 203.46 | 200.95 |
| 17 | 97.85 | 107.02 | 251.05 | 262.36 |
| 20 | 74.36 | 78.10 | 249.17 | 249.13 |

On Q17 the first build's grouping stage took 30.4–30.9 ms in the full profiles, up from 24.2–26.3 ms. Each unordered lookup read the last paged entry before consulting the index. This motivated the primitive-key index, separate null slot and singleton path. Q20's warm increase motivated the compact pair representation. The final comparison tests the combined changes. It cannot attribute a timing difference to any one edit.

The intermediate source was `dcad63f67ab9782cb884bddb2e1fe0f4dc456b70`. Its wheel SHA-256 was `4d5c7973b5fbbc1139ca484dda5a84ddbbd83ff15d149b5a388943266e19dc08`.

## Full comparison

A is the final 0.90 development wheel. B includes the C# changes and [SELECT literal rules](../../docs/types.md#numeric-literals-in-select). The [22-query harness](tpch.md#separating-startup-scanning-and-materialization) ran A, B, B, A. Each query had three cold and three warm samples per run. Each cell is a median of six observations, in milliseconds. A negative change means less time. DuckDB supplied the reference rows. Both pairs and both same-build comparisons passed the [comparator](../../scripts/compare_tpch.py) with identical inputs, controls and results.

| Query | Warm A | Warm B | Change | Cold A | Cold B | Change |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 99.75 | 99.35 | -0.4% | 248.07 | 244.67 | -1.4% |
| 2 | 27.17 | 24.98 | -8.1% | 193.92 | 183.95 | -5.1% |
| 3 | 62.31 | 59.87 | -3.9% | 235.83 | 227.83 | -3.4% |
| 4 | 29.12 | 28.54 | -2.0% | 180.55 | 179.78 | -0.4% |
| 5 | 65.00 | 64.26 | -1.1% | 236.85 | 232.15 | -2.0% |
| 6 | 34.94 | 34.74 | -0.6% | 180.45 | 178.90 | -0.9% |
| 7 | 58.93 | 59.51 | +1.0% | 233.97 | 239.81 | +2.5% |
| 8 | 74.24 | 74.75 | +0.7% | 248.82 | 252.03 | +1.3% |
| 9 | 149.57 | 150.94 | +0.9% | 304.65 | 296.09 | -2.8% |
| 10 | 116.77 | 117.40 | +0.5% | 279.72 | 276.41 | -1.2% |
| 11 | 32.19 | 31.40 | -2.4% | 194.89 | 193.89 | -0.5% |
| 12 | 71.64 | 67.34 | -6.0% | 225.95 | 227.05 | +0.5% |
| 13 | 105.67 | 103.49 | -2.1% | 242.75 | 242.42 | -0.1% |
| 14 | 47.85 | 46.47 | -2.9% | 204.86 | 197.46 | -3.6% |
| 15 | 40.37 | 39.39 | -2.4% | 204.90 | 202.32 | -1.3% |
| 16 | 45.13 | 44.95 | -0.4% | 197.73 | 196.35 | -0.7% |
| 17 | 99.12 | 96.41 | -2.7% | 250.97 | 249.81 | -0.5% |
| 18 | 83.64 | 68.79 | -17.8% | 252.24 | 237.14 | -6.0% |
| 19 | 82.22 | 81.99 | -0.3% | 246.40 | 240.31 | -2.5% |
| 20 | 77.25 | 77.24 | 0.0% | 255.10 | 246.09 | -3.5% |
| 21 | 142.64 | 138.67 | -2.8% | 314.28 | 313.17 | -0.4% |
| 22 | 41.92 | 41.17 | -1.8% | 192.93 | 191.49 | -0.7% |

The sum of warm medians fell from 1,587.42 to 1,551.65 ms (−2.3%). Both pairs improved, by 45.69 ms and 38.90 ms. The baseline runs differed by 23.66 ms. Cold medians summed to 5,125.80 and 5,049.14 ms (−1.5%). The cold change was smaller than the 146.89 ms baseline spread. These sums give every query equal frequency. They do not represent an end-to-end job duration.

Warm Q7 and Q8 were slower in both pairs. Cold Q13 also rose in both pairs, with only a 0.01 ms increase in the second. Pooled medians can move in the opposite direction because they use all six samples. The separate controls below check these cases.

## Time and resources

The following measurements come from the full runs. The first two rows show the per-run medians in pair order. First pull includes planning, worker interaction and any blocking work before the first batch. Arrow time is cumulative through stream completion. Python time is the additional conversion cost.

| Metric | Q12 A | Q12 B | Q17 A | Q17 B | Q18 A | Q18 B | Q20 A | Q20 B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Warm medians by pair, ms | 74.14 / 71.33 | 68.15 / 66.54 | 98.92 / 100.29 | 95.44 / 96.70 | 78.85 / 88.43 | 69.34 / 68.23 | 76.55 / 77.94 | 80.32 / 76.76 |
| Cold medians by pair, ms | 227.76 / 224.13 | 231.18 / 223.24 | 255.81 / 248.61 | 247.85 / 251.77 | 251.00 / 252.45 | 235.19 / 237.52 | 255.54 / 253.22 | 248.22 / 245.34 |
| Warm range, ms | 69.49–76.86 | 64.92–71.35 | 95.97–100.38 | 95.06–97.39 | 77.66–91.20 | 67.23–77.16 | 75.36–84.39 | 75.72–80.69 |
| Warm sample standard deviation, ms | 2.63 | 2.64 | 1.65 | 0.86 | 6.71 | 4.29 | 3.27 | 2.07 |
| Cold range, ms | 220.17–237.11 | 215.56–234.19 | 246.50–269.80 | 245.69–258.54 | 248.34–257.78 | 230.58–242.42 | 251.71–265.63 | 237.95–249.70 |
| Median cold first pull, ms | 225.578 | 226.030 | 250.522 | 249.598 | 251.231 | 236.155 | 254.351 | 245.351 |
| Median warm first pull, ms | 71.382 | 67.096 | 98.847 | 96.129 | 83.292 | 68.449 | 77.003 | 76.993 |
| Median warm through Arrow, ms | 71.580 | 67.289 | 99.055 | 96.356 | 83.525 | 68.669 | 77.197 | 77.194 |
| Median warm Python conversion, ms | 0.056 | 0.056 | 0.057 | 0.058 | 0.116 | 0.116 | 0.050 | 0.050 |
| Pipeline self time, ms | 37.90–39.21 | 31.58–34.08 | 24.44–25.67 | 19.44–20.35 | 36.20–46.77 | 25.28–28.13 | 24.07–31.17 | 23.77–25.81 |
| Pipeline self allocation, MB | 0.43 | 0.43 | 8.05 | 3.99 | 40.95 | 13.37–13.38 | 19.83–19.84 | 12.24–12.25 |
| Worker allocation, MB | 14.50–14.51 | 14.50–14.52 | 12.33 | 8.29–8.30 | 57.65 | 30.08 | 32.76–32.77 | 25.18 |
| Managed bytes per input row, approximate | 19.3 | 19.3 | 19.9 | 13.4 | 75.3 | 39.3 | 46.7 | 35.9 |
| Peak tracked state, bytes | 46,288,576 | 46,288,576 | 11,204,896 | 11,204,896 | 55,579,720 | 55,579,720 | 34,915,904 | 34,915,904 |
| Worker GC pause, ms | 0.83–2.74 | 0.87–1.78 | 4.00–4.13 | 6.42–6.61 | 2.57–2.79 | 3.55–4.14 | 2.66–2.86 | 2.88–3.55 |

Profiles ran separately after timing. Pipeline measurements cover the driving thread of the scan stage producing the indicated row count. Worker allocation is managed allocation across threads. MB uses 1,000,000 bytes. Bytes per input row divides worker allocation by the sum of input table sizes in rows, counting each table once. Sampled peak tree RSS was 561.9–564.2 MiB on A and 556.4–564.0 MiB on B. Every profile returned to zero tracked bytes and wrote zero spill bytes.

## Longer repeat

The follow-up covers Q12, Q16, Q17, Q18, Q20 and Q21. Each wheel supplied ten samples per query and mode across two runs. The order and controls were unchanged. Times below are separate pooled medians in milliseconds.

| Query | Warm A | Warm B | Change | Cold A | Cold B | Change |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 12 | 70.88 | 67.75 | -4.4% | 229.36 | 223.02 | -2.8% |
| 16 | 44.61 | 44.99 | +0.8% | 200.37 | 199.00 | -0.7% |
| 17 | 98.90 | 95.64 | -3.3% | 254.79 | 249.06 | -2.2% |
| 18 | 87.99 | 69.19 | -21.4% | 248.34 | 239.99 | -3.4% |
| 20 | 73.73 | 76.74 | +4.1% | 247.43 | 243.34 | -1.6% |
| 21 | 139.06 | 139.44 | +0.3% | 309.73 | 311.33 | +0.5% |

Warm Q12, Q17 and Q18 improved in all four pairs. Profiles for those queries show lower scan-stage times in both full pairs. The estimated worker allocation fell about 33% on Q17 and 48% on Q18. Pauses attributed to GC rose on Q17, Q18 and Q20 in the full profiles. The peak tracked state remained unchanged.

**Q20 is an allocation trade-off.** The full warm median barely changed and the repeat was 4.1% slower, losing 3.31 ms and 1.85 ms in the two repeat pairs. Cold time improved in all four pairs. Keep the compact representation for the allocation reduction. Before making a latency claim, profile the pair lookup and GC under larger and skewed inputs. Q16 and Q21 moved in different directions between runs.

### Other regressions

We repeated the five-sample commands with `--queries 7,8,13`, new output paths and the same A, B, B, A order. Both pairs passed the comparator. Times are pooled medians of ten observations per build in milliseconds.

| Query | Warm A | Warm B | Change | Cold A | Cold B | Change |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 7 | 60.08 | 59.64 | -0.7% | 238.13 | 232.70 | -2.3% |
| 8 | 74.01 | 73.38 | -0.8% | 245.84 | 250.56 | +1.9% |
| 13 | 107.75 | 109.48 | +1.6% | 243.98 | 246.37 | +1.0% |

Warm Q7 and Q8 recovered on repeat. Cold Q8 lost time in both repeat pairs. Cold Q13 was slower in all four pairs, with a 1.0% increase in this repeat. Follow up on cold Q8 and Q13 separately from the Q20 allocation trade-off.

## Filter-only control

We also timed a staged Arrow column of 1,048,576 strings in A, B, B, A order. The candidate set and the input repeated identically in every run. Each measurement below is the median of ten warm `collect()` calls after discarding two initial calls. Every call returned 262,144 and the profile reported 1,048,576 batch predicate rows when enabled and zero otherwise.

| Option | A1 ms | B1 ms | B2 ms | A2 ms |
| --- | ---: | ---: | ---: | ---: |
| Scalar control | 112.562 | 112.406 | 112.569 | 113.929 |
| Batch predicates | 8.956 | 4.645 | 5.798 | 8.961 |

This isolates a favorable two-literal pattern on repeating data. Real Q12 includes Parquet decoding, additional predicates and a join. To repeat the control, save the following as `filter_control.py` and replace the TPC-H command after `"$py" -I` in the reproduction loop with the script path for its first four runs.

```python
import statistics
import time
import pyarrow as pa
from qengine import Session

values = ["AIR", "RAIL", "SHIP", "MAIL", "TRUCK", "FOB", "REG AIR", None]
table = pa.table({"mode": pa.array(values * 131072, type=pa.string())})
for batch in (False, True):
    with Session(reuse_worker=True, execution_parallelism=1, batch_predicates=batch) as session:
        session.createDataFrame(table).createOrReplaceTempView("modes")
        q = session.sql("SELECT COUNT(*) AS n FROM modes WHERE mode = 'SHIP' OR mode = 'MAIL'")
        times = []
        for _ in range(12):
            start = time.perf_counter_ns()
            result = q.collect()
            times.append((time.perf_counter_ns() - start) / 1e6)
            assert result == [{"n": 262144}]
        profile = q.profile()
        assert profile["currentMemoryBytes"] == 0
        print(batch, profile["batchPredicateRows"], round(statistics.median(times[2:]), 3))
```

## Reproduction

Use the [0.90 paired commands](q1-q21-followup.md#reproduce-the-paired-wheel-runs) with the two installations below. Replace the five-run subset with `--queries 12,16,17,18,20,21`. Both wheels still report 0.88.0. The source revisions identify their runtime code.

| Wheel | Source revision | SHA-256 |
| --- | --- | --- |
| A | `6755c426bf175104e3dc8299ad01f3ee74056257` | `dddab8414043effe707c12ef2cb65cb718c43845c2d640da6025c2c3c7f28226` |
| B | `3b61e27d0258c6e3a418a7c6dc719b5cac11a72f` | `f88d50c38b91c477526e52d4c0971de8d444bebf7d3887d6864278c10234b55c` |

The local runs used one logical CPU on a Linux x86-64 Threadripper 3970X, .NET 11.0.0, CPython 3.12.3, PyArrow 26.0.1, DuckDB and its TPC-H extension 2.0.0. QEngine used a 256 MiB tracked budget, one million state rows and no spill. DuckDB used 512 MB. All runs used generated SF 0.1 Parquet and loopback-only networking. The 19-group lineitem file had SHA-256 `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447`. Cold starts include a new worker with a warm OS file cache. These are local TPC-H-derived measurements. Larger scales, disk-cold runs, concurrent loads and spill need separate validation.
