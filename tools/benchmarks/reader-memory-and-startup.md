# Concurrent reader memory and Q21 first actions

## Experiment

The [two-client sweep](concurrent-tpch-memory.md#two-client-results-on-december-23) found higher peak memory for Q18 at four readers. The [first-action study](tpch-cold-actions.md#q21-on-december-23) found slower Q21 first actions in fresh workers at SF 1 when the typed count predicate was enabled. The initial comparison used two Linux x64 QEngine 0.90.0 Release wheels. A follow-up isolated the buffer option on two installs of the final wheel. All studies used generated TPC-H inputs or synthetic Parquet data on December 23. All data tests used [loopback isolation](../../scripts/iceberg/offline.sh).

- A is `9d6600f`, wheel SHA-256 `b659990ef3df1322a7047e97e211b22c7141316daabeb5bec2fbc6d1f9b1aa3b`. The unchanged control used a separate installation of the identical wheel.
- B is a development build with 64 KiB Parquet input buffering for enlarged local pulls, batched filtered-group counters and the [post-query runtime request](tpch-cold-actions.md#worker-runtime-totals) from `73ff9f7`. Its wheel SHA-256 is `a876c851696b1965660754451a9476cd0f4b114a66ecfb6093025c76659ffeb4`. This build predates the final option and two changes to Iceberg cancellation during cache lookup. The latter do not affect local scans.

The shared Linux Threadripper 3970X ran SDK 11.0.100, .NET 11.0.0 with no tiering overrides, Python 3.12.3, PyArrow 26.0.1 and DuckDB/dbgen 2.0.0. The supervisor requested 100 ms samples with 18 GiB available memory and 20 GiB free disk reserves. Each client used four fixed cores, four execution lanes, four readers and 8,192-row logical batches with 256 MiB tracked state, a million state rows and 1 GiB spill. The client groups were disjoint on one host. No worker or reader defaults changed.

The SF 1 lineitem file contained 6,001,215 rows in 184 Snappy groups. SHA-256 was `43371cb98a443f06c3dc9eabd5e8167f7421ae2422795440d92f9b218e175017`. The comparisons checked generated file hashes, SQL, typed and ordered results against DuckDB, structural Arrow schemas, limits and spill cleanup.

## Two simultaneous clients

Repeat the [concurrent command](concurrent-tpch-memory.md#run-the-sweep) with only four readers, `--scale-factor 1 --profile-repeats 1` and three warm queries. Run identical wheels first, then A/B/B/A, then swap the two interpreter paths to run B/A/A/B. In each invocation both clients use the same wheel. Each client runs Q17 then Q18. The barrier checks actual overlap on each first, warm and separate profile action.

Warm time averages each session's median. First times and profiled worker CPU are means in milliseconds. Worker memory is the highest individual process-lifetime peak seen in the profiles. Tree memory is the largest sample during the intersection of the clients' actions for that query. Both use MiB. The identical-wheel control uses the first installation as A and the second as B. The other columns keep the prior wheel on the left throughout.

| Order | Query | First ms | Warm ms | Warm change ms | Warm ratio | CPU ms | Worker MiB | Tree MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Identical | Q17 | 1,306.3 / 1,499.2 | 1,117.3 / 1,318.7 | +201.4 | 1.180 | 1,411.1 / 1,553.7 | 322.7 / 327.7 | 1,074.9 / 1,053.9 |
| Identical | Q18 | 1,470.4 / 1,648.7 | 1,129.2 / 1,102.6 | -26.6 | 0.976 | 1,642.4 / 1,400.9 | 403.9 / 389.8 | 1,199.0 / 1,175.8 |
| A/B/B/A | Q17 | 1,256.5 / 1,233.5 | 1,037.2 / 974.2 | -63.0 | 0.939 | 1,358.0 / 1,517.5 | 350.3 / 324.9 | 1,100.0 / 1,082.4 |
| A/B/B/A | Q18 | 1,647.6 / 1,653.8 | 1,051.5 / 894.0 | -157.5 | 0.850 | 1,761.4 / 1,921.0 | 365.3 / 355.7 | 1,152.9 / 1,107.1 |
| B/A/A/B | Q17 | 1,217.0 / 1,238.3 | 1,028.3 / 1,133.2 | +104.9 | 1.102 | 1,377.3 / 1,392.4 | 317.2 / 327.9 | 1,047.0 / 1,081.1 |
| B/A/A/B | Q18 | 1,581.9 / 1,483.3 | 1,014.4 / 1,050.9 | +36.5 | 1.036 | 1,373.8 / 1,573.1 | 389.6 / 383.8 | 1,187.1 / 1,173.4 |

All 120 windows overlapped and contained samples. Including input generation, the three runs peaked at 1,878.8, 1,890.6 and 1,883.9 MiB. Maximum gaps between nominal 100 ms samples reached 1,042, 1,638 and 1,167 ms. A short peak may be missing.

Q18 had lower sampled tree memory with B in all four pairs. The largest sample fell 45.8 and 13.8 MiB in the two orders. The unchanged control itself moved 23.2 MiB. CPU rose 9.1% and 14.5%. Warm time fell 15.0% in one order and rose 3.6% in the other. Q17 changed direction for both memory and warm time.

Every Q17 profile decoded 12,202,430 rows in 942 batches with 35.42 MiB of peak tracked state and zero spill. Q18 decoded 13,652,430 rows in 1,120 batches with 51.19 MiB tracked and 34.37 MiB spilled. Mean managed allocation per profile was 73.7–73.8 MiB for Q17 and 61.4–61.5 MiB for Q18. Moving compressed input into smaller native reads can leave the tracked state and managed allocation unchanged.

## Isolating input buffering

The trial enabled buffering on every eligible scan. The final wheel at `f81a1ad` makes it [opt-in](../../docs/operations.md#measure-parquet-pulls-and-waits) and reports the actual setting. Its SHA-256 is `dcd6fbd5df0499b1d179b01296203c2e9ef302e1224d1b37e1ae60cab5fc3903`. A separate verification on that wheel checked SF 1 results against DuckDB and compared Arrow schemas with the option off and on. Q17 returned one row, Q18 returned 57 and Q21 returned 100. All six profiles finished with zero tracked memory and spill. The largest input buffer changed from zero to 65,536 bytes for Q17 and Q18. Q21 used ordinary 8,192-row pulls and reported zero for both settings.

Use two installs of this wheel with the [matrix runner](run_tpch_matrix.py) at `cfef481`. Repeat the concurrent command above, first with `--buffer-parquet-input b` and then with `--buffer-parquet-input a`. Keep the interpreter paths fixed. The first order is off/on/on/off and the second is on/off/off/on. Values below always show off then on.

| Order | Query | First ms | Warm ms | Warm change ms | Warm ratio | CPU ms | Worker MiB | Tree MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Off first | Q17 | 1,233.0 / 1,048.6 | 995.9 / 956.0 | -39.9 | 0.960 | 1,390.6 / 1,543.9 | 320.2 / 333.5 | 1,075.9 / 1,075.6 |
| Off first | Q18 | 1,522.9 / 1,526.6 | 1,091.5 / 1,079.1 | -12.4 | 0.989 | 1,540.2 / 1,662.4 | 369.9 / 363.7 | 1,177.7 / 1,164.9 |
| On first | Q17 | 1,046.8 / 1,042.8 | 889.1 / 1,024.4 | +135.4 | 1.152 | 1,488.3 / 1,463.4 | 321.1 / 315.2 | 1,069.0 / 1,041.1 |
| On first | Q18 | 1,539.4 / 1,433.9 | 942.7 / 1,039.6 | +96.9 | 1.103 | 1,686.1 / 1,815.2 | 385.8 / 367.8 | 1,179.4 / 1,118.9 |

Q18's sampled peak was lower with buffering in each of the four pairs. The largest overlapping tree samples fell by 12.8 and 60.4 MiB in the two orders. The highest individual worker peaks fell by 6.2 and 18.0 MiB. CPU rose by 7.9% and 7.7%. The warm change ranged from a 1.1% improvement to a 10.3% slowdown. Q17 warm time also changed direction, including a 15.2% slowdown when buffering ran first.

All 80 overlapping windows had samples. The two full runs peaked at 1,893.4 and 1,886.3 MiB including data generation. Maximum gaps were 466 and 835 ms. All profiles reported the requested buffer size or zero as expected, with unchanged physical batches, decoded rows, tracked state and spill. For Q18, each profile recorded 1,447 decoder calls and 930 column chunks. Mean time summed across decoder calls moved from 397.4 to 428.3 ms and from 403.5 to 385.4 ms. Reader wait moved from 93.8 to 74.5 ms and from 72.6 to 87.6 ms. Concurrent reader times overlap. Neither counter consistently explains the CPU cost.

**Keep buffering off by default.** The [small-page test](../../tests/QEngine.Tests/ParquetInputBufferTests.cs) verifies smaller reads on uncompressed 4 KiB pages and identical Arrow results. Large native pages can exceed 64 KiB. Use the option to investigate memory pressure when extra CPU is acceptable. Repeat with native allocation tracing, higher-frequency RSS sampling and dedicated cores before reconsidering the default.

## Q21 startup and counters

Run the [first-action diagnostic](tpch-cold-actions.md) with `--query 21 --scale-factor 1 --runs 2 --warm-repeats 1 --execution-parallelism 4 --parquet-parallelism 4` under the same supervisor, fixed affinity and thread settings. Use A/B/B/A and distinct reports. Each invocation uses two fresh and two parse-prestarted sessions in alternating order. No runtime RPC occurs in this comparison. Each row covers four sessions per wheel with one first and one warm action per session. Times are medians of individual actions in milliseconds.

| Worker | Wheel | First query | First range | First pull | First CPU | Warm | Warm range |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Fresh | A | 2,235.9 | 1,694–4,008 | 2,235.2 | 2,905 | 2,414.1 | 2,068–4,009 |
| Fresh | B | 1,848.4 | 1,669–2,032 | 1,845.5 | 2,405 | 2,238.2 | 1,790–2,299 |
| Prestarted | A | 2,272.8 | 1,727–3,949 | 2,271.4 | 2,810 | 2,440.6 | 2,127–3,309 |
| Prestarted | B | 1,692.0 | 1,591–2,128 | 1,691.2 | 2,280 | 1,916.7 | 1,761–2,237 |

Fresh first-query time fell 387.5 ms to 0.827 times the baseline. Compare the two pairs separately. In the first pair it fell from 1,910.4 to 1,775.0 ms. In the second it fell from 3,176.3 to 1,923.8 ms. Prestarted first actions rose from 1,844.8 to 1,911.3 ms in the first pair and fell from 3,265.9 to 1,640.3 ms in the second. The startup and first parse took 47.7 and 47.3 ms, respectively, across the two wheels. Maximum sampled tree RSS including generation was 926.6 / 927.6 MiB. The slow last A pass limits attribution. The two wheels also differ in Parquet input buffering.

### Same-wheel diagnostics

Repeat on B alone with `--warm-repeats 0 --worker-totals`, adding `--no-filter-distinct-count` on the two middle invocations. The typed reducer stays eligible. Each row gives medians across four sessions with exactly one query per worker. JIT and GC totals include worker initialization, optional parse probes, the query and the beginning of the diagnostic request. They include work on other worker threads. All 48 full Q21 actions across both studies returned the same ordered 100 rows. For every diagnostic request the reported PID matched the session worker. Scheduler wait accounting was disabled on the host.

| Worker | Predicate in reducer | Query ms | Worker CPU ms | Compilation ms | GC pause ms | Allocated MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Fresh | On | 2,050.0 | 2,710 | 180.3 | 62.6 | 380.8 |
| Fresh | Off | 2,157.6 | 2,770 | 271.9 | 62.5 | 437.4 |
| Prestarted | On | 1,870.7 | 2,595 | 180.7 | 63.4 | 380.8 |
| Prestarted | Off | 2,022.4 | 2,795 | 331.9 | 65.9 | 437.5 |

The fresh comparison changed direction from the [previous run](tpch-cold-actions.md#action-times). In the second pair the fresh median advantage was just 6.9 ms. Compilation totals varied from worker to worker and can overlap the query. The earlier 13-second observation remains unexplained. Keep predicate filtering for the stable allocation reduction. Capture scheduler waits on dedicated cores before attributing latency to the runtime.

### Isolating the ordered reducer

The [typed reducer](../../src/QEngine/Operators/Distinct/DistinctCount.Integer.cs) at `0456c81` collects tested and rejected counts locally. It publishes them once on enumeration cleanup, including cancellation and early disposal. The existing reservation stays at 128 bytes. The reducer stores the smaller of the batch and row limits and derives pool slot and staging bytes from the exact array length.

For a separate control, write two Int32 columns with PyArrow to Snappy Parquet using 32,768-row groups. Emit `(id, 0)` for IDs 0 through 1,048,575, followed by two copies of the sequence `(id, 1)` for every 1,024th ID starting at zero. The file SHA-256 was `498245af134183f994f0cb904e7e7fc6092a946476906d31485f74834ee008ff`. Use one reader and one execution lane on the same four CPUs, 2,097,152 state rows and otherwise the same limits. Register as `events`, build the following frame once per session and consume ten `toArrow()` calls followed by four independent `profile()` calls.

```sql
SELECT order_id FROM (
  SELECT order_id, COUNT(*) AS suppliers
  FROM (SELECT DISTINCT id AS order_id, supplier FROM events) AS pairs
  GROUP BY order_id
) AS c WHERE suppliers = 2 ORDER BY order_id
```

All 40 Arrow results contained the 1,024 expected Int32 keys in order. All 16 profiles processed 1,050,624 input rows and 1,049,600 unique pairs, rejected 1,047,552 groups, peaked at 37,748,800 tracked bytes, wrote 8,430,144 spill bytes and released tracked resources. Managed allocation was 65.51–65.52 MiB. In A/B/B/A order first actions took 384.7, 338.4, 340.6 and 368.4 ms. Nine-action warm medians were 186.8, 179.9, 182.1 and 208.9 ms. Profiled CPU changed direction across pairs. The reduction removes a resource lookup and two query counter updates per completed group. The time saved on a particular host remains uncertain.
