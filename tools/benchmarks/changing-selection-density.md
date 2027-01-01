# Q8 join reads when density changes

Keep the first-batch fallback. When one row in a hundred matched throughout, warm actions fell from 14.14 to 8.87 ms with parts first and from 13.62 to 8.61 ms with parts second. Both orders of measurement improved beyond control movement. When a sparse start led into a dense tail, warm times generally improved but allocation rose. Two cold regressions exceeded their controls. Keep these distributions in the tests for changes to the reader.

## Input and method

Use the [Q8 payload reader](selective-join-payloads.md) with the [same host and packages](overnight-reader-widths.md#inputs-and-method). A completed membership index can reject positions before reading the rest of the columns. If more than one eighth of the first key batch matches, the reader returns the entire row group to ordinary projection before emitting any rows. This experiment asks what happens if most rows match **after** that decision. The SQL uses the same join mechanism as Q8 on a smaller generated input with controlled skew.

| File | Revision or rows | SHA-256 |
| --- | --- | --- |
| Installed wheel | `56d91a8` | `350ce48512680bb9b9e1f07a8ff7cd806a7a5b91b1fad0458686184cbf825fbe` |
| empty.parquet | 131,099 rows | `75d5000ce78abd988319d16d442ef360e371dbbf611214f73721324cde2cdecb` |
| head.parquet | 131,099 rows | `31fe4e93ed600c01950ef07aa8b6cde3bd59ea390a76df0505cd0e55634ca815` |
| hot.parquet | 131,099 rows | `04a569058fdfb247cda7b27a7fe06c05e0a1f4fe7529aa3ae92862d7ee48ade6` |
| low.parquet | 131,099 rows | `308df6234ca4847dc158f8b6a9cf8bc3f052146e70eae8e189614c0d66588772` |
| middle.parquet | 131,099 rows | `d2cc018eddfec944b9d9811caf1ff501dc664f074e4da8f15f21d6dd85a18640` |
| parts.parquet | 16,384 rows | `1f8d7fb6c41a3146cc6c6320b11a7a39879dc260c32febb223a5783c77d10803` |
| zones.parquet | 2 rows | `d933c7ea0e72b98b2fa6835e61caab3c166101741b83cf4bc91bec9e37e06585` |

Use 131,099 fact rows in four groups of 32,771 plus a final 15 rows. The first batch of each group has up to 8,192 rows. In each region a match means that 37 times the zero-based row ID modulo 100 is below the threshold in the table. Make every 257th key null starting at zero. This overrides the threshold. The part key equals 128 times (ID modulo 128), with one added for a miss. The zone is the ID modulo two. Amount is a Decimal128(18, 3) with coefficient ID minus 11,000, null every seventh row starting at zero.

| File | First batch threshold | Later threshold |
| --- | --- | --- |
| low | 1 | 1 |
| empty | 0 | 100 |
| hot | 1 | 100 |
| middle | 1 | 25 |
| head | 100 | 1 |

Parts has keys 0 through 16,382 plus another row for zero. Set enabled to zero for multiples of 128 and one for all others. Zones contains zero and one. Write all integers as Int64. Use the default PyArrow 26.0.1 Parquet writer and one row group per dimension. Name the parts columns item and enabled, and the zone key zone. Give the fact columns names id, part, zone and amount in that order. Join parts first for True and zones first for False. Force the right build, disable reordering and keep runtime join filters enabled.

```sql
SELECT COUNT(*) AS total, SUM(id) AS ids, SUM(amount) AS amounts,
       SUM(zone) AS zones, SUM(enabled) AS check_value
FROM (SELECT id, part AS item, zone, amount FROM facts) AS f
JOIN (SELECT item, enabled FROM parts WHERE enabled < 1) AS p USING (item)
JOIN zones USING (zone)
```

Run from an installed Release wheel with the [offline wrapper](ram-backed-analytical-checks.md#reproduce-safely-on-linux) and supervisor. Keep data, builds, worker files and spill in a private executable tmpfs. Reserve 60 GiB of available RAM and 32 GiB free on each volume with 250 ms sampling. Pin four physical cores. Use a new reusable session per case with four execution lanes, four readers, 8,192-row batches, 32,768 state rows, 64 MiB tracked memory and 1 GiB spill.

## Verification and physical reads

For each of the 20 settings compare every projected row with independently generated ID, item, zone, amount and enabled values. Match the duplicate zero key twice. Check every timed aggregate against the independent count and sums. Require the same schema, zero queued bytes and tracked memory at completion, no spill and an empty scratch directory. Check that every profile agrees with the independent verification run on decoded, skipped and emitted values, calls and column chunks.

First indicates the position of the parts join. Predicates count keys in groups on the selective path. Values count the three materialized payload columns before duplicate expansion. Decoded includes gaps bridged by the 256-row coalescing rule. Read and Skip count native calls. Tracked is the peak in bytes for the verification profile.

| Data | First | Joined | Predicates | Decoded | Values | Skipped | Read | Skip | Tracked |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| low | True | 1345 | 131099 | 388248 | 3915 | 5049 | 396 | 48 | 304650 |
| low | False | 1345 | 131099 | 388248 | 3915 | 5049 | 396 | 48 | 304650 |
| empty | True | 98701 | 131099 | 294948 | 293796 | 98349 | 312 | 12 | 3486410 |
| empty | False | 98701 | 131099 | 294948 | 293796 | 98349 | 312 | 12 | 3486378 |
| hot | True | 99037 | 131099 | 391860 | 294774 | 1437 | 408 | 24 | 3486410 |
| hot | False | 99037 | 131099 | 391860 | 294774 | 1437 | 408 | 24 | 3486378 |
| middle | True | 25035 | 131099 | 391701 | 74430 | 1596 | 405 | 57 | 1794858 |
| middle | False | 25035 | 131099 | 391701 | 74430 | 1596 | 405 | 57 | 1770282 |
| head | True | 33917 | 0 | 0 | 0 | 0 | 0 | 0 | 3486410 |
| head | False | 33917 | 0 | 0 | 0 | 0 | 0 | 0 | 3486346 |

At 1% throughout, the selective path materialized only 3,915 values but decoded 388,248 of 393,297. The empty start avoided more physical work. The reader could skip the initial 8,192 rows of each full group before its first payload read. For a dense first batch the selective counters stayed at zero. Decoder rows rose from 147,485 to 180,268, including the four initial key batches and the final 15 keys that triggered fallback. The reader opened 28 column chunks instead of 20. Fallback preserves results and still costs an extra key read.

## Elapsed time and CPU

Compare two runs of the ordinary reader for the control. Then set `late_parquet_materialization` to false / true, leaving the engine and other settings unchanged. Run A B B A then B A A B. Reverse file and join order in the second half. Register the local Parquet views before timing. In each leg time the SQL call through Arrow conversion, once cold and 24 times warm, then collect four separate profiles. Cold refers to the first action in that session. Check all 4,000 timed actions and 640 profiles.

Cold averages first actions. Warm averages four session medians per side. MAD averages the within-session median absolute deviations. F and R show warm changes in the two orders. Positive is slower. Times are milliseconds. CPU, allocation across worker threads, pause, summed decoder time and reader wait are medians across profiles. CPU F and CPU R compare means of within-session profile medians. Tracked bytes, queued bytes and generation 2 collections are maxima. The process tree includes the Python benchmark.

- With the low threshold throughout, the queued peak fell from 1,327,104 to 13,124 bytes. Peak tracked state rose by 215,040 bytes, the reservation for four readers. The ordinary reader allocates less managed memory here. The selective reader spends less CPU and returns far fewer payload values to the join.
- With an empty first batch and all later keys matching, warm time with parts second fell from 49.80 to 36.43 ms beyond both controls. With parts first, CPU rose from 53.46 to 76.22 ms. The first CPU increase stayed within control movement. Allocation rose from 5.13 to 9.06 MiB. For the 1% start and dense tail, both join orders improved in warm elapsed time beyond control movement. Neither showed a consistent CPU gain against the controls.
- With a 1% start and 25% tail, warm elapsed time and CPU both improved beyond control movement with parts first. With parts second the elapsed reduction in reverse stayed inside the control. When the first batch was dense, warm time split by order for both joins. Avoid predicting the benefit from the fraction of keys in the dimension alone.
- The first action was slower beyond both control changes in two cases. The 25% tail with parts first went from 139.76 to 153.35 ms (+5.2% and +14.3% versus −2.4% and −1.8%). The empty start with parts second went from 160.79 to 168.17 ms (+4.0% and +5.2% versus +2.1% and +2.8%). Retest cold time separately. These comparisons use four first actions per side and some of the unchanged runs varied substantially.

The decoder timer covers Arrow batch reads. The selective path also reads payload columns through the native Parquet API outside that timer. Compare whole-action CPU and elapsed time when judging whether reads improved. The low-threshold result suggests a separate test of how the reader processes optional columns with no missing values. At that density, most physical values are still decoded and very few are copied.

### Unchanged reader

| Data | First | Cold | Warm | MAD | F | R | CPU | Worker MiB | Pause | Decode | Wait |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| low | True | 142.06 / 131.70 | 13.95 / 13.62 | 1.60 / 1.92 | -2.1% | -2.6% | 31.62 / 26.17 | 0.31 / 0.31 | 1.97 / 2.30 | 15.61 / 15.14 | 5.38 / 6.58 |
| low | False | 139.60 / 137.01 | 14.43 / 13.68 | 1.53 / 1.71 | -11.4% | +1.0% | 31.37 / 28.70 | 0.38 / 0.38 | 2.35 / 2.98 | 20.00 / 19.10 | 9.15 / 7.50 |
| empty | True | 160.15 / 165.75 | 44.15 / 53.24 | 10.22 / 8.27 | +36.3% | +4.9% | 65.34 / 70.85 | 5.13 / 5.13 | 2.48 / 2.22 | 19.22 / 19.52 | 5.82 / 5.21 |
| empty | False | 164.81 / 168.85 | 51.02 / 47.47 | 10.98 / 10.15 | -4.7% | -9.2% | 67.87 / 60.53 | 8.91 / 8.91 | 2.73 / 2.53 | 19.52 / 19.83 | 5.81 / 6.07 |
| hot | True | 157.60 / 162.23 | 47.41 / 49.95 | 10.32 / 13.76 | +9.1% | +1.6% | 68.22 / 49.74 | 5.15 / 5.15 | 2.57 / 2.27 | 19.99 / 17.45 | 4.93 / 3.83 |
| hot | False | 164.11 / 156.95 | 47.65 / 53.11 | 8.68 / 9.19 | +13.9% | +9.1% | 68.29 / 67.44 | 8.95 / 8.95 | 3.26 / 3.25 | 18.37 / 19.97 | 4.06 / 4.12 |
| middle | True | 144.51 / 141.46 | 19.83 / 23.76 | 3.42 / 5.21 | +30.1% | +10.6% | 48.48 / 50.70 | 1.56 / 1.56 | 2.13 / 2.96 | 19.22 / 20.40 | 3.87 / 4.44 |
| middle | False | 143.66 / 145.78 | 22.10 / 25.26 | 3.54 / 4.88 | +4.4% | +24.4% | 49.02 / 49.77 | 2.48 / 2.48 | 2.17 / 2.37 | 17.94 / 20.43 | 3.46 / 3.77 |
| head | True | 146.35 / 149.78 | 33.79 / 32.63 | 7.03 / 6.27 | -4.0% | -2.8% | 52.86 / 52.76 | 2.13 / 2.13 | 2.38 / 2.98 | 19.84 / 19.51 | 8.61 / 8.23 |
| head | False | 148.03 / 146.00 | 30.67 / 27.82 | 6.50 / 2.80 | -3.5% | -16.1% | 59.30 / 57.64 | 3.44 / 3.44 | 2.77 / 3.31 | 19.36 / 19.19 | 5.48 / 6.22 |

### Ordinary and selective reads

| Data | First | Cold | Warm | MAD | F | R | CPU | Worker MiB | Pause | Decode | Wait |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| low | True | 137.60 / 149.10 | 14.14 / 8.87 | 1.07 / 0.91 | -33.0% | -41.9% | 26.77 / 16.80 | 0.31 / 0.55 | 2.79 / 0.47 | 17.31 / 2.04 | 7.45 / 5.32 |
| low | False | 140.87 / 149.30 | 13.62 / 8.61 | 1.41 / 0.88 | -40.1% | -33.0% | 27.36 / 18.36 | 0.38 / 0.56 | 2.85 / 0.49 | 17.93 / 2.53 | 6.90 / 5.66 |
| empty | True | 161.57 / 164.02 | 50.07 / 46.61 | 12.22 / 11.30 | -9.5% | -5.0% | 53.46 / 76.22 | 5.13 / 9.06 | 2.61 / 1.69 | 19.52 / 1.47 | 5.61 / 5.23 |
| empty | False | 160.79 / 168.17 | 49.80 / 36.43 | 10.77 / 5.75 | -19.3% | -35.0% | 58.78 / 59.26 | 8.91 / 9.09 | 2.48 / 2.47 | 18.88 / 1.70 | 5.31 / 4.40 |
| hot | True | 161.12 / 169.84 | 57.45 / 44.76 | 11.02 / 6.65 | -25.3% | -18.1% | 112.03 / 67.56 | 5.15 / 9.11 | 2.84 / 1.70 | 20.37 / 1.82 | 4.04 / 6.76 |
| hot | False | 162.89 / 168.68 | 48.80 / 41.44 | 11.10 / 10.67 | -17.8% | -12.3% | 47.58 / 59.44 | 8.95 / 9.14 | 2.33 / 2.23 | 17.39 / 1.72 | 5.02 / 6.04 |
| middle | True | 139.76 / 153.35 | 27.95 / 14.81 | 8.72 / 1.99 | -46.1% | -47.8% | 65.49 / 33.97 | 1.56 / 2.70 | 3.13 / 1.57 | 19.64 / 3.12 | 3.81 / 4.77 |
| middle | False | 145.85 / 150.44 | 20.08 / 15.61 | 4.28 / 2.02 | -25.2% | -19.2% | 52.23 / 40.55 | 2.48 / 2.67 | 2.46 / 1.73 | 19.71 / 2.92 | 3.59 / 4.07 |
| head | True | 149.29 / 154.06 | 30.66 / 32.73 | 5.94 / 7.04 | -16.0% | +35.1% | 56.54 / 44.04 | 2.13 / 2.35 | 2.99 / 2.31 | 21.06 / 20.03 | 6.73 / 6.60 |
| head | False | 151.85 / 148.01 | 28.75 / 26.22 | 6.36 / 3.07 | +8.8% | -24.8% | 54.09 / 45.43 | 3.44 / 3.66 | 3.36 / 2.57 | 21.77 / 18.26 | 6.64 / 6.83 |

### Resource peaks and CPU by order

Control peak process tree 272.1 MiB.
Change peak process tree 276.1 MiB.

| Pair | Data | First | Tracked B | Queue B | Gen2 | CPU F | CPU R |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Control | low | True | 89,610 / 89,610 | 1,327,104 / 1,327,104 | 2 / 2 | -32.3% | +6.2% |
| Control | low | False | 89,610 / 89,610 | 1,327,104 / 1,327,104 | 2 / 2 | -9.2% | -5.7% |
| Control | empty | True | 3,271,370 / 3,271,370 | 1,327,104 / 1,327,104 | 2 / 2 | +22.2% | +15.9% |
| Control | empty | False | 3,271,338 / 3,271,338 | 1,327,104 / 1,327,104 | 2 / 2 | -14.0% | -15.9% |
| Control | hot | True | 3,271,370 / 3,271,370 | 1,327,104 / 1,327,104 | 2 / 2 | +35.6% | -10.1% |
| Control | hot | False | 3,271,338 / 3,271,338 | 1,327,104 / 1,327,104 | 2 / 2 | +11.3% | +9.2% |
| Control | middle | True | 1,579,818 / 1,579,818 | 1,327,104 / 1,327,104 | 2 / 2 | +30.0% | -30.3% |
| Control | middle | False | 1,555,242 / 1,555,242 | 1,327,104 / 1,327,104 | 2 / 2 | +8.8% | +7.0% |
| Control | head | True | 3,271,370 / 3,271,370 | 1,327,104 / 1,327,104 | 2 / 2 | +19.5% | -0.4% |
| Control | head | False | 3,271,306 / 3,271,306 | 1,327,104 / 1,327,104 | 2 / 2 | -7.1% | +16.8% |
| Change | low | True | 89,610 / 304,650 | 1,327,104 / 13,124 | 2 / 1 | -34.5% | -40.6% |
| Change | low | False | 89,610 / 304,650 | 1,327,104 / 13,124 | 2 / 2 | -38.0% | -36.2% |
| Change | empty | True | 3,271,370 / 3,486,410 | 1,327,104 / 1,309,680 | 3 / 1 | +7.7% | +47.5% |
| Change | empty | False | 3,271,338 / 3,486,378 | 1,327,104 / 1,309,680 | 2 / 1 | +9.7% | -10.7% |
| Change | hot | True | 3,271,370 / 3,486,410 | 1,327,104 / 337,253 | 2 / 1 | -16.5% | -41.0% |
| Change | hot | False | 3,271,338 / 3,486,378 | 1,327,104 / 337,253 | 2 / 1 | +31.5% | -8.1% |
| Change | middle | True | 1,579,818 / 1,794,858 | 1,327,104 / 91,729 | 2 / 1 | -48.3% | -42.7% |
| Change | middle | False | 1,555,242 / 1,770,282 | 1,327,104 / 91,729 | 2 / 1 | -24.1% | -27.0% |
| Change | head | True | 3,271,370 / 3,486,410 | 1,327,104 / 1,327,104 | 2 / 2 | -33.7% | +6.9% |
| Change | head | False | 3,271,306 / 3,486,346 | 1,327,104 / 1,327,104 | 2 / 2 | -23.2% | -21.7% |
