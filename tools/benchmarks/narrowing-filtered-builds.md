# Gathering fewer rows from filtered builds

Keep the change for its lower allocation. On the bounded workload at SF 0.1, the worker allocated 5.43 / 4.12 MiB per Q3 action and 6.58 / 5.88 MiB for Q8. At SF 0.25 the pairs were 38.77 / 35.47 MiB and 11.51 / 9.77 MiB. Tracked peaks and spill stayed equal. The first 22-query checks took 1.6% longer in aggregate in both modes. See the [longer repeats](#regression-checks) before interpreting individual changes.

The [first overnight change](early-spill-selection.md) rejected spill misses on the probe side. This change reduces copies from the **build** side. In Q3, customer membership rejects most orders that pass the order date. In Q8, a downstream lookup also rejects most date-filtered orders. Intersecting the existing row positions before gathering avoids materializing those order payloads. Q8 still decodes all projected line items. [Selective Parquet reads](overnight-reader-widths.md#q8-native-payloads) are a separate experiment.

## Conditions and controls

The [planner](../../docs/join-planning.md#testing-membership-before-gathering-a-filtered-scan) already attaches a later join's filter to an earlier right input. The new path borrows a completed sparse integer index while reading that input. It only narrows scattered positions from a total predicate. Contiguous positions already produce a slice. Cache replay and late payload reads can bypass the callback, so every returned batch still goes through the membership check. The exact join handles duplicate expansion. No extra key table, reader-width setting or change of join order is required.

These runs used the [same Linux host, SDK, generated inputs and benchmark dependencies](overnight-reader-widths.md#inputs-and-method). The engine at `0d23ec7` was unchanged from `137effa`. H and HH are separate installations, as are A and AA.

| Artifact | Revision or rows | SHA-256 |
| --- | --- | --- |
| P | `aeea12e` | `638fa0643d7c4a5be6d2b80e5e091401e15187a2e36ed6abd7221667e9868606` |
| H and HH | `cac82cf` | `9f1852c74a7177b2c44300b3872b598df1ca287312529682b8b3230692b8db9a` |
| A and AA | `137effa` | `df591ed4ec3156c03075b7ea4cbd0ee36e522aba881fff9f06d8d92328d50fab` |
| B | `911d2ad` | `50bad57bd069b6600d220eb18c9def8a4f92e30f4f8b728b5bcf7d9d73f7f03c` |
| SF 0.1 orders | 150,000 rows | `cdef0144eddec6d6346298d993636700ae4f9c09db50b8ca8f8f945d92d9db3b` |
| SF 0.1 lineitem | 600,572 rows | `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447` |
| SF 0.25 orders | 375,000 rows | `ff3e4f0cc8dde35873c51b3b0d01de66a818979d59c931ed271bf843dc18f9e2` |
| SF 0.25 lineitem | 1,499,579 rows | `ad3483b1ec93995a035ab93aceae16cd460f7b940671093fc7a9cd2a46009eda` |

For each comparison, run left, right, right, left and then right, left, left, right. Reverse query order too for focused runs. Cells show left / right. Warm is the mean of four session medians, MAD the mean of their within-session median absolute deviations. Forward and reverse report changes per order, positive for slower. Cold averages one first action per session. Pull measures warm latency through the first batch and Python measures conversion. CPU is process time from separate profiles. Decode sums the readers' time, which can overlap. Wait measures the driver waiting for the readers. Times are in milliseconds.

Use 8,192-row batches, four lanes and four readers, 64 MiB tracked memory, 32,768 state rows and 1 GiB spill for bounded runs. Serial uses one lane, one reader and no spill. This was a shared host. The historical comparisons ran in isolation from the other trials. Several qualification runs, builds and test jobs used disjoint CPU sets concurrently. Treat differences in host load as a source of uncertainty.

## Resident regression

Recheck the [previous 10.0% warm slowdown](compact-page-and-width-checks.md#all-22-queries) on Q3 alone at SF 0.1 with 64 warm actions and eight profiles per session. The unchanged H / HH pair moved −2.6% and −3.5%. P / H moved +1.0% and +1.9%. P / A moved +1.2% and −0.9%. The original magnitude did not recur. Keep the question open on dedicated cores.

| Pair | Q | Warm | MAD | Forward | Reverse | Cold | Pull | Python | CPU | Decode | Wait |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h1noise | 3 | 30.7 / 29.8 | 1.7 / 1.9 | -2.6% | -3.5% | 183.6 / 184.4 | 30.4 / 29.5 | 0.1 / 0.1 | 64.7 / 59.9 | 36.2 / 35.6 | 7.2 / 7.6 |
| h1previous | 3 | 30.6 / 31.0 | 2.1 / 2.1 | +1.0% | +1.9% | 179.3 / 180.5 | 30.3 / 30.7 | 0.1 / 0.1 | 65.3 / 63.2 | 39.1 / 37.6 | 6.2 / 7.7 |
| h1current | 3 | 32.0 / 32.0 | 1.8 / 2.1 | +1.2% | -0.9% | 178.7 / 189.7 | 31.7 / 31.7 | 0.1 / 0.1 | 62.2 / 63.1 | 37.5 / 38.8 | 8.3 / 8.3 |

MiB except pause (ms), Gen2 collections, spill runs and peak spill bytes. Worker allocation includes other threads. Driver allocation sums exclusive operator counters. RSS and tracked peaks are maxima, tree RSS is sampled across the complete matrix command. Other counters are medians across separate profiles.

| Pair | Q | Worker alloc | Driver alloc | Pause | Gen2 | Worker peak | Tracked | Queue | Runs | Peak spill B | Tree peak |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h1noise | 3 | 5.4 / 5.4 | 5.2 / 5.2 | 7.5 / 6.9 | 4.0 / 4.0 | 283.1 / 262.8 | 3.2 / 3.2 | 2.8 / 2.8 | 0.0 / 0.0 | 0.0 / 0.0 | 633 |
| h1previous | 3 | 5.4 / 5.4 | 5.2 / 5.2 | 7.1 / 6.3 | 4.0 / 4.0 | 270.4 / 265.0 | 3.2 / 3.2 | 2.8 / 2.8 | 0.0 / 0.0 | 0.0 / 0.0 | 636 |
| h1current | 3 | 5.4 / 5.4 | 5.2 / 5.2 | 6.8 / 6.9 | 5.0 / 4.0 | 276.9 / 276.1 | 3.2 / 3.2 | 2.8 / 2.8 | 0.0 / 0.0 | 0.0 / 0.0 | 634 |

## Focused results

At SF 0.1 compare A / AA and A / B over 32 warm actions and five profiles per session. Q6 and Q7 are controls. At SF 0.25 use 16 warm actions and four profiles. Each pair of matrix orders covers eight sessions per query. Each query starts its own worker and reuses it across actions. The figures below include every leg.

| Pair | Q | Warm | MAD | Forward | Reverse | Cold | Pull | Python | CPU | Decode | Wait |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h1control | 3 | 28.6 / 29.3 | 1.3 / 2.3 | +4.8% | +0.3% | 182.0 / 182.6 | 28.2 / 29.0 | 0.1 / 0.1 | 57.7 / 63.5 | 36.3 / 40.4 | 7.2 / 7.5 |
| h1control | 6 | 20.9 / 21.6 | 1.4 / 1.4 | +6.0% | +0.3% | 146.7 / 148.2 | 20.7 / 21.3 | 0.1 / 0.1 | 36.9 / 38.0 | 20.9 / 22.5 | 5.7 / 6.2 |
| h1control | 7 | 40.9 / 41.1 | 3.4 / 3.5 | +1.5% | -0.4% | 193.2 / 199.5 | 40.5 / 40.8 | 0.1 / 0.1 | 85.2 / 86.4 | 45.9 / 44.5 | 6.2 / 7.0 |
| h1control | 8 | 37.4 / 37.6 | 2.1 / 1.9 | -1.2% | +1.8% | 204.4 / 206.4 | 37.2 / 37.3 | 0.1 / 0.1 | 74.9 / 78.3 | 48.3 / 51.3 | 11.0 / 15.0 |
| h1finalcompare | 3 | 30.6 / 31.5 | 1.7 / 1.5 | +5.9% | +0.2% | 184.3 / 192.2 | 30.3 / 31.2 | 0.1 / 0.1 | 60.8 / 63.6 | 36.9 / 37.2 | 7.7 / 9.4 |
| h1finalcompare | 6 | 22.0 / 23.0 | 1.6 / 1.7 | +5.2% | +4.0% | 155.9 / 159.8 | 21.7 / 22.7 | 0.1 / 0.1 | 38.0 / 40.3 | 21.3 / 23.1 | 5.6 / 6.9 |
| h1finalcompare | 7 | 37.1 / 39.3 | 2.7 / 2.6 | +10.9% | +1.3% | 203.8 / 208.6 | 36.8 / 39.0 | 0.1 / 0.1 | 67.6 / 74.1 | 38.9 / 39.7 | 8.2 / 7.1 |
| h1finalcompare | 8 | 42.0 / 41.5 | 2.4 / 2.9 | -4.0% | +2.0% | 219.8 / 256.0 | 41.7 / 41.2 | 0.1 / 0.1 | 76.6 / 81.2 | 46.8 / 51.2 | 13.7 / 15.4 |
| h1base | 3 | 213.6 / 208.1 | 28.1 / 13.3 | +1.5% | -7.2% | 335.1 / 337.8 | 213.2 / 207.8 | 0.1 / 0.1 | 313.1 / 283.9 | 97.0 / 104.1 | 29.4 / 35.8 |
| h1base | 8 | 79.1 / 79.0 | 4.8 / 3.7 | +1.2% | -1.4% | 247.3 / 252.5 | 78.9 / 78.8 | 0.1 / 0.1 | 160.0 / 167.9 | 108.2 / 110.2 | 34.6 / 33.3 |
| h1finalscale | 3 | 204.2 / 209.5 | 15.1 / 20.7 | -4.3% | +9.3% | 356.4 / 349.1 | 203.8 / 209.1 | 0.1 / 0.1 | 300.1 / 323.5 | 97.6 / 90.8 | 32.7 / 34.4 |
| h1finalscale | 8 | 85.4 / 85.2 | 3.5 / 3.4 | -2.7% | +2.5% | 270.6 / 269.4 | 85.1 / 85.0 | 0.1 / 0.1 | 166.2 / 173.3 | 114.2 / 114.7 | 38.6 / 37.6 |

MiB except pause (ms), Gen2 collections, spill runs and peak spill bytes. Worker allocation includes other threads. Driver allocation sums exclusive operator counters. RSS and tracked peaks are maxima, tree RSS is sampled across the complete matrix command. Other counters are medians across separate profiles.

| Pair | Q | Worker alloc | Driver alloc | Pause | Gen2 | Worker peak | Tracked | Queue | Runs | Peak spill B | Tree peak |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h1control | 3 | 5.4 / 5.4 | 5.2 / 5.2 | 6.5 / 6.4 | 4.0 / 4.0 | 240.5 / 240.9 | 3.2 / 3.2 | 2.8 / 2.8 | 0.0 / 0.0 | 0.0 / 0.0 | 627 |
| h1control | 6 | 0.3 / 0.3 | 0.1 / 0.1 | 3.2 / 3.4 | 2.0 / 2.0 | 210.3 / 200.6 | 0.0 / 0.0 | 3.2 / 3.2 | 0.0 / 0.0 | 0.0 / 0.0 | 627 |
| h1control | 7 | 4.9 / 4.9 | 4.7 / 4.7 | 7.5 / 7.7 | 4.0 / 4.0 | 261.9 / 261.1 | 2.2 / 2.2 | 3.2 / 3.2 | 0.0 / 0.0 | 0.0 / 0.0 | 627 |
| h1control | 8 | 6.6 / 6.6 | 6.3 / 6.3 | 7.6 / 8.2 | 4.0 / 4.0 | 262.8 / 256.7 | 3.3 / 3.3 | 1.8 / 1.8 | 0.0 / 0.0 | 0.0 / 0.0 | 627 |
| h1finalcompare | 3 | 5.4 / 4.1 | 5.2 / 3.9 | 7.4 / 6.8 | 4.0 / 4.5 | 263.0 / 250.2 | 3.2 / 3.2 | 2.8 / 2.8 | 0.0 / 0.0 | 0.0 / 0.0 | 624 |
| h1finalcompare | 6 | 0.3 / 0.3 | 0.1 / 0.1 | 3.3 / 3.8 | 2.0 / 3.0 | 218.0 / 217.3 | 0.0 / 0.0 | 3.2 / 3.2 | 0.0 / 0.0 | 0.0 / 0.0 | 624 |
| h1finalcompare | 7 | 4.9 / 4.9 | 4.7 / 4.7 | 6.8 / 7.6 | 4.0 / 5.0 | 242.1 / 269.0 | 2.2 / 2.2 | 3.2 / 3.2 | 0.0 / 0.0 | 0.0 / 0.0 | 624 |
| h1finalcompare | 8 | 6.6 / 5.9 | 6.3 / 5.6 | 7.8 / 8.1 | 5.0 / 4.0 | 260.1 / 258.2 | 3.3 / 3.3 | 1.8 / 1.8 | 0.0 / 0.0 | 0.0 / 0.0 | 624 |
| h1base | 3 | 38.8 / 38.8 | 38.2 / 38.2 | 33.5 / 35.7 | 6.5 / 8.0 | 288.4 / 312.6 | 10.7 / 10.7 | 1.4 / 1.4 | 16.0 / 16.0 | 1344672.0 / 1344672.0 | 768 |
| h1base | 8 | 11.5 / 11.5 | 10.9 / 10.9 | 16.4 / 16.6 | 11.0 / 11.0 | 279.8 / 291.2 | 6.3 / 6.3 | 1.8 / 1.8 | 0.0 / 0.0 | 0.0 / 0.0 | 768 |
| h1finalscale | 3 | 38.8 / 35.5 | 38.2 / 34.9 | 38.4 / 38.6 | 7.0 / 8.5 | 299.0 / 302.0 | 10.7 / 10.7 | 1.4 / 1.4 | 16.0 / 16.0 | 1344672.0 / 1344672.0 | 770 |
| h1finalscale | 8 | 11.5 / 9.8 | 10.9 / 9.1 | 17.3 / 17.9 | 11.0 / 10.5 | 290.0 / 296.2 | 6.3 / 6.3 | 1.8 / 1.8 | 0.0 / 0.0 | 0.0 / 0.0 | 770 |

The first SF 0.1 check put Q3, Q6 and Q7 behind in both orders. Q8 and both larger comparisons changed direction. Q8 cold time at SF 0.1 rose from 220 to 256 ms. At SF 0.25, Q3 join time and CPU rose despite fewer order copies. The [repeats](#regression-checks) used the same cores and session lengths. No general latency improvement follows from the allocation savings.

### Where the allocation changed

The orders scan reports the rows delivered to its consumer after the date predicate and any early rejection. Its allocation is specific to the driving thread. Join and aggregate columns give exclusive operator time. Totals for the chain count each logical input once, including rows subject to an exact recheck. Spill filters have separate counters.

| SF | Q | Orders rows | Orders alloc MiB | Orders ms | Join ms | Aggregate ms | Joined rows | Decoder calls |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 | 3 | 72,678 / 15,224 | 1.749 / 0.434 | 4.14 / 4.00 | 6.26 / 6.10 | 7.02 / 6.85 | 3321 | 120 |
| 0.1 | 8 | 45,624 / 8,922 | 0.931 / 0.231 | 3.07 / 3.60 | 9.32 / 9.28 | 2.14 / 2.31 | 282 | 132 |
| 0.25 | 3 | 181,709 / 37,160 | 4.317 / 1.009 | 13.61 / 12.44 | 114.88 / 141.45 | 14.33 / 15.89 | 7816 | 295 |
| 0.25 | 8 | 114,370 / 22,731 | 2.301 / 0.553 | 8.46 / 9.05 | 21.08 / 21.71 | 3.96 / 4.85 | 686 | 312 |

| SF | Q | Chain tested | Chain rejected | Bloom tested | Bloom rejected | Runs | Written B | Peak spill B | Tracked peak B |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 | 3 | 397,000 | 378,455 | 0 | 0 | 0 | 0 | 0 | 3,376,916 / 3,376,916 |
| 0.1 | 8 | 662,221 | 613,612 | 0 | 0 | 0 | 0 | 0 | 3,506,066 / 3,506,066 |
| 0.25 | 3 | 181,709 | 144,549 | 810,212 | 799,354 | 16 | 1,344,672 | 1,344,672 | 11,186,770 / 11,186,770 |
| 0.25 | 8 | 1,664,830 | 1,620,554 | 0 | 0 | 0 | 0 | 0 | 6,637,440 / 6,637,440 |

| SF | Q | Worker alloc MiB | Gen0 | Gen1 | Gen2 | Pause ms | LOH change MiB | JIT methods | JIT ms |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 | 3 | 5.433 / 4.119 | 4.0 / 4.5 | 4.0 / 4.5 | 4.0 / 4.5 | 7.44 / 6.80 | 0.00 / 0.00 | 0.0 / 0.0 | 0.00 / 0.00 |
| 0.1 | 8 | 6.582 / 5.884 | 5.0 / 4.0 | 5.0 / 4.0 | 5.0 / 4.0 | 7.83 / 8.10 | 0.00 / 0.00 | 0.0 / 0.0 | 0.00 / 0.00 |
| 0.25 | 3 | 38.766 / 35.465 | 10.0 / 11.5 | 9.0 / 10.0 | 7.0 / 8.5 | 38.41 / 38.63 | 0.00 / 0.00 | 23.0 / 13.0 | 29.19 / 18.37 |
| 0.25 | 8 | 11.513 / 9.766 | 11.0 / 10.5 | 11.0 / 10.5 | 11.0 / 10.5 | 17.29 / 17.89 | 0.00 / 0.00 | 0.0 / 0.0 | 0.00 / 0.00 |

In an initial Q8 diagnostic after ten warm actions, four profiles gave a 6.12 MiB median, saving only 0.47 MiB relative to the earlier baseline. Three profiles showed a 131,128-byte large-object heap increase. The paired studies above and the repeat both saved about 0.70 MiB. Use repeated profiles for allocation checks.

### Ownership and hit rates

A prototype that always sliced contiguous survivors increased tracked peaks at SF 0.1 by 31,616 bytes on Q3 and 25,536 on Q8. Passing the whole gathered batch through on complete matches saved only half of that increase. Forcing copies of all views restored the peaks but increased allocation on full matching batches from 2.50 to 3.25 MiB. B detaches short views on the recheck and lets full batches keep their existing slice. A short final batch can still pay for a copy.

Use 32,768 generated purchases in four 8,192-row Parquet groups. For row `i` from 0 to 32,767, set `id=i`, `weight=i*11` and `account=8*(i%512)+int((i*37)%100>=hit)`. Use Int64 columns. The fact table contains every seventh ID starting at zero. Give the 512 accounts `8*j` a fee of `j` and duplicate account 8 with fee 512. Compare all sorted `(id, weight, fee)` triples against the formula on every materialization.

```sql
SELECT id, weight, fee
FROM f
JOIN (SELECT id, account, weight FROM purchases WHERE day < DATE '1970-01-01') AS p USING (id)
JOIN accounts USING (account)
```

Use one CPU, one Parquet reader, `reorder_joins=False`, `join_strategy="build_right"`, `reuse_worker=True` and the same batch, state and memory limits. Time `sql(...).toArrow()` with one initial call, 16 warm and four separate profiles. Use a new session per hit rate and alternate the two installations and hit-rate order as above. Hit labels describe the generator threshold. There is no same-wheel timing control for this microbenchmark.

With Date32 day zero at each fourth row starting at zero and −1 elsewhere, 24,576 scattered positions qualify.

| Hit % | Rows | Warm | MAD | Forward | Reverse | CPU | Alloc MiB | Tracked MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | 0 | 3.41 / 3.18 | 0.33 / 0.25 | -7.0% | -6.1% | 2.90 / 2.90 | 0.70 / 0.14 | 0.08 / 0.08 |
| 20 | 705 | 4.38 / 4.30 | 0.43 / 0.40 | +3.1% | -6.5% | 3.84 / 3.85 | 1.36 / 0.79 | 1.30 / 1.30 |
| 80 | 2818 | 6.24 / 6.00 | 0.64 / 0.54 | -2.0% | -5.8% | 6.04 / 6.12 | 3.32 / 2.76 | 4.77 / 4.77 |
| 100 | 3520 | 6.31 / 6.46 | 0.58 / 0.80 | +8.0% | -3.5% | 6.40 / 6.20 | 2.91 / 2.91 | 5.85 / 5.85 |

With every day −1 the predicate leaves each batch intact.

| Hit % | Rows | Warm | MAD | Forward | Reverse | CPU | Alloc MiB | Tracked MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | 0 | 3.27 / 3.33 | 0.29 / 0.31 | +1.3% | +1.9% | 3.00 / 2.99 | 0.14 / 0.14 | 0.08 / 0.08 |
| 20 | 940 | 4.54 / 4.38 | 0.37 / 0.29 | -4.0% | -2.9% | 4.02 / 3.90 | 0.85 / 0.85 | 1.67 / 1.67 |
| 80 | 3755 | 6.64 / 6.50 | 0.60 / 0.75 | -3.9% | -0.4% | 6.60 / 6.33 | 2.96 / 2.96 | 6.21 / 6.21 |
| 100 | 4691 | 6.95 / 6.85 | 0.49 / 0.65 | -3.9% | +1.0% | 6.10 / 5.64 | 2.50 / 2.50 | 7.98 / 7.98 |

B saved about 0.56 MiB on the first three scattered workloads. The scattered all-hit case showed no allocation saving and a split timing result. Contiguous batches showed no allocation change at this precision. Check the physical plan when reproducing these tests. Qualifying the output as `f.id AS id` in an exploratory run used a different SQL projection path and did not exercise this filter.

## All 22 queries

At SF 0.1, run three warm actions and one separate profile per session in each mode. Both matrix orders use the full driver order. Sums add the query-level means. These short runs screen for regressions.
| Mode | Warm ms | Cold ms | CPU ms | Worker alloc MiB | Max worker RSS MiB | Max tracked MiB | Max queue MiB | Max live spill MiB | Sampled tree peak MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Serial | 956.51 / 971.75 | 4,435 / 4,485 | 958 / 965 | 188.88 / 186.59 | 166 / 160 | 58.46 / 58.46 | 0 / 0 | 0 / 0 | 632 |
| Bounded | 1,219.09 / 1,238.03 | 4,536 / 4,631 | 1,973 / 1,888 | 161.49 / 159.14 | 233 / 231 | 8.45 / 8.45 | 3.25 / 3.25 | 4.93 / 4.93 | 641 |

Warm sums rose 1.6% in both modes. Q15 accounted for 9.1 ms of the 15.2 ms serial increase and 12.4 ms of the 18.9 ms bounded increase. One candidate session had three serial calls of 56, 205 and 25 ms. A bounded session had 70, 26 and 66 ms. Q15 recorded zero chain filter rows. Q3, Q5 and Q8 showed changes in scan output. Q5 narrowed 22,958 orders to 4,707 in both modes.

### Serial

| Q | Warm | MAD | Forward | Reverse | Cold | CPU | Worker alloc MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 64.71 / 64.91 | 0.56 / 0.36 | +2.5% | -1.9% | 197.80 / 202.03 | 65.79 / 66.49 | 0.46 / 0.46 |
| 2 | 19.21 / 18.52 | 1.02 / 0.49 | -0.0% | -7.1% | 183.04 / 180.41 | 19.37 / 20.68 | 6.09 / 6.09 |
| 3 | 39.47 / 40.03 | 0.94 / 0.90 | +3.2% | -0.4% | 211.40 / 215.14 | 41.02 / 40.99 | 16.46 / 15.15 |
| 4 | 26.44 / 25.87 | 0.51 / 0.23 | -2.9% | -1.5% | 181.53 / 182.68 | 27.48 / 27.31 | 7.35 / 7.35 |
| 5 | 39.88 / 40.17 | 0.21 / 1.26 | +4.6% | -2.9% | 203.53 / 200.69 | 41.12 / 39.05 | 3.86 / 3.58 |
| 6 | 27.64 / 27.18 | 0.51 / 0.42 | -1.0% | -2.3% | 158.13 / 155.05 | 28.36 / 29.16 | 0.24 / 0.24 |
| 7 | 45.17 / 46.36 | 0.62 / 1.67 | +6.8% | -1.5% | 223.16 / 223.58 | 46.90 / 46.47 | 12.71 / 12.71 |
| 8 | 57.04 / 56.47 | 0.66 / 1.59 | +3.1% | -4.9% | 227.27 / 223.80 | 56.31 / 56.93 | 6.09 / 5.39 |
| 9 | 68.83 / 68.41 | 1.72 / 2.21 | +4.3% | -5.3% | 239.35 / 246.61 | 69.57 / 70.67 | 7.61 / 7.61 |
| 10 | 60.86 / 60.58 | 0.60 / 1.36 | +4.5% | -5.2% | 236.54 / 238.33 | 61.73 / 59.25 | 12.89 / 12.89 |
| 11 | 26.98 / 31.27 | 1.58 / 3.14 | +13.3% | +18.4% | 187.14 / 194.94 | 22.04 / 25.99 | 3.70 / 3.70 |
| 12 | 46.75 / 51.52 | 1.24 / 1.59 | +4.9% | +15.5% | 206.06 / 234.53 | 46.02 / 46.97 | 1.84 / 1.84 |
| 13 | 46.40 / 46.96 | 0.52 / 0.81 | +2.0% | +0.5% | 143.68 / 144.65 | 45.99 / 44.21 | 8.75 / 8.75 |
| 14 | 34.86 / 35.68 | 1.44 / 1.21 | +4.1% | +0.6% | 193.15 / 189.63 | 33.57 / 34.19 | 2.10 / 2.10 |
| 15 | 23.15 / 32.25 | 0.44 / 7.97 | +73.6% | +4.2% | 171.74 / 177.60 | 24.87 / 25.70 | 2.80 / 2.80 |
| 16 | 13.70 / 13.72 | 1.43 / 1.63 | +2.1% | -1.9% | 200.31 / 177.75 | 12.22 / 12.21 | 2.89 / 2.89 |
| 17 | 57.58 / 56.44 | 0.99 / 0.87 | -2.4% | -1.6% | 221.68 / 211.24 | 60.08 / 60.03 | 18.78 / 18.78 |
| 18 | 45.96 / 46.20 | 1.09 / 1.47 | +4.7% | -3.4% | 210.35 / 221.61 | 49.65 / 46.80 | 22.95 / 22.95 |
| 19 | 67.24 / 64.45 | 1.11 / 0.69 | -6.3% | -1.8% | 207.17 / 214.18 | 64.00 / 65.83 | 2.53 / 2.53 |
| 20 | 44.04 / 43.75 | 1.21 / 1.05 | +6.0% | -7.0% | 199.21 / 206.72 | 44.57 / 44.82 | 12.18 / 12.18 |
| 21 | 66.91 / 67.48 | 1.53 / 1.95 | +1.8% | -0.1% | 253.93 / 261.65 | 63.82 / 66.75 | 29.82 / 29.83 |
| 22 | 33.68 / 33.55 | 0.87 / 0.47 | -2.3% | +1.6% | 178.99 / 181.93 | 33.77 / 34.70 | 6.80 / 6.80 |

### Bounded

| Q | Warm | MAD | Forward | Reverse | Cold | CPU | Worker alloc MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 45.07 / 44.75 | 2.28 / 2.75 | -7.2% | +5.9% | 183.30 / 177.31 | 103.07 / 93.80 | 0.58 / 0.54 |
| 2 | 58.28 / 59.98 | 5.87 / 5.66 | +11.2% | -4.5% | 218.76 / 229.63 | 70.92 / 72.39 | 15.30 / 15.31 |
| 3 | 31.43 / 29.64 | 0.93 / 1.37 | -4.5% | -6.9% | 190.70 / 194.38 | 56.78 / 53.32 | 5.44 / 4.12 |
| 4 | 25.88 / 26.05 | 1.47 / 1.40 | +0.2% | +1.1% | 188.18 / 183.38 | 47.67 / 41.70 | 1.06 / 1.06 |
| 5 | 41.93 / 41.97 | 4.56 / 3.82 | -8.3% | +9.2% | 199.27 / 201.39 | 76.19 / 79.99 | 6.71 / 6.43 |
| 6 | 22.14 / 23.32 | 0.88 / 1.50 | +10.8% | -0.3% | 157.43 / 164.18 | 40.11 / 40.57 | 0.29 / 0.29 |
| 7 | 37.59 / 43.68 | 1.21 / 4.67 | +20.8% | +11.4% | 205.16 / 221.49 | 64.83 / 66.86 | 5.02 / 4.90 |
| 8 | 41.38 / 38.96 | 1.42 / 0.46 | -12.8% | +2.4% | 222.60 / 243.42 | 74.35 / 71.28 | 6.59 / 5.89 |
| 9 | 129.16 / 114.28 | 6.41 / 8.68 | -19.1% | -1.7% | 257.97 / 261.86 | 195.33 / 172.49 | 15.47 / 15.47 |
| 10 | 70.95 / 83.89 | 2.28 / 11.58 | +11.4% | +25.4% | 243.48 / 237.06 | 130.58 / 127.86 | 11.50 / 11.36 |
| 11 | 49.02 / 50.53 | 3.34 / 4.44 | -10.0% | +17.4% | 195.91 / 187.19 | 53.53 / 44.17 | 4.19 / 4.19 |
| 12 | 43.34 / 44.33 | 3.47 / 2.42 | -8.5% | +15.6% | 201.51 / 210.45 | 73.29 / 76.20 | 1.31 / 1.21 |
| 13 | 77.22 / 81.78 | 5.08 / 11.58 | -6.9% | +18.2% | 177.87 / 182.45 | 118.63 / 114.01 | 26.28 / 26.25 |
| 14 | 52.45 / 44.11 | 9.77 / 4.02 | -15.3% | -16.6% | 192.13 / 201.32 | 37.39 / 41.27 | 3.98 / 3.98 |
| 15 | 20.76 / 33.13 | 1.71 / 1.56 | +105.8% | +12.1% | 170.42 / 184.28 | 37.76 / 37.18 | 3.28 / 3.31 |
| 16 | 50.84 / 53.36 | 1.51 / 1.54 | +7.8% | +2.0% | 211.51 / 225.96 | 64.76 / 78.34 | 8.23 / 8.30 |
| 17 | 47.29 / 55.10 | 3.35 / 5.63 | +28.4% | +2.4% | 188.93 / 198.84 | 86.71 / 91.37 | 2.39 / 2.39 |
| 18 | 131.22 / 128.90 | 21.05 / 8.22 | -14.3% | +11.5% | 249.14 / 251.62 | 248.09 / 168.68 | 6.38 / 6.38 |
| 19 | 53.10 / 59.29 | 2.34 / 1.79 | +7.3% | +16.1% | 198.70 / 203.88 | 104.98 / 117.86 | 2.67 / 2.59 |
| 20 | 43.36 / 40.47 | 3.01 / 2.17 | -8.0% | -5.3% | 206.58 / 205.90 | 68.15 / 70.24 | 9.12 / 9.12 |
| 21 | 99.35 / 103.61 | 5.49 / 5.18 | +8.5% | +0.2% | 277.86 / 283.83 | 176.81 / 175.87 | 18.67 / 18.96 |
| 22 | 47.35 / 36.88 | 4.84 / 1.89 | -2.8% | -36.7% | 199.07 / 181.01 | 43.33 / 53.03 | 7.05 / 7.08 |

## Regression checks
Repeat the focused comparisons with new unchanged-wheel controls. On Q3, warm times changed direction at SF 0.1. At SF 0.25 both orders improved within the variation of the unchanged wheel, and the earlier increase in join self time reversed to 106.7 / 86.1 ms. On Q8 the allocation savings repeated at both sizes. Cold Q8 at SF 0.1 still rose by 7 ms on the repeat. The bounded Q7 slowdown reversed. Q6 was slower again in both orders in the group, so also run it alone with 64 warm actions and eight profiles per session. Its isolated movement of +0.0% and +1.1% was inside the control variation.

| Pair | Q | Warm | MAD | Forward | Reverse | Cold | Pull | Python | CPU | Decode | Wait |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h1repeatnoise | 3 | 30.1 / 28.6 | 1.6 / 2.0 | -8.6% | -1.4% | 183.5 / 190.8 | 29.8 / 28.3 | 0.1 / 0.1 | 58.6 / 59.4 | 35.7 / 38.2 | 8.1 / 7.4 |
| h1repeatnoise | 6 | 22.1 / 21.6 | 1.2 / 1.0 | -1.3% | -3.0% | 158.9 / 156.9 | 21.8 / 21.3 | 0.1 / 0.1 | 37.2 / 36.9 | 21.2 / 21.3 | 6.3 / 4.8 |
| h1repeatnoise | 7 | 41.8 / 39.0 | 2.9 / 2.9 | -1.3% | -11.5% | 201.6 / 203.2 | 41.5 / 38.7 | 0.1 / 0.1 | 83.7 / 82.4 | 47.1 / 40.0 | 5.4 / 6.4 |
| h1repeatnoise | 8 | 39.0 / 39.5 | 2.2 / 1.6 | +1.6% | +0.5% | 210.1 / 216.6 | 38.8 / 39.2 | 0.1 / 0.1 | 74.6 / 73.9 | 50.1 / 48.4 | 15.0 / 11.8 |
| h1repeat | 3 | 30.0 / 29.6 | 2.3 / 1.9 | -5.1% | +2.7% | 188.0 / 187.1 | 29.7 / 29.3 | 0.1 / 0.1 | 61.0 / 58.4 | 37.2 / 35.1 | 7.0 / 8.2 |
| h1repeat | 6 | 21.3 / 21.9 | 1.2 / 1.6 | +2.6% | +3.5% | 156.5 / 161.4 | 21.0 / 21.6 | 0.1 / 0.1 | 36.9 / 37.4 | 21.4 / 20.4 | 6.8 / 5.2 |
| h1repeat | 7 | 39.7 / 36.9 | 4.1 / 2.4 | -4.8% | -9.0% | 210.7 / 204.2 | 39.4 / 36.6 | 0.1 / 0.1 | 86.4 / 77.4 | 45.8 / 41.0 | 5.6 / 5.4 |
| h1repeat | 8 | 40.8 / 40.6 | 2.1 / 1.8 | +0.7% | -1.6% | 215.3 / 222.3 | 40.5 / 40.3 | 0.1 / 0.1 | 77.0 / 78.7 | 50.6 / 49.8 | 14.7 / 13.3 |
| h1scalenoise | 3 | 165.8 / 200.8 | 10.7 / 23.5 | +8.4% | +34.6% | 344.6 / 344.6 | 165.5 / 200.5 | 0.1 / 0.1 | 249.0 / 344.9 | 96.0 / 102.3 | 30.2 / 36.2 |
| h1scalenoise | 8 | 85.9 / 85.0 | 4.5 / 3.7 | +0.7% | -2.7% | 270.5 / 268.8 | 85.6 / 84.7 | 0.1 / 0.1 | 169.9 / 167.3 | 115.4 / 110.9 | 33.5 / 35.8 |
| h1scalerepeat | 3 | 202.7 / 194.7 | 17.1 / 21.9 | -5.4% | -2.4% | 342.7 / 337.2 | 202.3 / 194.3 | 0.1 / 0.1 | 300.7 / 264.5 | 101.5 / 101.3 | 33.6 / 30.2 |
| h1scalerepeat | 8 | 81.5 / 81.6 | 3.1 / 3.0 | -3.6% | +3.9% | 247.9 / 254.4 | 81.2 / 81.3 | 0.1 / 0.1 | 166.6 / 167.5 | 112.3 / 110.8 | 38.4 / 34.1 |
| h1sixnoise | 6 | 21.3 / 21.5 | 1.3 / 1.4 | -1.3% | +3.5% | 154.3 / 152.5 | 21.0 / 21.2 | 0.1 / 0.1 | 37.4 / 41.7 | 21.9 / 23.1 | 6.9 / 4.5 |
| h1six | 6 | 21.2 / 21.3 | 1.3 / 1.5 | +0.0% | +1.1% | 153.0 / 153.8 | 20.9 / 21.1 | 0.1 / 0.1 | 41.1 / 38.5 | 21.8 / 22.3 | 5.2 / 4.6 |
| h1tennoise | 10 | 105.6 / 91.8 | 8.1 / 10.1 | -26.6% | +3.3% | 230.0 / 236.7 | 105.2 / 91.3 | 0.2 / 0.2 | 178.4 / 167.2 | 85.3 / 75.7 | 5.3 / 4.5 |
| h1ten | 10 | 118.9 / 108.3 | 16.4 / 18.3 | -19.4% | -0.2% | 232.1 / 224.7 | 118.5 / 107.9 | 0.2 / 0.2 | 167.6 / 170.1 | 79.9 / 79.1 | 4.7 / 4.5 |

MiB except pause (ms), Gen2 collections, spill runs and peak spill bytes. Worker allocation includes other threads. Driver allocation sums exclusive operator counters. RSS and tracked peaks are maxima, tree RSS is sampled across the complete matrix command. Other counters are medians across separate profiles.

| Pair | Q | Worker alloc | Driver alloc | Pause | Gen2 | Worker peak | Tracked | Queue | Runs | Peak spill B | Tree peak |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h1repeatnoise | 3 | 5.4 / 5.4 | 5.2 / 5.2 | 7.2 / 6.8 | 4.0 / 4.0 | 250.6 / 252.7 | 3.2 / 3.2 | 2.8 / 2.8 | 0.0 / 0.0 | 0.0 / 0.0 | 624 |
| h1repeatnoise | 6 | 0.3 / 0.3 | 0.1 / 0.1 | 3.5 / 3.6 | 3.0 / 3.0 | 213.0 / 207.5 | 0.0 / 0.0 | 3.2 / 3.2 | 0.0 / 0.0 | 0.0 / 0.0 | 624 |
| h1repeatnoise | 7 | 4.9 / 4.9 | 4.7 / 4.7 | 7.9 / 8.0 | 4.0 / 4.0 | 254.7 / 254.4 | 2.2 / 2.2 | 3.2 / 3.2 | 0.0 / 0.0 | 0.0 / 0.0 | 624 |
| h1repeatnoise | 8 | 6.6 / 6.6 | 6.3 / 6.3 | 8.1 / 7.1 | 4.0 / 4.0 | 252.1 / 272.0 | 3.3 / 3.3 | 1.8 / 1.8 | 0.0 / 0.0 | 0.0 / 0.0 | 624 |
| h1repeat | 3 | 5.4 / 4.1 | 5.2 / 3.9 | 6.3 / 6.5 | 3.5 / 4.0 | 236.2 / 245.7 | 3.2 / 3.2 | 2.8 / 2.8 | 0.0 / 0.0 | 0.0 / 0.0 | 620 |
| h1repeat | 6 | 0.3 / 0.3 | 0.1 / 0.1 | 3.3 / 3.4 | 2.0 / 3.0 | 215.5 / 212.3 | 0.0 / 0.0 | 3.2 / 3.2 | 0.0 / 0.0 | 0.0 / 0.0 | 620 |
| h1repeat | 7 | 4.9 / 4.9 | 4.7 / 4.7 | 8.6 / 8.5 | 4.0 / 4.0 | 273.5 / 266.3 | 2.2 / 2.2 | 3.2 / 3.2 | 0.0 / 0.0 | 0.0 / 0.0 | 620 |
| h1repeat | 8 | 6.6 / 5.9 | 6.3 / 5.6 | 8.2 / 7.1 | 4.0 / 4.0 | 263.7 / 261.1 | 3.3 / 3.3 | 1.8 / 1.8 | 0.0 / 0.0 | 0.0 / 0.0 | 620 |
| h1scalenoise | 3 | 38.8 / 38.8 | 38.2 / 38.2 | 38.2 / 37.8 | 8.5 / 7.0 | 302.5 / 295.4 | 10.7 / 10.7 | 1.4 / 1.4 | 16.0 / 16.0 | 1344672.0 / 1344672.0 | 769 |
| h1scalenoise | 8 | 11.5 / 11.5 | 10.9 / 10.9 | 17.1 / 17.9 | 10.0 / 12.0 | 303.4 / 296.6 | 6.3 / 6.3 | 1.8 / 1.8 | 0.0 / 0.0 | 0.0 / 0.0 | 769 |
| h1scalerepeat | 3 | 38.8 / 35.5 | 38.2 / 34.9 | 36.1 / 32.1 | 6.0 / 8.0 | 308.9 / 298.1 | 10.7 / 10.7 | 1.4 / 1.4 | 16.0 / 16.0 | 1344672.0 / 1344672.0 | 770 |
| h1scalerepeat | 8 | 11.5 / 9.8 | 10.9 / 9.1 | 16.9 / 17.1 | 10.5 / 11.0 | 295.3 / 280.6 | 6.3 / 6.3 | 1.8 / 1.8 | 0.0 / 0.0 | 0.0 / 0.0 | 770 |
| h1sixnoise | 6 | 0.3 / 0.3 | 0.1 / 0.1 | 3.6 / 3.5 | 3.0 / 3.0 | 231.6 / 243.7 | 0.0 / 0.0 | 3.2 / 3.2 | 0.0 / 0.0 | 0.0 / 0.0 | 632 |
| h1six | 6 | 0.3 / 0.3 | 0.1 / 0.1 | 3.5 / 3.7 | 3.0 / 3.0 | 222.5 / 229.6 | 0.0 / 0.0 | 3.2 / 3.2 | 0.0 / 0.0 | 0.0 / 0.0 | 610 |
| h1tennoise | 10 | 11.2 / 11.2 | 11.0 / 11.0 | 17.8 / 15.0 | 7.0 / 6.0 | 296.6 / 286.6 | 8.5 / 8.5 | 1.4 / 1.4 | 0.0 / 0.0 | 0.0 / 0.0 | 631 |
| h1ten | 10 | 11.2 / 11.2 | 11.0 / 11.0 | 15.6 / 15.2 | 6.5 / 6.5 | 296.0 / 297.8 | 8.5 / 8.5 | 1.4 / 1.4 | 0.0 / 0.0 | 0.0 / 0.0 | 623 |

Together the repeats cover all queries that slowed in both orders of the short suites, plus Q3 and Q8 in serial, Q5, Q10 and selected spill and startup controls. Use 16 warm actions and three profiles in serial and 12 warm actions and three profiles in bounded mode. Control compares A / AA. Change compares A / B. F and R give the two orderings.

| Mode | Q | Control F | Control R | Change F | Change R | Warm | MAD | Cold | CPU | Worker alloc MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Serial | 3 | +3.4% | +0.6% | +0.1% | -1.3% | 36.90 / 36.68 | 0.46 / 0.59 | 198.65 / 203.92 | 39.36 / 38.93 | 16.46 / 15.15 |
| Serial | 5 | -1.0% | +3.8% | -0.9% | +0.5% | 35.79 / 35.72 | 0.55 / 0.53 | 192.26 / 192.61 | 38.52 / 37.64 | 3.86 / 3.58 |
| Serial | 8 | -2.1% | +3.2% | -0.3% | -1.6% | 52.56 / 52.06 | 0.68 / 0.44 | 216.99 / 210.94 | 54.23 / 54.03 | 6.08 / 5.38 |
| Serial | 10 | -8.1% | -3.3% | +0.6% | +0.3% | 56.00 / 56.25 | 0.64 / 0.67 | 230.49 / 225.50 | 58.66 / 59.02 | 12.89 / 12.89 |
| Serial | 11 | -1.8% | -0.7% | -0.1% | -0.8% | 23.73 / 23.63 | 0.81 / 0.69 | 179.41 / 174.73 | 21.32 / 21.51 | 3.70 / 3.70 |
| Serial | 12 | -3.1% | -2.3% | +0.7% | -0.6% | 43.10 / 43.13 | 0.93 / 0.92 | 199.87 / 194.60 | 43.54 / 43.08 | 1.84 / 1.84 |
| Serial | 13 | -2.0% | -2.3% | -1.9% | -0.2% | 42.89 / 42.43 | 1.29 / 1.01 | 139.35 / 140.15 | 44.58 / 44.10 | 8.75 / 8.75 |
| Serial | 14 | -2.4% | -1.9% | -1.3% | +1.7% | 32.11 / 32.16 | 0.57 / 0.78 | 183.93 / 188.83 | 33.64 / 33.61 | 2.10 / 2.10 |
| Serial | 15 | -6.2% | -0.8% | -3.7% | +1.9% | 22.31 / 22.11 | 0.57 / 0.55 | 171.27 / 165.86 | 23.85 / 23.81 | 2.80 / 2.80 |
| Bounded | 4 | -3.6% | -6.5% | -19.3% | -15.3% | 26.25 / 21.69 | 3.12 / 1.95 | 184.75 / 180.69 | 53.64 / 42.39 | 1.06 / 1.06 |
| Bounded | 5 | +3.9% | +23.5% | -8.9% | +14.6% | 42.49 / 43.23 | 3.72 / 4.04 | 196.19 / 195.55 | 107.62 / 87.38 | 6.71 / 6.43 |
| Bounded | 10 | +13.1% | -8.9% | +17.0% | +25.9% | 99.64 / 121.40 | 12.92 / 14.77 | 235.10 / 236.27 | 197.60 / 169.44 | 11.23 / 11.22 |
| Bounded | 15 | +1.1% | -6.0% | +3.0% | -3.5% | 19.04 / 18.99 | 1.53 / 1.12 | 158.96 / 160.01 | 35.15 / 36.84 | 3.28 / 3.28 |
| Bounded | 16 | -10.1% | +7.7% | -16.7% | +7.5% | 73.97 / 69.92 | 11.01 / 11.74 | 200.21 / 198.38 | 91.81 / 90.07 | 8.15 / 8.15 |
| Bounded | 17 | +4.2% | +5.9% | +14.5% | -22.6% | 51.20 / 48.30 | 5.10 / 4.26 | 186.28 / 189.20 | 106.99 / 91.74 | 2.39 / 2.38 |
| Bounded | 19 | +6.8% | -4.3% | +3.3% | -10.5% | 58.14 / 55.89 | 5.02 / 3.83 | 199.96 / 193.46 | 118.49 / 115.99 | 2.59 / 2.59 |
| Bounded | 21 | -1.2% | -4.6% | -0.6% | -8.0% | 110.29 / 105.48 | 6.51 / 6.14 | 278.52 / 278.54 | 190.70 / 192.89 | 18.68 / 18.67 |

Q15 returned to 22.3 / 22.1 ms in serial and 19.0 / 19.0 ms in bounded mode. The large short-run losses did not recur. Bounded Q10 still rose by 17.0% and 25.9% against controls of +13.1% and −8.9%. Median profile CPU fell from 198 to 169 ms. The scan rows matched, and both builds recorded 168,978 chain filter rows, 136,862 rejections and zero spill runs.

Run Q10 alone on the same four CPUs for 16 warm calls and four profiles per session. The same wheel moved −26.6% and +3.3%. A / B moved −19.4% and −0.2%, with 118.9 / 108.3 ms warm time. The loss in the multi-query runs warrants a dedicated-host recheck. The isolated run gives no evidence of a repeatable gain.

## Verification and reproduction

All 32 focused filter tests and 4,431 Release .NET tests passed, including both integer widths, null keys, repeated keys, date boundaries, aliases, cached slices, page reuse and the disabled-filter paths. The installed wheel passed the native Iceberg import check and all 2,784 Python tests. Each matrix leg verified the full reference answer. Input hashes, output schema and row counts matched between revisions. Every profile ended with zero current tracked, queued and spill bytes. No hosted benchmark or production table was used.

Run generated data checks with loopback-only networking and the resource supervisor at 250 ms intervals. Keep builds, installs, inputs, reports and spill on private executable tmpfs. The supervisor observed at least 98.5 GiB effective RAM, 57.2 GiB free tmpfs and 83.5 GiB free on the checkout volume from the start of the window through this checkpoint. Host swap-out count stayed unchanged. No supervisor stopped a test.

Use [the RAM-backed setup and study function](overnight-reader-widths.md#reproduce) and [the sweep function](early-spill-selection.md#verification-and-reproduction) with fresh result paths. Set P, H, HH, A, AA and B to the installed interpreters identified above. Map the CPU sets to available physical cores.

```bash
cpus=(16 17 18 19)
study h1noise "$H" "$HH" .1 64 8 3 3
study h1previous "$P" "$H" .1 64 8 3 3
study h1current "$P" "$A" .1 64 8 3 3
study h1control "$A" "$AA" .1 32 5 3,6,7,8 8,7,6,3
study h1finalcompare "$A" "$B" .1 32 5 3,6,7,8 8,7,6,3
cpus=(24 25 26 27)
study h1base "$A" "$AA" .25 16 4 3,8 8,3
study h1finalscale "$A" "$B" .25 16 4 3,8 8,3
cpus=(28)
sweep h1finalserial serial "$A" "$B" 3 1 all all
cpus=(20 21 22 23)
sweep h1finalbounded bounded "$A" "$B" 3 1 all all
study h1tennoise "$A" "$AA" .1 16 4 10 10
study h1ten "$A" "$B" .1 16 4 10 10
cpus=(16 17 18 19)
study h1repeatnoise "$A" "$AA" .1 32 5 3,6,7,8 8,7,6,3
study h1repeat "$A" "$B" .1 32 5 3,6,7,8 8,7,6,3
study h1sixnoise "$A" "$AA" .1 64 8 6 6
study h1six "$A" "$B" .1 64 8 6 6
cpus=(24 25 26 27)
study h1scalenoise "$A" "$AA" .25 16 4 3,8 8,3
study h1scalerepeat "$A" "$B" .25 16 4 3,8 8,3
cpus=(28)
sweep h1sctrl serial "$A" "$AA" 16 3 3,5,8,10,11,12,13,14,15 15,14,13,12,11,10,8,5,3
sweep h1scheck serial "$A" "$B" 16 3 3,5,8,10,11,12,13,14,15 15,14,13,12,11,10,8,5,3
cpus=(20 21 22 23)
sweep h1bctrl bounded "$A" "$AA" 12 3 4,5,10,15,16,17,19,21 21,19,17,16,15,10,5,4
sweep h1bcheck bounded "$A" "$B" 12 3 4,5,10,15,16,17,19,21 21,19,17,16,15,10,5,4
```
