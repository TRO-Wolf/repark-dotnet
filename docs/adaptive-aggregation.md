# Spill-enabled grouping in RePark .NET

A configured spill directory lets grouped queries sort data on disk when needed. For groups using only COUNT, SUM and AVG, the default execution path first admits a bounded set of keys into a hash table. A low-cardinality query can process millions of rows without writing a sort run. Other keys go to the stable ordered reducer, which sorts in memory when possible and spills when necessary.

## Inspect and reproduce

```python
from tempfile import TemporaryDirectory
from repark_dotnet import Session
from repark_dotnet import functions as F

with TemporaryDirectory() as scratch, Session(spill_directory=scratch, max_state_rows=64) as s:
    data = s.createDataFrame({"k": [0, 1, 2, 3] * 1000, "v": range(4000)})
    query = data.groupBy("k").agg(F.sum("v").alias("total"))
    print(query.explain())
    stats = query.profile()
    assert stats["aggregateResidentGroups"] == 4
    assert stats["aggregateResidentRows"] == 4000
    assert stats["aggregateOverflowRows"] == stats["spillBytesWritten"] == 0
```

Explain reports the eligible strategy. Profile executes the query and totals the counters across adaptive grouping operators that consumed their inputs. Overflow counts original rows sent to the ordered path, before any local combining. Check `spillBytesWritten` for total writes and `peakSpillBytes` for peak live disk reservations across the entire query. Either can include other operators. The engine tracks retained state separately from process RSS.

To compare the same spill-enabled plan with the previous ordered implementation, pass `adaptive_aggregation=False` to the Python session, set `EngineOptions.AdaptiveAggregation` to false in C#, or send `options.adaptiveAggregation=false` in a CLI request. The [benchmark guide](../tools/benchmarks/tpch.md) includes paired Q1 commands. Use an explicit ORDER BY for deterministic result order.

## Parallel grouping and sorting

Set `execution_parallelism` to an integer from 1 through 8. The default is 1. This is a per-operator limit separate from `parquet_parallelism`. Plan CPU capacity across concurrent queries and readers. The order of groups without an explicit ORDER BY can change.

With spill and adaptive aggregation enabled, a single Int32 or Int64 key and any combination of COUNT, Decimal128 SUM and Decimal128 AVG can use independent hash tables. If the initial sample qualifies for combining adjacent runs, the engine keeps serial admission to preserve that reduction before sorting. Otherwise each key always maps to the same table. A full table sends every new key to the ordered reducer. The other tables can continue to admit keys. Input order within each key is stable, including null keys and decimal totals that temporarily exceed Int128.

- The initial parallel target is the smaller of 65,536 groups and one eighth of the state-row limit. [Repeated integer keys](#repeated-integer-keys) can raise this target. Each shard gets an equal share, rounded down. The driver reserves up to one eighth of available memory, capped at 32 MiB, including routing buffers and headroom for widened totals. The profile includes this reservation even if few keys arrive.
- A batch size below 1,024 or room for fewer than 128 groups per shard keeps serial admission. Routing uses windows of at most 16,384 rows. For windows smaller than 512 rows, the driver reads each key once and updates its shard in input order. It stores only overflow positions. Larger windows normally build per-shard row lists and use parallel reduction when at least two shards are active. Both paths update the same per-shard groups and send misses to the ordered reducer in source order. `parallelAggregateRows` counts rows routed in parallel windows including misses. `maxAggregateWorkers` reports the largest number of active shards in such a window.
- In the fused distinct-count path, the two-integer sorter can sort and merge disjoint ranges within a run in parallel. It requires at least 32,768 pairs per worker and room for a second pair buffer plus task overhead. Otherwise it sorts the run serially. `parallelSortRows` counts rows in parallel runs and `maxSortWorkers` reports the largest worker count requested. Disk reads and writes remain ordered.
- When integer pairs spill, the driver looks at the last pair on each current page. Tuples up to the smallest such pair are safe to emit before reading more pages. Workers merge overlapping prefixes into disjoint output ranges, with two bounded pair buffers charged to the memory budget. The driver joins all work before advancing any reader. Small windows, disjoint runs and tight budgets can all produce zero parallel merge rows. `parallelMergeRows` counts rows across parallel merge passes and `maxMergeWorkers` reports the largest worker count for a window.

Worker counters measure work assigned, not simultaneous CPU utilization. Set `execution_parallelism=1` to restore serial compute. Setting `adaptive_aggregation=False` bypasses adaptive group admission.

## Dense decimal sums and counts

With adaptive grouping and spill available, `SUM(x)` and `COUNT(x)` over the same Decimal128 column can use [direct addressing](../src/RePark/Operators/Aggregates/DenseDecimalGroups.cs) for one Int32 or Int64 key. The count ignores null values, and a group containing only null values still has a null sum. Each slot stores an exact signed 192-bit sum, a count and an entry in encounter order. Finalization uses the same scale, rounding and overflow checks as other decimal groups. The null key has its own slot.

The reducer examines the first 4,096 keys after checking for adjacent runs. The key span must exceed 4,096, include at least one observed distinct key per 64 possible values, and show at least 16 nonadjacent repeats. It reserves the interval with a small allowance at either end, plus the null slot and overflow positions. The usual limit is the smaller of 262,144 slots and half of `max_state_rows`. A wider sample can use the [repeated-key allowance](#repeated-integer-keys) of at most 65,536 slots or three quarters of the row budget, whichever is smaller. That extension requires at least 128 nonadjacent repeats and distinct keys covering at least one eighth of the span. Both paths stay within 32 MiB and one eighth of available memory.

The reducer writes Arrow keys, decimal sums and counts directly in encounter order for the resident groups. It keeps separate validity maps for keys and sums, so a null key can have a valid total. The count is always valid.

A sample never excludes an input row. Every later key outside the interval goes to the ordered reducer in input order. The two sets of keys are disjoint. The direct table updates serially even if the execution limit permits more workers. Parallel Parquet reads can still run. If the table cannot be admitted, the existing adaptive paths remain available. Disabling `fuse_multi_aggregate` or `batch_decimal_expressions` disables this specialization.

## Repeated integer keys

Once a group is in memory, later rows for that key bypass sorting. For a single Int32 or Int64 key with COUNT, Decimal128 SUM or Decimal128 AVG, the driver can spend more of the existing state budget on resident groups. This applies only with spill and adaptive aggregation enabled. SQL and DataFrame calls use the same C# implementation.

1. With at least 1,024 configured batch rows and state rows, inspect up to 4,096 rows in the first input batch. Samples with fewer than 1,024 rows keep the ordinary limits. If the sample qualifies for [combining adjacent runs](#combining-runs-before-sort), keep the serial run reducer.
2. Measure the inclusive span of non-null keys using wide subtraction. Ignore empty spans and spans at least as large as the cap below. A temporary bitmap of at most 8 KiB counts distinct non-null keys and repeats separated by other values. Adjacent repetitions contribute no hits. At least one in 32 sampled rows must be a hit and distinct keys must occupy at least one eighth of the span.
3. When both checks pass, target the span plus one eighth for uneven distribution and one slot for nulls. Cap this at 65,536 groups and three quarters of the state-row limit. The driver also caps the reservation at the smaller of 32 MiB and one eighth of available tracked memory. That includes routing space and the worst case for decimal widening. A serial expansion must fit more groups than the original serial row target. It uses one integer table without worker tasks.

When admission expands beyond the initial target or at least three quarters of the preceding window went to overflow, a non-null window with `SUM(x)` and `COUNT(x)` on the same Decimal128 input can [update the shards directly](../src/RePark/Operators/Aggregates/ParallelAggregate.cs). The driver reads each key and decimal once, updates the key's assigned shard, and records misses in input order. It skips the routing lists and worker tasks for this window. The ordinary admission limit remains in force. Without expanded admission, a window below that overflow threshold restores ordinary routing for the next window. Parallel Parquet reads remain available. Batches containing a null key or value use ordinary routing into the same shards. Disabling either `fuse_multi_aggregate` or `batch_decimal_expressions` restores ordinary routing. See the [resident Q17 measurements](../tools/benchmarks/grouped-join-filters.md#resident-q17).

After a window with at least 75% overflow, a null-free window of at least 512 rows on this fused sum and count path can build a membership filter if every shard is full. The keys then stay fixed. A clear bit sends the row directly to overflow. A set bit still requires an exact lookup, so collisions only add work. The filter uses at most 16 KiB plus 32 bytes of overhead. The driver reserves it only if it fits in 1/256 of available memory and releases it when overflow enumeration ends. Without that reservation, all lookups proceed normally. See the [Q17 routing and merge measurements](../tools/benchmarks/integer-staging-and-resident-filter.md#stage-cpu).

The driver consumes the original batch once and can still accept any later key, including nulls and values beyond the observed range. Each full table keeps its members and routes new keys to the ordered reducer in input order. If the distribution shifts, less space may remain for sorting and spill can increase. Compare `aggregateResidentGroups`, `aggregateOverflowRows`, `peakMemoryBytes` and `spillBytesWritten` together. The [Q17 and Q18 study](../tools/benchmarks/adaptive-group-capacity.md) compares a workload that eliminates spill with a clustered workload that keeps its original limits.

## Serial bounds and shared semantics

- Ordinary serial admission reserves at most one sixteenth of the state-row limit, capped at 4,096 groups. The byte allowance is one sixteenth of available memory, capped at 8 MiB. It covers row selection, key payloads, accumulators and headroom for widened decimals. All operators share the query memory budget.
- With `compact_string_groups=True`, a single decimal SUM over a composite key that starts with Int32 or Int64 and includes a string raises the ceiling to 65,536 groups. At 64 MiB or more available, the allowance rises to one quarter of available memory, capped at 48 MiB.
- The [adaptive reducer](../src/RePark/Operators/Aggregates/AdaptiveAggregate.cs) can also admit up to one quarter of the row limit under the same 65,536 ceiling and quarter-memory allowance. This requires a batch size of at least 1,024, a row limit from 4,096 through 1,048,575 and at least 32 MiB available both before and after opening the input. It examines 64 to 1,024 rows from the first batch once before routing them. At least a third must repeat the preceding full key. The test accepts only equal, supported, non-null fields. An identical leading ID with a different string does not qualify. A short or inconclusive sample keeps the ordinary row fraction. Later distinct keys can leave less room for the sorter.
- For repeated composite keys the [adaptive reducer](../src/RePark/Operators/Aggregates/AdaptiveAggregate.cs) waits for the first admission failure to build a filter of the low 16 bits of resident IDs. A nonempty table can reserve 8,216 bytes if the unused allowance covers it and the filter takes at most one sixteenth of available tracked memory. With every key resident, the reducer skips the allocation and the pass over admitted keys. After admission freezes, a missing bit proves that the whole run belongs in overflow. A set bit or null ID requires full key lookup. See [collision and null tests](../tests/RePark.Tests/CompositeAggregateAdmissionTests.cs).
- When those composite keys form a contiguous prefix of the projected columns, the [ordered reducer](../src/RePark/Operators/Aggregates/StatefulOrderedAggregate.cs) can share immutable key values between adjacent rows in the [external sort buffer](../src/RePark/Operators/Sort/StatefulExternalSort.cs). It checks every key against the first row of the run using exact integer, UTF-8 and decimal values. A null, unsupported type, batch boundary, or 1,024-row boundary ends the run. After flushing a sort buffer, the next row materializes its keys again. Each row keeps its own payload, stable ordinal and full byte charge. Top-k reductions and merge passes never reuse these cells.
- Use the ordered path directly if fewer than 16 state rows are available, the admission budget is below 4 KiB, or it cannot cover two fixed group states with decimal headroom. DISTINCT and aggregates containing other metrics always use the ordered path when spill is enabled. Global aggregates and memory-only grouping keep their existing execution paths.
- Admit new keys until the first key would exceed a limit. At that point membership freezes. Every future row for an admitted key updates its original state. Every other row follows the ordered path, including later occurrences of the rejected key. A key never needs a second pass or a merge of independently rounded totals.
- Both reducers preserve input order within a group, including checked integer prefixes and floating-point additions. A skewed workload can still spill when frequent keys first appear after the admission limit. A single large value or another operator can exhaust the shared budget. Failures and early stops release retained state and scratch files.

## Reading decimal inputs for resident string groups

A query with one or two string keys can use cached group states for short ASCII keys and nulls. Once some groups are resident, the [cache](../src/RePark/Operators/Aggregates/CompactStringGroupCache.cs) can bind Arrow inputs once for the leading rows of a batch. This requires at least two metrics, all COUNT or Decimal128 SUM or AVG, and every referenced argument must have no nulls in that batch. Null grouping keys are still valid. The worker reads the exact coefficients and uses the same accumulators as ordinary grouping.

`aggregateBoundInputRows` counts the subset of `aggregateResidentRows` processed this way. The first unknown key, cache collision, unsupported key or insufficient room for decimal widening ends the fast path for the batch. Scratch reservations are released before ordinary admission resumes at that row. Once admission freezes, all later batches use the usual lookup and overflow rules. Use `fuse_multi_aggregate=False`, `batch_decimal_expressions=False` or `compact_string_groups=False` to disable the shortcut.

## Combining runs before sort

For a single Int32 or Int64 key and a list containing only COUNT or Decimal128 SUM of precision up to 28, the ordered path samples the first batch. It combines adjacent equal keys if the sample predicts at least a quarter less payload and the shared budget permits a buffer. A partial covers up to 65,536 rows and can cross batch boundaries. The reducer merges counts by checked Int64 addition and exact decimal partials at their original scale. It checks the declared result precision at finalization. Integer SUM, floating-point SUM and AVG retain their existing evaluation order.

The [partial reducer](../src/RePark/Operators/Aggregates/PartialAggregate.cs) keeps a fixed array of nullable integer keys and a contiguous array of accumulators. It writes completed keys, counts and sums directly to Arrow builders and clears the used slots before consuming another page. Page capacity and reservations follow the same state and memory limits. The output retains the original key width and the scale of each decimal argument.

The usual page holds at most 256 groups. A single Decimal128 SUM can use up to 2,048 groups when `batch_decimal_expressions` is enabled. The higher ceiling grows with one sixteenth of the available state-row limit. The batch size, state-row limit and existing byte allowance (the smaller of 1 MiB and one sixteenth of available memory) still apply. Larger pages reduce Arrow framing overhead. The 65,536-row limit for each individual partial stays the same.

Use `partialAggregationInputRows` and `partialAggregationOutputRows` in the profile to measure the change in sort input. Both counters stay zero when combining is bypassed. Disable this step independently with `Session(partial_aggregation=False)`, `EngineOptions.PartialAggregation = false` or CLI `options.partialAggregation=false`. The [distributed exchange](grouped-shuffle.md) has its own opt-in and eligibility rules.

### Verified order for partial groups

When the partial buffer can hold at least 64 groups and the ordered reducer has at least 1,024 state rows available, it checks **every** partial key for ascending order, including page boundaries. Null sorts first. The initial sample only decides whether to combine adjacent keys. It cannot establish that the remaining input is ordered.

The reducer holds Arrow pages up to its row limit and one third of the available tracked memory, including already retained pages. It charges the backing buffers and page descriptors. When another page would cross either threshold, the reducer writes the verified prefix to one Arrow IPC run and appends subsequent ordered pages to that file. No result is emitted before the order check completes.

| Observed partial keys | Action |
| --- | --- |
| Strictly increasing | Each partial is a complete group. Reuse keys and counts and validate each decimal sum against its declared output precision and scale. |
| Nondecreasing with ties | Feed the ordered pages directly to the ordinary reducer. A key running for more than 65,536 source rows can have several partials. |
| Decrease before spilling | Sort the buffered pages, the entire page containing the decrease and the remaining input together. |
| Decrease after spilling | Sort the suffix starting at the beginning of the page containing the decrease. Merge the earlier file on the left so its rows win ties. |

The fallback never reads the source twice. Late disorder can still require extra spill space while the prefix and sorted suffix coexist. A verified run can also produce more, smaller output batches. As with other grouping strategies, specify `ORDER BY` for a defined query result order.

- `orderedPartialRows` counts partial rows that bypassed sorting, including a verified disk prefix merged with a later sorted suffix.
- `finalPartialRows` counts the subset known to contain one partial per group after verifying a strictly increasing stream.
- `partialOrderFallbacks` counts order checks that saw a decrease and switched to sorting. An in-memory prefix re-entering the sorter contributes zero ordered rows.

The counters apply to the ordered part of the query. Adaptive resident groups are reported separately. Use `partial_aggregation=False` to turn off both combining and order verification. The [0.96 comparison](../tools/benchmarks/partial-replay.md) measures Q18 with 32,768 state rows and compares it with Q17, which keeps its groups resident.

## Spilling a decimal sum and matching count

```sql
SELECT part_id, SUM(quantity) AS total_qty, COUNT(quantity) AS items
FROM line_items
GROUP BY part_id
```

With an Int32 or Int64 key and a Decimal128 input, the [ordered reducer](../src/RePark/Operators/Aggregates/StatefulOrderedAggregate.cs) can combine the sum and non-null count in one typed run. Either output order works. If adaptive grouping retains some keys, only the remaining rows reach this reducer. Inputs selected for adjacent partial reduction keep that path.

The [run writer](../src/RePark/Operators/Aggregates/DecimalGroupPages.cs) stores the key, count and exact unscaled coefficient. When the count and coefficient both fit Int32, the writer can also use Int32 for keys that fit. A run with compact keys and coefficients stores counts as UInt8 if the largest possible count is at most 255, otherwise as Int32. Before consolidating runs the writer adds their count bounds in Int128. This can force a wider count even when each input used a byte. The result retains the input key type. Larger partials use an Int64 count with the 64-bit or three-limb coefficient described below. Count arithmetic and the public result stay Int64. A null value contributes to neither metric. All-null groups produce a null sum and zero count, including across merges. The final precision check runs after merging all subtotals for a key.

When every run uses Int32 keys and amounts, UInt8 or Int32 counts and a null-free first key page, the [merge](../tools/benchmarks/compact-merge-and-filtered-scans.md#merge-and-staging-cpu) can index a window of up to 1,024 consecutive keys in the unused portion of its charged output page. Null keys sort first, so checking the first page suffices. A zero count retains the key with a null sum. Each window [accumulates the sum and count](../tools/benchmarks/bounded-counts-and-replay.md#q17-merge-cpu) in the last 16 bytes per available row of output space. The key follows from the slot index. An encoded count of zero means absent and one means present with only null inputs. At most eight Int32 partials contribute to each total. The merge expands occupied slots in ascending order, loading both fields before the output can overwrite that slot. A page capacity below 512 uses the ordinary merge. If fewer than a quarter of at least 128 slots fill, the ordinary merge resumes with the same reader positions and partially filled output page.

This path requires at least 64 ordered state rows, 1 MiB of available tracked memory and enabled batch decimal expressions, partial aggregation and multi-aggregate fusion. Other shapes including `COUNT(*)` and counts of a different column retain their existing paths. Use `spillRuns`, `spillBytesWritten` and the resident/overflow counters for diagnostics. The pair counters below apply only to two-key aggregation.

For runs of at least 1,024 rows the [range sorter](../src/RePark/Operators/Aggregates/DecimalGroupRangeSort.cs) checks the distance between the lowest and highest non-null integer keys. If it is below 524,288 and below four times the row count, a temporary position array can map keys to exact subtotals in the existing row buffer. Slot zero represents a null key. The sorter charges the pooled array against tracked memory. A sparse range, an all-null key column or a refused reservation uses the comparison sort.

When compaction frees at least one fifth of a full buffer, the reducer can read more input into it. If enough slots remain, it copies the positions into the unused end of the already charged buffer and releases the pooled array before the next input pull. This retained map stores one-based positions, with zero for an empty bucket. Each position uses two bytes for buffers of up to 65,535 rows. Larger buffers add a separate high byte per position. The 1,048,576-row generation limit fits in 24 bits. Repeated keys then update subtotals in the prefix directly. New keys within the indexed range can take free slots. A key outside that range or a new group that would overwrite the index returns all the index space to ordinary rows. Filling the index alone never triggers a spill. If no index fits, the reducer simply appends rows after the compacted prefix.

During compaction the first occurrence of a key stays in place if its position already matches the next free slot. When the groups need ordering, the reducer reuses the position array. It removes empty buckets from left to right, leaving a source index for each destination. This conversion cannot overwrite an unread bucket. The [ordering loop](../src/RePark/Operators/Aggregates/DecimalGroupRuns.cs) follows each cycle with one temporary row and skips fixed points. No second group buffer is needed.

The reducer reassesses the range and budget at the next full buffer. At end of input it can use a surviving index to put groups in key order without another compaction. The [dense refill study](../tools/benchmarks/dense-refill-and-worker-counters.md) compares a recurring-key workload and bounded Q17.

## Resident decimal sums by two integer keys

The [in-memory reducer](../src/RePark/Operators/Aggregates/IntegerPairDecimalGroups.cs) stores each key with its running sum in pooled pages. Hash buckets hold one-based group positions. Zero ends a chain. Collisions compare both signed integers and their null flags. Growing the bucket array rebuilds the links in the groups and preserves their original positions and first-occurrence order. A duplicate key can still update its group at the row limit.

The group reservation includes index storage and capacity during growth. The reducer keeps the same per-group charge as the general hash path. Lower allocation therefore need not lower the tracked state high-water mark. `pairDecimalGroupRows` counts input rows, including duplicates. The ordered spill path below uses separate counters.

## Spilling a decimal sum by two integer keys

With spill enabled, the [ordered reducer](../src/RePark/Operators/Aggregates/StatefulOrderedAggregate.cs) can use a typed sort when a query groups by two distinct Int32 or Int64 columns and computes a single Decimal128 SUM. It needs at least 64 state rows in the ordered portion and 1 MiB of available tracked memory at entry. Both keys may be null. Other shapes, tighter limits and `Session(batch_decimal_expressions=False)` use the existing aggregation paths. That switch also disables other decimal optimizations.

```sql
SELECT part_id, supplier_id, SUM(quantity) AS shipped
FROM line_items
GROUP BY part_id, supplier_id
```

Both decimal spill paths select typed integer and Decimal128 buffers once per input batch when the host is little-endian and every input column is null-free. Each key span includes its own Arrow offset. The decimal view starts at the amount column’s offset in 128-bit values. The views live only for that input batch, including any buffer refills. If any column has nulls or the host is big-endian, the reducer uses the existing per-value readers. The [input study](../tools/benchmarks/decimal-group-input.md) compares the two paths.

The [sorter](../src/RePark/Operators/Aggregates/DecimalGroupRuns.cs) keeps integer keys, a validity mask, a signed 192-bit total and a non-null indicator in each row. A null key differs from zero and a group containing only null quantities produces null. If adaptive grouping is active, only overflow rows enter the sorter. Each key still follows a single path.

The input buffer grows up to the smallest of the ordered row allowance, 1,048,576 rows and a quarter of the remaining tracked budget including its own allocation. The sorter charges both arrays during growth. It orders keys with nulls first and combines equal pairs in place. A buffer that holds the complete input needs no spill file. A full buffer spills only when another row arrives.

Generation and merge [row buffers](../src/RePark/Operators/Aggregates/DecimalGroupRows.cs) can reuse storage from earlier queries in the same process. Six slots hold at most one idle array each, for a combined maximum of 64,512 rows. On .NET 11 x64 the [compact layout](../tools/benchmarks/compact-decimal-rows-and-counts.md) uses 64 bytes per row, for at most 3.94 MiB of idle payload. The reducer computes the actual row size at runtime. The reducer rounds up only to choose a slot. It requires the exact requested array length, even after adaptive admission consumes part of the state allowance. Arrays below 1,024 or above 32,768 rows bypass the cache. All active buffers count against query memory. Idle arrays can remain resident after the query releases its reservation. The [comparison](../tools/benchmarks/decimal-row-buffers.md) reports worker allocation and process high-water marks separately.

For buffers of at least 1,024 rows, the [pair sorter](../src/RePark/Operators/Aggregates/DecimalGroupPairSort.cs) checks each key column’s range. Both columns must be free of null keys. Each inclusive range must fit within 524,288 values and twice the row count. Unsigned distances cover negative keys and reject a full Int64 range before narrowing. Nullable amounts are supported.

The sorter reserves one pooled integer array for two row-index lists and two histograms. The charge includes the pool’s rounded capacity and an array header. Two stable counting passes on the secondary key and then the primary key produce a lexicographic order. The same cycle loop used for single-key groups moves each displaced total once. The sorter returns the rental and releases the reservation before reduction or spill, including on cancellation. Small, nullable or sparse key buffers and refused reservations use the comparison sort. See the [ordering measurements](../tools/benchmarks/decimal-group-ordering.md) for the observed trade-offs.

Each [private Arrow IPC run](../src/RePark/Operators/Aggregates/DecimalGroupPages.cs) uses a nullable Int32 column for the unscaled sum if every subtotal fits. If all keys also fit, the writer stores both key columns as Int32. A larger key retains the input key widths. Larger subtotals use one signed 64-bit column or three 64-bit limbs and the input key widths. A null low limb represents an all-null group. The final Arrow result always has the declared types.

Before writing a consolidated run, the reducer adds the input minima and maxima in Int128. Each run contributes at most one partial per key. Including zero in every range covers missing keys, and the upper bound also covers the non-null count when present. An unknown range or a combined range outside Int64 requires three limbs. Keys can narrow only when all contributing runs permit it. This conservative check works for both decimal shapes without a second scan. The [Q17 and Q20 comparison](../tools/benchmarks/decimal-run-widths.md) reports the effect on total writes and peak live bytes.

Each input reader reserves its largest page until the merge finishes. Intermediate consolidation pages and most initial spill pages hold at most 2,048 rows. An [initial packed count page](../tools/benchmarks/decimal-readers-and-first-actions.md#q17-spill-pages) can hold 4,096 rows if its key and subtotal fit Int32 and its count fits a byte. At 4,096 rows the three columns use 36,864 bytes before validity maps. A 64 KiB pooled rental and the two bitmaps fit the existing 192 KiB payload allowance. The writer already has the sorted rows. The merge buffer and its reservation do not grow. The batch size, ordered state limit and available memory can lower that cap. Final output can still contain up to 8,192 rows per batch. Smaller private pages reduce the simultaneous reader reservations and add IPC headers, so jobs near a disk quota should allow for the extra bytes.

When the bounds allow all three private columns to fit in Int32, [the writer](../src/RePark/Operators/Aggregates/DecimalGroupPages.cs) rents one byte array for the page. Each column gets a disjoint slice. For [byte counts](../tools/benchmarks/compact-page-and-width-checks.md#driver-cpu) the writer requests nine bytes per row. It fills the two aligned Int32 regions and the trailing count bytes in one pass. The IPC order remains key, count, sum. Null keys and null sums have independent validity maps and explicit zero payloads. Other compact pages still clear their three Int32 regions before filling them. The existing frame reservation covers the rounded rental. The synchronous IPC write consumes and disposes the batch before the iterator returns the array, including on failure. Result batches keep their own storage. See the [allocation measurements](../tools/benchmarks/decimal-spill-pages-and-warm-latency.md#compact-spill-pages).

At most eight runs participate in one merge for either decimal shape. Each sorted run contains at most one entry per key, and each reader selects its typed Arrow column arrays once per spill page. For a single key the reducer scans the current entries once per output group, consumes every match and chooses the next key during that same pass. For two keys it uses an inline min-heap to advance just the runs tied for the smallest pair. At end of input, once all remaining runs across levels plus the final run fit within eight readers, they merge directly without rewriting a partial lower-level tail. It skips exhausted readers, writes output and spill pages directly into typed Arrow buffers with lazy validity bitmaps, and loads a new page as each reader advances. A subtotal can exceed 38 digits and later cancel. The final decimal output alone undergoes precision and scale checks. A final overflow raises an error. Use `ORDER BY` for a defined query result order. The [merge cursor and EOF study](../tools/benchmarks/decimal-merge-cursors-and-eof.md) measures the end-to-end impact on bounded Q20 and Q17.

- `orderedPairDecimalRows` counts rows passed to the typed ordered reducer, including runs that fit in memory.
- `pairDecimalCombinedRows` counts duplicates removed within the initial buffers. It excludes merges between runs.
- `pairDecimalGroupRows` remains the separate counter for the memory-only two-key hash reducer.

The [0.98 study](../tools/benchmarks/decimal-pair-spill.md) covers the filtered sum in isolation and within Q20, including the extra frame reservations for larger merges.

## Short string keys

Adaptive grouping can reuse an accumulator for one or two nullable string keys, each containing up to eight ASCII bytes. A 64-slot cache stores the packed bytes and lengths, so null, empty strings and embedded zeros remain distinct. On a collision the engine checks the complete key. Long or non-ASCII keys use the ordinary grouping dictionary. The cache shares the query budget and is skipped when the admission allowance is too small.

`compactStringGroupHits` and `compactStringGroupMisses` count eligible lookups. Each lookup can represent a run of equal rows. Disable the cache with `Session(compact_string_groups=False)`, `EngineOptions.CompactStringGroups = false` or `options.compactStringGroups=false`.

## Text and integer keys

When the first key is a string and the second is Int32 or Int64, adaptive grouping can [probe the existing dictionary](../src/RePark/Operators/Aggregates/TextIntegerGroups.cs) without creating a managed key for each repeated pair. It accepts valid UTF-8 labels of at most 64 bytes. Both keys must be present. A null, longer label or invalid sequence uses the ordinary lookup. Both paths group equal values together. Slices and embedded zero bytes retain their usual meaning.

`textIntegerGroupHits` counts eligible probes that found a resident group. `textIntegerGroupMisses` counts the other eligible probes, including first occurrences and absent keys after admission freezes. The latter go to the ordered reducer. The lookup creates no extra index and leaves the group and spill limits unchanged. To compare against ordinary grouping use `Session(compact_string_groups=False)` or `EngineOptions.CompactStringGroups = false`. This also disables the short string cache. The [Q9 comparison](../tools/benchmarks/adaptive-text-integer-groups.md) separates allocation from elapsed time.

## Counting distinct integers within text groups

With spill enabled, the [distinct aggregate](../src/RePark/Operators/Aggregates/CountDistinctAggregate.cs) sorts by the grouping columns followed by the value. With compact string groups enabled, a complete in-memory run can count changes in its sorted rows before constructing Arrow output. The group must include text and contain only strings, Int32 or Int64. Group keys must be unique column references. The distinct value must be a separate Int32 or Int64 column. Null arguments do not contribute, including in groups with no present values.

The sorter owns the rows through the final output batch. It can share identical adjacent group values after checking every column, while charging each full row. Only the result pages leave the reducer. If the sorter spills, it keeps the existing merge and reduces sorted Arrow pages across group boundaries. See the [Q16 comparisons](../tools/benchmarks/bounded-counts-and-replay.md#q16-bounded-counts).

## Counting distinct tuples by group

With spill enabled, a grouped COUNT(*) over DISTINCT can sort once by the group keys followed by the remaining tuple fields. The reducer counts each complete tuple once, including null components. It keeps the original tuple even when a direct column projection between DISTINCT and GROUP BY drops or aliases fields.

```sql
SELECT order_id, COUNT(*) AS suppliers
FROM (SELECT DISTINCT order_id, supplier_id FROM items) AS d
GROUP BY order_id
```

Two-column tuples of Int32 or Int64 can use a compact sort when at least 64 state rows and 1 MiB of query memory are available. It sorts bounded runs and merges up to eight Arrow readers at a time. Other eligible shapes use the general external sorter. Global counts, COUNT(column) and mixed metrics keep their usual execution paths. With spill disabled, typed integer pairs can use a resident hash table or clustered counts.

Compare `distinctCountInputRows` with `distinctCountUniqueRows` to measure duplicate removal. `integerPairSortRows` counts input rows using the compact sorter. To disable both optimizations use `Session(fuse_distinct_count=False)`, `EngineOptions.FuseDistinctCount = false` or `options.fuseDistinctCount=false`.

### Filtering complete groups

A key-only projection over an exact count filter can discard rejected groups inside the [typed reducer](../src/RePark/Operators/Distinct/DistinctCount.Selection.cs). For example, this query keeps keys having more than one distinct supplier, including a null supplier as one distinct tuple.

```sql
SELECT order_id
FROM (
    SELECT order_id, COUNT(*) AS suppliers
    FROM (SELECT DISTINCT order_id, supplier_id FROM items) AS d
    GROUP BY order_id
) AS counts
WHERE suppliers > 1
```

The reducer still counts every distinct tuple before comparing the group's non-null Int64 count with an integer literal. Equality, inequality and ordered comparisons work in either direction. The predicate can use bounded combinations of AND, OR and NOT. Plain aliases preserve the mapping, including repeated keys. A projected count, key predicate, cast, arithmetic, null or fractional literal, or an intervening limit or sort leaves the ordinary pipeline in place. Both resident and spill-enabled reducers preserve accepted key order. SQL callers should use ORDER BY when they need a particular order.

The [integer pair reducer](../src/RePark/Operators/Distinct/DistinctCount.Integer.cs) scans sorted, null-free pages in runs when exactly one component is the group key. The ordinary tuple check handles the first pair of each run, including a duplicate at a page boundary or a retry after an output flush. Within a run, each change of the other component contributes one distinct pair. The reducer retains the last pair for the next page. Nullable pages and other grouping shapes continue through the tuple checks. The [Q21 comparison](../tools/benchmarks/ordered-join-and-decimal-pages.md#q21-sorted-pairs) separates count time from first-action latency.

In `frame.profile()` the `filteredDistinctCount` stage reports work for the combined reduction. Query counters `filteredDistinctCountGroups` and `filteredDistinctCountRejectedGroups` count completed groups tested and discarded. Their difference is the number of accepted groups on a complete read. `distinctCountUniqueRows` still counts distinct tuples before rejection.

When a spill-enabled join must drain this reduction and already holds its complete left input, it can also test a single accepted integer key against the left lookup. This happens after counting, before the reducer stages Arrow output. The separate `distinctCountProbeRejectedGroups` counter reports accepted groups removed here, including null keys. The stage's output rows therefore exclude both kinds of rejection. Disabling runtime join filters keeps the complete count-qualified output. See the [membership rules](join-planning.md) and the [equivalence tests](../tests/RePark.Tests/FilteredDistinctCountTests.cs).

To measure predicate evaluation separately, use `Session(filter_distinct_count=False)` in Python, `EngineOptions.FilterDistinctCount = false` in C# or `options.filterDistinctCount` set to `false` in a CLI request. The typed reducer remains eligible and the filter runs on its output. Use `Session(typed_distinct_count=False)` to disable typed reduction or `Session(fuse_distinct_count=False)` to force the general plan. Compare the same inputs, memory and spill limits with the [first-action diagnostic](../tools/benchmarks/tpch-cold-actions.md).

### Reading clustered pairs from a single spill

For ordered distinct counts, the [integer pair sorter](../src/RePark/Operators/Distinct/IntegerPairSort.cs) can write one Arrow IPC stream per input range. It checks that the first sort key never decreases, with nulls first. The second key may arrive in any order.

When a buffer fills, the sorter retains the entire last group. It sorts values within each complete group, writes those pairs to the stream and moves the retained group to the start of the same charged buffer. The first new key is compared with that retained key. This checks order across boundaries and prevents a group split over two buffers from being counted twice.

The [pair sorter](../src/RePark/Operators/Distinct/IntegerPairRuns.cs) inserts the first seven pairs as it finds each group boundary. It compares stored validity flags and signed integer values directly. A null sorts before every integer, including the signed minimum. Longer groups use the existing value comparer. Both paths keep every pair for a possible merge if a later key decreases.

The [width check](../src/RePark/Operators/Distinct/IntegerPairSpill.cs) handles up to 1,024 pairs between cancellation checks. Subtracting the signed Int32 minimum in unchecked arithmetic maps every representable value into the low 32 bits of an unsigned 64-bit word. Smaller and larger values both set high bits. The sorter ORs the words independently for each column. A single outlier prevents narrowing that column for the entire run. Nulls store zero before the subtraction.

For a clustered spill page with two physical Int32 columns and at least 512 rows, the [writer](../src/RePark/Operators/Distinct/IntegerPairSort.cs) rents a payload buffer and writes both columns in one pass. Each pair stores zero for an absent integer, so every slot is initialized even on a reused page. The first null in each column creates its validity bitmap, including the valid prefix. Complete columns use the empty bitmap. The frame reservation covers the rounded buffer and both validity maps. The synchronous writer disposes the page before advancing the iterator, which returns the buffer even on failure. Ordinary merge pages and returned results keep independent storage.

If the trailing group takes more than half the buffer, memory becomes tight, or appending a page would change the physical widths of the two spill columns, the sorter closes the prefix and uses the normal merge. A decrease anywhere in the input has the same effect. The prefix contains the original pairs, including duplicates. The merge can still handle a late row that belongs to the first group.

Only a fully verified range can use [sequential replay](../src/RePark/Operators/Distinct/ClusteredPairSpill.cs). The typed reducer reads one charged page at a time and carries its last tuple across page boundaries. Completed groups can remain in its bounded output buffer until full or until the end of the range.

When a range source provides a reusable pair buffer, the sorter can leave the final groups in that buffer. It first verifies the entire range, including the last key. The spill then ends at a group boundary because every flush retained its trailing group. The reducer reads the prefix, removes the closed spill file and counts distinct values in the resident groups. This also permits a wider final value than the stream can store.

This path requires grouping only by the leading sort key, with direct reduction and range segmentation enabled. The existing buffer must still fit the sort budget, leave at least 1 MiB available and account for at most one sixteenth of that available memory. The full array stays charged through replay. When those conditions fail, the sorter can append the remaining pairs and release its array before reading. The [range tests](../tests/RePark.Tests/ClusteredPairSpillTests.cs) cover a late key decrease, a width change, constrained memory and disposal during resident reduction.

- `replayedPairRows` counts rows read from a verified stream. A prefix that enters the general merge contributes zero.
- `clusteredPairSortRows` counts rows sorted within first-key groups, including prefixes that later need a merge.
- `directPairReductionRows` counts resident rows reduced without writing and reading Arrow pages. It excludes spill replay.

Compare with `Session(clustered_distinct_count=False)` to keep the general spill merge and disable resident clustered counting. The path also requires typed distinct counting, direct pair reduction and clustered pair sorting. The [0.97 measurements](../tools/benchmarks/clustered-pair-replay.md) compare the same query and budgets across installed wheels.

## Exact decimal operations

A batch evaluator resolves the Arrow buffers once for supported Decimal128 additions, subtractions and multiplications with decimal or integer operands. It checks validity and offsets on sliced inputs and preserves left-to-right evaluation for each row. Wide intermediate arithmetic can fall back to exact arbitrary-precision operations. This path does not require spill. `batchDecimalRows` sums rows across eligible projected expressions, so a row used in two projections can count twice. Disable it with `Session(batch_decimal_expressions=False)`, `EngineOptions.BatchDecimalExpressions = false` or `options.batchDecimalExpressions=false`.

For a bound [adjusted product](../src/RePark/Expressions/ScalarExpression.AdjustedProduct.cs) such as `price * (1 - discount)`, the engine can prove both precision checks from the actual coefficients. If the scaled constant and rate fit signed 32 bits, the adjustment has magnitude at most 2^32. Multiplying by a signed 64-bit amount gives a magnitude at most 2^95. The shortcut requires at least 10 digits for the adjustment, 29 for the product and no change of scale. Other values use the existing checked calculation. A null amount still requires evaluating the adjustment for errors.

Decimal projections and casts use typed Arrow buffers and checked Int128 arithmetic where possible. Wider intermediate products and scale adjustments use arbitrary-precision arithmetic. SUM and AVG retain an exact signed 192-bit running total, sufficient for up to Int64.MaxValue signed 128-bit inputs. The [accumulator](../src/RePark/Operators/Aggregates/StatefulAggregate.cs) sums ranges of up to eight decimal rows directly into that total, avoiding first-use compilation of the block reducer for small batches. Longer contiguous reductions use vector instructions on supported processors when the coefficient bounds are safe, with a scalar path for wider blocks. Both paths preserve [precision, rounding and overflow rules](types.md).

## Resident decimal groups

A single decimal SUM grouped by an Int32 or Int64 column can accumulate directly into typed 192-bit totals. With multi-aggregate fusion enabled, the same reducer can also compute COUNT of that decimal column. COUNT(*) and counts of other columns use separate logic. Ordered groups append in input order. The first descending key triggers indexing of all previous groups, so unsorted data and keys repeated across batch boundaries retain their original groups. Null keys form one group and all-null amounts produce a null sum. Final precision is checked at output.

The [single-key reducer](../src/RePark/Operators/Aggregates/DecimalGroups.cs) rents fixed-size pages from a dedicated process-wide pool. Each query reserves its live pages as before and returns them on disposal. On .NET 11 x64 a page holds 1,024 groups of 48 bytes. The pool can retain 170 idle pages (7.97 MiB of payload) for the lifetime of a worker. A larger query can use additional pages within its state and memory grants. Other group types still use the shared pool. See the [Q18 allocation and startup checks](../tools/benchmarks/ordered-join-and-decimal-pages.md#q18-decimal-groups).

Parallel SUM requires 4,096 to 65,536 rows, no nulls in the key or amount, available scratch space and multiple execution workers. Before reserving scratch, the driver looks for adjacent equal keys within the current Arrow slice. It stops as soon as the match count reaches the batch length divided by eight, rounded down. For example, a 4,096-row batch needs 512 matches. Each worker then reduces a contiguous slice and the driver merges exact partials in input order.

When there are too few adjacent matches, the driver reduces the original rows directly. This avoids writing and merging nearly one partial per row on scattered inputs. The choice is local to each batch. It makes no assumption about ordering or key uniqueness and both paths update the same group state. Inspect `parallelAggregateRows` and `maxAggregateWorkers`. Use `batch_decimal_expressions=False` to compare with generic accumulation. Spill-enabled execution retains the ordered and adaptive reducers described above.

A single decimal MIN or MAX with one integer grouping key uses the same ordered group index. The serial reducer compares exact signed 128-bit coefficients and preserves the original precision and scale. It retains null when every amount for a key is null.

A grouped `COUNT(*)` over distinct pairs of integer columns can track complete pairs and their counts together in resident memory. This includes tuples with nulls and projected-away columns. Separate Parquet ranges release their state independently only when metadata proves the groups cannot overlap. Set `fuse_distinct_count=False` to compare with separate distinct and count operations. The spill path retains its ordered reduction.

## Resident integer groups

With spill disabled, a single Int32 or Int64 grouping key and a list of column counts, row counts and integer sums can use typed state. Groups retain first appearance order, including a separate null key. A 1,024-slot lookup accelerates nearby keys when the memory budget permits. Sparse keys continue to use the hash index. A group with no non-null amounts returns null for SUM. Addition checks each signed 64-bit prefix in input order.

With one eligible scan filter, selection positions feed the reducer directly. A tight budget can choose scalar evaluation for a batch to preserve space for groups. Only predicates proven safe for every row use this route. The profile reports vector selection work in `fusedAggregateInputRows` and `fusedAggregateSelectedRows`. Use `fuse_filtered_aggregate=False` to retain the separate filter, or `fuse_multi_aggregate=False` to compare with generic grouping. The spill path keeps its ordered and adaptive reducers.
