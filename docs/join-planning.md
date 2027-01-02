# Join order, build sides and runtime filters in RePark .NET 0.20

For an in-memory inner equijoin, RePark .NET retains one input in a hash table and streams the other input through it. Building the smaller table can avoid a row limit and reduce memory use. The automatic strategy chooses a side independently for each eligible join. It preserves the logical result schema, left key values, duplicate matches and SQL null semantics. Use an explicit sort when result order matters. A different probe stream can change the order of unsorted rows and floating-point reductions.

## Inspect a decision

```python
from repark_dotnet import Session

with Session(max_state_rows=3) as session:
    keys = session.createDataFrame({"id": [2, 4]})
    facts = session.createDataFrame({"id": range(100), "amount": range(100)})
    query = keys.join(facts, "id")
    print(query.explain())
    print(query.profile()["joinDecisions"])
```

The two-row left build fits the limit. The decision reports `right-row-limit`. Set `Session(join_strategy="build_right")` to force the previous behavior for comparison. With this example the fixed build would fail at execution. The CLI accepts `options.joinStrategy` values `auto` and `build_right`. In C#, use `new EngineOptions { JoinStrategy = JoinStrategy.BuildRight }` for the override and `relation.ExplainJoins()` to inspect predictions.

Explain shows estimates in physical plan order. Profile executes the query and records completed builds, including join keys, side, reason, costs, input rows processed during build, distinct non-null keys and tracked build state in bytes. An unexecuted branch can be absent. Build completion order can differ from binding order. Query peak memory also includes other tracked operators and probe buffers. These counters measure engine reservations. Measure process RSS separately.

## How the choice is made

1. At explain time and again when execution reaches the join, read the selected local Parquet footer metadata or check the file size against the private Python IPC stage. The stage counts rows while writing. The planner never samples data pages. Parquet costs include projected decoded widths, validity and offset buffers. For older writers missing string size statistics, it uses the larger of the uncompressed chunk size and 16 bytes per row for string payload. Long repeated strings can cost more.
2. Direct column projections retain source estimates. Predicates produce upper bounds after any row-group pruning. If either estimate is unavailable or the right row count is uncertain, keep the right build. Examples include arbitrary IPC streams, computed projections, unestimated subqueries, snapshots and Iceberg scans.
3. Prefer a side that fits the row limit, then compare estimated bytes with the configured budget during explain or remaining memory during execution. If neither fits a given check, keep the right build. For inputs within budget, switch to the left when estimated savings reach 25%. Estimate hash state as input bytes plus 256 bytes per key and 32 bytes per row, assuming all keys distinct. Duplicate-heavy inputs can cost less. Variable-width keys and retained buffers can cost more.
4. Enforce row and byte limits using actual state. Cost estimates never authorize extra allocations. Output buffers also need room. A resource error stops the query without retrying either input. Reassess limits, reduce batch size for output buffers, or configure spill for large inputs.

## Planning with spill enabled

With a spill directory, either side of an inner join can become the build input. The planner compares estimated build costs even when both inputs exceed the resident limits. A left build keeps the logical left key, including its original floating-point representation. A shared Arrow view restores the output fields. Left outer, semi and anti joins keep the right build.

The planner keeps the right build when the right row count is uncertain or an estimate is missing. It can switch to a cheaper left build using two additional predictions.

- For integer and Date32 filters on local Parquet, intersect required equality and range predicates on each column. Estimate the fraction covered within each row group's min/max interval under a uniform distribution. Use the tightest column alone to limit the effect of correlated filters. Missing statistics give no discount. The switch requires 25% estimated savings.
- For an intermediate inner join, model one match per row of the larger input. This can underestimate duplicate-heavy joins, so the switch requires 50% estimated savings. The independent upper bound in `joinOrders` caps this prediction when the planner can prove a smaller maximum.

Explain marks a prediction with `rows~`. The profile separates `spillJoinDecisions` from in-memory `joinDecisions`. Compare `left.isPrediction`, `buildSide`, `buildRows` (non-null staged keys, including duplicates), `buildSpilled` and `spillPartitions`. A spill-capable inner join reports zero partitions for a resident build and 8, 16, 24 or 32 for a spill. Empty partitions need no file. Predictions affect orientation only. Every residual predicate and exact key comparison still runs where required, and a surprisingly large build can spill.

After the resident build overflows, the writer gathers Arrow payloads by partition using bounded row selections. Disk probes gather into independent output buffers before the cursor advances. For skewed partitions, the engine keeps a bounded block of probe rows and scans Arrow build frames again. The initial build can still stage scalar rows. Eligible spilled partitions can use [indexed payload replay](#indexed-payload-replay). `arrowJoinPartitionRows` counts rows gathered for spill and `arrowJoinProbeRows` counts rows tested on the Arrow replay paths, including repeat visits to a skewed build frame.

### Keeping a left join in Arrow

A left join builds on the right. With a spill directory and Arrow spill enabled, the [left join reader](../src/RePark/Operators/Joins/BufferedJoin.cs) can buffer a prefix of the right input in Arrow. This applies to one Int32 or Int64 key and exactly one Int32 or Int64 payload. It checks actual input rows, including those with a null key, against the row cap. The admission check initially allows for a distinct key per row and charges retained Arrow owners, including projected-away columns. If that estimate exceeds the allowance, it scans the retained integer keys and the incoming batch to bound the number of hash entries by the inclusive key range. It keeps checking every subsequent batch. Nulls cannot expand the index. All rows, including duplicate and null keys, still count toward the row limit and the row storage allowance. A late key can widen the range and force partitioning. The calculation uses 128-bit arithmetic so the full signed Int64 range stays representable. It declines a batch that would pin more memory than the corresponding scalar rows could require at minimum.

If that range still costs too much, the [admission check](../src/RePark/Operators/Joins/BufferedJoinKeyRange.cs) can count unoccupied keys in a fixed window. It only does this for a range of at most two positions per observed row and at most 1,048,576 keys. It reserves a bitmap inside the same allowance before scanning the buffered pages again. Later rows can fill a gap, and any extension of the range is charged in full. The bitmap is released before the join or partitioning starts. Refusing the scratch reservation sends the build to ordinary staging.

If the entire build fits, the typed hash join takes ownership of those batches. Otherwise the partitioner consumes the prefix, the first batch that did not fit and the remaining input in that order. The right input is read once. A decline can still finish in memory if the scalar representation fits. The probe starts after the build completes. It reserves selected rows, matching payloads and output frames against the shared budget. A wide probe row can still exceed the memory limit even when the right input fits. The join retains build order for duplicate matches and emits a null payload for an unmatched probe.

`bufferedLeftJoinRows` counts input rows transferred to a fully buffered build, including null keys. Declined builds contribute zero. Compare with `arrow_join_spill=False` to use the scalar staging path, which also disables Arrow partition writing and replay.

### Keeping an inner join in Arrow

The [spill planner](../src/RePark/Operators/Joins/SpillInnerJoin.cs) chooses the build side once. If it chooses the right input and Arrow spill is enabled, the same reader can buffer one Date32 or Decimal128 payload with one or two signed 32-bit or 64-bit integer keys. A pair requires batch probing. A known row count above the state cap still allows buffering when the configured batch size is at least 512. The count alone cannot force a spill. The build may include null keys that never enter the index.

With one Int32 or Int64 key, the right input can also carry one or more Int32, Int64, Date32, Decimal128 or UTF-8 string columns in any combination. The [buffered reader](../src/RePark/Operators/Joins/BufferedJoin.cs) keeps these additional shapes in Arrow only when the entire input and a worst-case index fit together within one fifth of the available query memory. It charges each batch for its owners, including columns dropped by a projection. The state row cap still applies.

For inner builds that can only use this buffer when fully resident, each step compares the charge for all retained batches with the narrow-row allowance for all rows so far. This lets a small final slice share the room left by earlier compact batches. A single large owner can still force fallback. Neither a prediction nor a future batch supplies credit. Direct spill writers and left outer joins still check each batch separately. The [Python regression test](../tests/joins/test_buffered_dimensions.py) ends a filtered build with a one-row slice and checks the same data with limits of 64 and 65 rows.

When the planner chooses the left input for an inner join, the same single-key buffer can keep the left input in Arrow. The physical build includes every left column, including the original `USING` key. The right input probes that build. Both the buffered path and ordinary staging restore logical column order and field metadata after matching. The decision still reports a left build. This does not change left outer joins.

The reader validates each non-null string separately before admitting a batch. Gathering Arrow bytes directly would otherwise preserve malformed UTF-8 that scalar staging decodes with replacement. On a failed check the partitioner consumes the accepted batches, the rejected batch and the rest of the original reader in order. Staging decides whether to spill. See the [native lifetime tests](../tests/RePark.Tests/BufferedDimensionJoinTests.cs), [installed Python comparisons](../tests/joins/test_buffered_dimensions.py) and [Q10 measurements](../tools/benchmarks/resident-dimension-joins.md).

A right input containing only one integer key can use the same buffer when `compact_key_join` is enabled. The [compact set](#unique-integer-keys) takes precedence when uniqueness is proven. Otherwise, the resident hash table keeps every matching build row, including duplicates across pages. Each duplicate contributes another copy of the matching probe row. The planner keeps its original reason. Disabling `compact_key_join` restores ordinary staging for key-only inner builds.

With batch probing enabled, a key-only build containing one integer and one decimal can use a typed two-column hash index. It keeps duplicate rows and compares exact coefficients. Null keys or failed admission return the complete prefix to ordinary staging.

A build batch with any null key hands off to ordinary staging so the planner still reports only usable build rows. A complete buffered build records `bufferedInnerJoinRows` and one spill decision. The probe uses the same integer comparisons and handles duplicates in build order. It reserves output rows and frames just as the staged path does. The option `arrow_join_spill=False` returns to scalar staging and also disables Arrow spill and replay.

When the typed right index cannot fit, a null-free integer key prefix with no payload or a single date or decimal payload may still stay in Arrow within the staging allowance. To avoid multiplying small IPC writes, every batch in the observed prefix must have at least 512 rows for direct staging. Once the observed prefix exceeds the row cap or its minimum scalar charge exceeds one fifth of the query memory limit, the partitioner can write it directly from Arrow. The byte test counts both copies of each key, the row array and the staging overhead. It assumes the payload is null. A single row cannot trigger this test. No estimate of future rows is used. The optional runtime filter sees the full prefix, including the first batch. If the proof fails, ordinary staging still decides whether to spill.

A large date or decimal build that exceeds the scalar staging limit may still fit a fixed-width index. With batch probing enabled, the [prefix reader](../src/RePark/Operators/Joins/BufferedJoin.cs) checks this option after observing more than 32,768 rows and up to 1,048,576. The [payload index](../src/RePark/Operators/Joins/IndexedJoinReplay.cs) stores one key lookup, a link per row to preserve duplicate order, and a single Arrow payload. The reservation includes 2,048 bytes plus 128 bytes per row while every buffered Arrow owner is still charged. The index and prefix must fit the same allowance as before. A late null key, row limit or failed reservation returns the full input to partitioning before any probe output. A successful in-memory index counts toward `bufferedInnerJoinRows`. Spill and replay counters remain specific to disk-backed joins.

### Filtering an oversized dimension

With spill enabled, an automatic inner join can use a [complete probe](../src/RePark/Operators/Joins/FilterDimensionBuild.cs) to filter an oversized right build on a single integer key. The probe must come from an earlier inner join. If a sparse payload read is available, the build still goes first so the reader can skip unneeded columns.

This requires runtime filters, batch probing, Arrow spill, at least 1,024 state rows and 32 MiB available. Two Parquet footer estimates qualify.

* An exact count above the row cap and at most twice the cap, with at least three supported payloads including a string.
* A filtered upper bound above the cap and at most six times the cap, with only the key projected and compact key joins enabled.

The retained probe must fit the row limit, one eighth of initially available memory and 16 MiB. Each additional batch must fit one quarter of currently available memory. Only a complete, nonempty probe can supply a Bloom filter. The join checks every survivor for equality and expands duplicate matches. If the probe is too large, the operator replays retained batches, the refused batch and the unread suffix of the same iterator. The [tests](../tests/RePark.Tests/FilterDimensionBuildTests.cs) cover both key widths, nulls, duplicates, sparse payloads, prefix refusal, cancellation and spill quota failure.

### Choosing the spill partition count

The [partition selector](../src/RePark/Operators/Joins/JoinPartitionLayout.cs) normally uses eight partitions. A right-side inner build can use 16, 24 or 32 once the buffered reader proves it must spill. This applies to one or two signed Int32 or Int64 keys with one Date32 or Decimal128 payload, with Arrow spilling and batch probing enabled. Both inputs use the same layout for the lifetime of the join.

- The planner needs an exact build row estimate. An unknown probe estimate still keeps the right build and can retain its known cost. Fixed-right planning skips estimates. Use eight partitions if the estimate is missing, smaller than the observed spill prefix or over thirty-two times the row cap.
- Use 16 partitions when the average fits the row cap and the checks below pass. If the build exceeds 16 times the cap, consider larger layouts only for a single integer key and one Date32 payload above 524,288 build rows. Other shapes and smaller builds over the 16-way limit stay at eight.
- Try 24 partitions if the average would leave at least 1/32 of the row cap free. For a cap of 32,768 rows this permits up to 761,856 build rows. If the estimate is higher or 24 fails the checks, try 32. Fall back to eight if neither qualifies. The [boundary and skew tests](../tests/RePark.Tests/BufferedInnerJoinTests.cs) exercise the cutoff, partial writes and late concentration.
- Estimate the size of an average partition by rounding its row count up. Charge the first pending row, its full key and the ordinary hash entry as the spill writer does. Consider expanding if the eight-way estimate exceeds a third of available memory even after releasing the prefix. For a single key, exceeding the row cap at eight also qualifies.
- The proposed estimate must fit both the row cap and the [payload index](#indexed-payload-replay) range. Check it against a third of remaining memory with the prefix still charged and space set aside for two 1 MiB pages and extra descriptors for both sides (16, 32 or 48 KiB at 16, 24 or 32 partitions).
- The pending batch must have at least 512 rows and no null keys. Route its first 512 keys using the proposed layout. Reject a layout if any bucket exceeds twice its expected sample count (more than 64, 42 or 32 rows respectively). The check can miss skew later in the input.
- The expanded layout multiplies the unsigned key hash by `0x9E3779B9` modulo 2³², then scales the result to the partition count using the high 32 bits of a 64-bit product. This preserves the previous routing for 16 and 32. This distributes strided integer keys that share low bits. The ordinary layout uses the low three bits. Runtime filters still use the original hash. Replay compares the full keys.

Iceberg scans without an exact count keep eight partitions. The [snapshot test](../tests/joins/test_adaptive_join_partitions.py) checks that a pinned join excludes a subsequent append and a fresh join sees it.

The extra descriptor reservation spans staging and replay. Per-batch selections, frames, indexes, output and disk writes are charged separately. Each proposed layout must reserve its descriptors before use. Actual counts and available memory still govern each replay. A large partition can fall back to bounded blocks even after expansion. A disk quota failure releases the runs and fails the query. The engine never restarts an input. Use `ORDER BY` when result order matters across keys.

See the [native boundary and cleanup tests](../tests/RePark.Tests/BufferedInnerJoinTests.cs), [Python skew cases](../tests/joins/test_adaptive_join_partitions.py), [row limit measurements](../tools/benchmarks/adaptive-join-partitions.md) and [memory limit measurements](../tools/benchmarks/join-memory-limits.md#choosing-partitions-by-replay-memory).

### Integer spill keys

For a spilled input with one or two Int32 or Int64 keys, the [partition reader](../src/RePark/Operators/Joins/JoinPartitionKeys.cs) uses Arrow values directly. It computes one hash for partition routing and runtime filtering. Integer width matters here. Widening a negative Int32 before hashing could send a match to a different partition from a row buffered before spill. Replay still checks complete keys, so hash collisions cannot introduce matches. Other key types and wider tuples use the scalar reader.

The [fixed-width partition writer](../src/RePark/Operators/Joins/JoinPartitionBuffers.cs) reads each column at its Arrow offset and copies selected rows before releasing the source batch. An all-null input column contributes only null slots. The [sliced date tests](../tests/RePark.Tests/BufferedInnerJoinTests.cs) cover full, mixed and all-null inputs in one join.

When the first column is the sole join key and the batch has no nulls, the writer can stage an Int32 or Int64 key and up to one fixed-width payload directly. It binds the Arrow spans once per batch. This path requires no active probe filter. It updates any build filter, preserves validity bits when an earlier batch contained nulls and shares the ordinary page limits and byte accounting. See the [staging CPU measurements](../tools/benchmarks/integer-staging-and-resident-filter.md#stage-cpu).

For wider batches the writer binds each fixed-width value buffer at its Arrow offset once and skips all-null buffers. It uses the same UTF-8 slice to count the retained characters and append short text. This avoids a second lookup on each accepted probe. See the [Q9 staging checks](../tools/benchmarks/compact-merge-and-filtered-scans.md#merge-and-staging-cpu).

The memory estimate for replay includes the same boxed values and key arrays as scalar staging. A batch can reuse a single payload estimate only when all columns have a supported fixed width and no nulls. Otherwise each selected row is charged separately.

`integerJoinPartitionRows` counts selected rows routed by this reader on both sides. It is a subset of `arrowJoinPartitionRows`. Neither counter includes the initial scalar buffer or rejected probes. Rows already staged count even if a later page write fails. Set `arrow_join_spill=False` to exercise scalar spill and compare the complete output. Both counters are zero in that mode.

## Ordering a chain of inner joins

In a chain such as `facts JOIN prices USING (id) JOIN regions USING (region)`, the join to regions can run first if facts already contains region. If prices supplies the region key, prices must run first. The binder validates every key, type and output name in the submitted order before considering alternatives. Each step keeps the logical left key and appends right payloads. A final Arrow view restores the submitted field order and metadata.

The optimizer keeps the leftmost input fixed and chooses among right inputs whose keys already exist. Outside the shared-index cases below, it moves the cheapest available input forward only when its estimated hash build cost is at least 25% lower than the next original input. It makes this decision afresh at each step. Chains longer than 32 joins retain their original order. The planner can reorder the leading inputs with known costs before the first unknown input. In memory, every right input in that prefix must fit the row cap. Explain reports `costed-prefix` when that changes the order. The unknown input and everything after it retain their positions except in the [shared grouped join](#filtering-a-grouped-join-on-both-sides) below. The optimizer never moves a join across a non-inner operation. This greedy rule can miss better plans, especially when a small table has many duplicate keys.

When the leftmost input is a semi join, its row bound can be much smaller than a later fact input. The planner preserves the submitted first step if that step can build the bounded left side within a quarter of configured memory. This avoids widening the subset through a payload join and then building the larger fact input. `joinOrders[].steps[].preservedSubsetProbe` reports the choice. The usual actual row and memory limits still apply. Set `reorder_joins=False` to retain submitted order throughout.

LIMIT caps a known input count. DISTINCT, semi and anti joins propagate upper bounds from their inputs. Without uniqueness evidence, each intermediate inner join can produce up to the product of the two input counts. An unrepresentable bound is reported as unknown. These bounds can be loose and are never used to omit rows or bypass resource checks.

```python
from repark_dotnet import Session

with Session() as s:
    facts = s.createDataFrame({"id": [1, 2, 3], "region": [4, 5, 4]})
    prices = s.createDataFrame({"id": range(100), "amount": range(100)})
    regions = s.createDataFrame({"region": [4], "name": ["West"]})
    query = facts.join(prices, "id").join(regions, "region")
    print(query.explain())
    print(query.profile()["joinOrders"])
```

Right inputs are numbered from one. Here the profile shows order `[2, 1]`. Each step includes `keys`, estimated `cost`, `outputRowsUpperBound` and the measured `outputRows`. A skipped step or a consumer that stops early can leave the measured count null. C# callers can use `relation.ExplainJoinPlan()` for the physical order and individual build choices. Explain reads metadata and does not execute the query.

## Filtering a grouped join on both sides

Consider a fact table joined first to filtered part keys and then to shipment totals on part and supplier. In a right-build plan the second join normally builds the shipment index before the engine sees the part keys. For this shape the planner can move the key-only join to the end. The index of qualifying parts then builds first. Both the fact table and the **completed** shipment groups can borrow the same index. The last join still expands duplicate matches.

The planner reports `filtered-group-keys` and order `[2, 1]` only for two consecutive inner joins with the following properties.

- The first input has an exact row count. The first right input projects one filtered Int32 or Int64 key without a uniqueness proof. Its Parquet footer gives an upper bound at most half the first input's rows. Its estimated build bytes fit the configured memory budget and the state-row limit can hold at least one quarter of the footer row bound. The latter check limits how much selectivity the planner assumes.
- The second right input is an uncosted aggregate, optionally projected. It either joins on two integer keys including the filtered key and carries one Decimal128 value, or joins on the filtered key alone with a uniqueness proof and carries one Decimal128 and one Int64 value. The latter shape includes totals with counts.
- Spill is enabled, the join strategy is automatic and join reordering, runtime filters, Arrow join spill, batch join probing and compact key joins are enabled.

An empty index still evaluates the aggregate so an unmatched decimal overflow remains visible. A partitioned key build never lends a partial index. The engine keeps the reordered joins and evaluates both inputs without that filter. Actual memory, row and spill limits still apply.

In this plan `canFilterInput=0` identifies the base input. The `joinChainFilterRows` and `joinChainFilterRejectedRows` totals include both the base and the grouped input. Compare the group's build row count in `spillJoinDecisions` with a run using `reorder_joins=False`. See [Q20 measurements](../tools/benchmarks/grouped-join-filters.md) for the change in spill and latency.

## Filtering a large two-key lookup

A similar plan can reduce partition writes when the second right input contains detail rows. For example, a filtered list of part keys can narrow both line items and a price lookup on part and supplier. The engine still checks **both** keys and emits all matching prices. It never infers uniqueness from a small index.

The planner reports `filtered-pair-keys` for a fully costed inner chain with the same fact, filtered first input and configuration limits as the grouped case. The second right input must have an exact Parquet footer count above the state-row cap and at least twice the key input's upper bound. It joins on two integer keys including the filtered key and carries a single Decimal128 value. A later single-key join on the same filtered key disables this rule.

When the planner would select the key projection, it selects the pair lookup first if still pending. The key projection adds no columns, so both keys are already available. Other ready joins can still move. A final view restores the logical column order. The original lookup cost remains visible in `joinOrders`, while the filtered build in `spillJoinDecisions` has only an upper bound. If the key index spills, the lookup sees all its usual rows. See the [Parquet tests](../tests/RePark.Tests/ParquetJoinFilterTests.cs) and [spill measurements](../tools/benchmarks/sparse-and-shared-join-filters.md#spill-and-memory).

## Filtering earlier inputs in a join chain

Consider `parts JOIN suppliers USING (supplier_id) JOIN nations USING (nation_id)` with a filter on nations. If the nation index is resident, the engine can use it while reading suppliers. Only suppliers with a matching nation enter the earlier join. The final join still emits every matching nation row, including duplicates.

This optimization applies to resident and spill-enabled inner chains of at most 32 joins. A later join must use a single Int32 or Int64 key introduced as a payload by an earlier right input. Each producer gets at most one such filter. The filter borrows the completed right-side index while the downstream join reads its probe. A spilled or reversed downstream build leaves the filter inactive. No additional key set is allocated.

A later filtered or unestimated input can also filter the leftmost input on a key that the leftmost input already contains. At most one index is borrowed per base key, from the last eligible join on that key. This path activates only after at least one earlier join, so it can reduce intermediate work. `canFilterInput=0` identifies this base-input candidate. An exact unfiltered input alone cannot enable this path.

The [chain filter](../src/RePark/Execution/JoinChainFilter.cs) can pass a null-free batch through unchanged when a dense integer index has every slot occupied. This fast path requires at least `batch_size` rows. It uses signed vector comparisons to check the key bounds for each batch and tests trailing keys individually. A miss or a null uses the existing row selection. Sparse indexes and dense indexes with holes always check membership. No batch predicts the next one. `vectorJoinProbeRows` includes positions examined by these vector checks. Set `vectorized_join_probe=False` to keep scalar selection.

Explain and `joinOrders` identify a candidate earlier input with `canFilterInput`. Profile totals `joinChainFilterRows` and `joinChainFilterRejectedRows` count logical input rows and rejections, including any early rejection. The earlier join's measured output can shrink even when the final result is unchanged. Disable both this optimization and spill Bloom filters with `runtime_join_filters=False`.

## Testing membership before gathering a filtered scan

Consider a date-filtered fact scan joined to suppliers, then to filtered regions. Regions can first narrow the suppliers. If the first join builds a complete, sparse index of the remaining suppliers, the fact scan can test its selected rows against that index **before** copying prices and other output columns. The date predicate still runs first. The join probes the survivors and emits every duplicate.

This path requires automatic joins with runtime filters, batch probes and sparse probes enabled. With spill disabled the scan can borrow an existing resident index. With spill enabled it requires Arrow join spill. Both paths wait for a complete build before lending a lookup. The predicate must be total. The first Parquet build must supply a key to a later lookup. If a later filtered Parquet lookup narrows an unfiltered first build, accept at most half as many distinct keys as the build had rows. If the first build itself has a filtered footer estimate, accept at most one eighth of the upper bound. The planner reports `canFilterInput=0` for a candidate even if the path stays inactive.

The fact scan borrows an existing sparse slot map or exact presence bitset. It does not allocate a second map. The chain filter totals include the rows tested after predicate evaluation. Other downstream filters still run after the scan. Dense lookups, swapped builds and active late materialization keep ordinary probing.

If this first build spills, an inner join can instead lend its [completed Bloom filter](../tools/benchmarks/early-spill-selection.md#execution-change) to the fact scan. The same limit then applies to all staged build rows, including duplicate keys. Misses can be dropped early. Staging checks every survivor, including cached rows, and replay compares the exact keys.

A separate optimization applies to [filtered right inputs](../tools/benchmarks/narrowing-filtered-builds.md#where-the-allocation-changed). If suppliers also have a total predicate, a resident sparse region index can narrow scattered supplier positions before the engine gathers the supplier columns. This uses an integer payload introduced by the right input. It excludes shared base keys and needs no estimate of the first build's selectivity. Contiguous predicate positions already allow a slice. The producer filter still verifies every returned batch, including cached rows. It copies short views when necessary to avoid retaining their parents in the build. Each early miss and each rechecked survivor contributes once to `joinChainFilterRows`.

Column aliases and projections remap the key to its source ordinal. The first reader of a shared Parquet scan records the full predicate mask. Later readers can narrow their own row positions after reading the mask. Cached output pages and the shared mask never change. See the [Q7 comparison](../tools/benchmarks/sparse-and-shared-join-filters.md#q7-selection).

## Selecting Parquet payloads with an inner join

An inner join chain can use an already complete right-side integer bitset to avoid decoding unrelated fact payloads. This requires runtime filters, late Parquet materialization, batch probes and sparse probes. The planner offers a base key at the last selective join on that key, including the first join when eligible. The filtered dimension must have a Parquet footer upper bound and at most one distinct non-null key per 64 rows in that bound. The bitset supplies exact membership. The ordinary join remains responsible for matching and expanding duplicates. Other active chain filters still run.

The [reader](../src/RePark/Storage/Parquet/ParquetPayloadRead.cs) handles unfiltered flat local files with multiple row groups, parallel readers, at least three projected columns and batches of at least 1,024 rows. It checks the physical mapping of each projected Int32, Int64 or Decimal128 column. Only Int32 and Int64 can drive selection. Swapped or spilled builds cannot supply that membership. Shared cached prefixes, grouped or coalesced reads, nested files, Iceberg and remote streams keep their existing paths.

Before reading keys, reserve scratch for all active lanes within one sixteenth of available query memory. If the reservation fails, read normally. A lane checks the first key batch of each group and switches to the ordinary projection on the same pinned file if more than one eighth match. Otherwise, each payload reader advances through positions in order, joining ranges whose selected indices differ by at most 256. Groups without matches never open a payload reader. The key is gathered from the original batch. The consumer owns its Arrow output independently of the reusable lane scratch.

Reader jobs publish separate profiles to the driver. Cancellation and early disposal drain pending jobs before the probe releases the bitset. See the [tests](../tests/RePark.Tests/ParquetJoinPayloadTests.cs), [profile counters](operations.md#selective-parquet-reads) and [Q8 and skew measurements](../tools/benchmarks/selective-join-payloads.md).

## Filtering before probe spill

When the chosen build fits in memory, the spill-capable join reads Arrow probe batches directly and gathers selected rows. A spilled inner or left-semi join can instead construct a Bloom filter from all non-null build keys. It tests probe keys before copying payloads to spill partitions. A definite miss can be dropped. Every potential match still receives an exact key comparison. Left outer and anti joins must preserve misses and skip this optimization.

The filter is optional under pressure. Each bitmap is at most 2 MiB. Reservations including overhead are limited to one sixty-fourth of configured memory and one sixteenth of remaining memory at allocation. Dense matches and saturated filters can add CPU cost with little savings. The profile sums `joinFilterProbeRows`, `joinFilterRejectedRows` and `joinFilterBytes` across active filters. The last field sums reservations over the query lifetime. Use `peakMemoryBytes` for simultaneous tracked state. Filtered rows have already been scanned, so file read counts can stay unchanged.

| Control | Python session | CLI options | C# EngineOptions |
| --- | --- | --- | --- |
| Keep submitted join order | `reorder_joins=False` | `reorderJoins: false` | `ReorderJoins = false` |
| Disable runtime join filters | `runtime_join_filters=False` | `runtimeJoinFilters: false` | `RuntimeJoinFilters = false` |
| Use scalar join spill | `arrow_join_spill=False` | `arrowJoinSpill: false` | `ArrowJoinSpill = false` |
| Fix inner build side | `join_strategy="build_right"` | `joinStrategy: "build_right"` | `JoinStrategy = JoinStrategy.BuildRight` |

These controls are independent. Use the [benchmark guide](../tools/benchmarks/README.md) to compare all four combinations of ordering and filtering on identical inputs.

## Filtering inputs before an inner join

Consider an inner join on product ID with this filter.

```sql
WHERE (quantity < 5 AND brand = 'A')
   OR (quantity = 8 AND brand = 'B')
```

Before the join, the engine can keep just quantities below 5 or equal to 8 on the left, and brands A or B on the right. A quantity of 8 paired with A still fails the original condition. The engine always reapplies that condition after joining, including for duplicate matches and nullable values.

The optimizer handles a filter directly above an inner equijoin of simple scans, direct column projections and simple filters. It validates the original expression and requires a complete filter mask that cannot raise a checked expression error. A conjunction can contribute just one term. A disjunction needs a necessary condition in every branch. A negation is eligible only when the entire negated expression is available on that input. Join chains, outer joins, computed projections and unsupported predicates keep their original evaluation path.

Use `Session(join_predicate_pushdown=False)` to disable this step. Compare `preJoinFilterRows` and `preJoinFilterRejectedRows` to see the number of input rows tested and eliminated across both sides. These counters are separate from the key membership tests measured by `joinFilterProbeRows`.

## Integer batch probes

For eligible single-key Int32 and Int64 inner joins, the probe can resolve a block of up to 256 keys before gathering payloads. A bounded direct lookup table accelerates dense key ranges. The spill path can also use typed hash lookups for sparse keys. The operator preserves duplicate match lists and excludes null keys. It charges the scratch space to the query and falls back when the budget is tight.

[Ordered integer indexes](../src/RePark/Operators/Joins/OrderedJoinBuffers.cs) can pass a returned array to a later query on another worker thread. There is one idle slot per role across both key widths. The limits are 4 MiB for single-key positions, 256 KiB for pair offsets, 64 KiB for pair lengths and 2 MiB for secondary keys. Only arrays of at least 16 KiB qualify. A request must match the same power-of-two size class and claim the array atomically. Misses use the runtime pool. Secondary keys are cleared on return. A new build clears the active positions or lengths before probing. Live indexes still require the original reservation. Budget for up to 6.3125 MiB of idle payload per process in addition to the runtime pool. See the [Q9 measurements](../tools/benchmarks/ordered-join-and-decimal-pages.md#q9-ordered-indexes).

A resident indexed inner join with one fixed-width payload can return a contiguous slice of the probe columns alongside the gathered payload. The entire parent buffer chain must fit the frame allowance after reserving the output header, payload and validity. A selection with gaps or repeated probe positions uses a gather. Disk replay always copies so output can outlive the input cursor.

Inspect `batchJoinProbeRows` for the number of probe positions resolved in blocks, including misses. A consumer that stops early can read just part of the final block. Set `batch_join_probe=False` to disable the optimization independently of predicate pushdown.

Resident joins with two Int32 or Int64 keys can keep both components in a typed value key, avoiding boxed key arrays. Inner joins resolve up to 256 key pairs before gathering payloads; either null component excludes the pair. Mixed Int32/Int64 components, duplicate matches, reversed builds and left outer joins retain their usual semantics. The probe scratch allocation uses the same bounded budget rule as single-key batching and falls back to typed scalar lookups when it cannot fit. Eligible spilled inner joins can also use typed pairs during [payload replay](#indexed-payload-replay). `batchJoinProbeRows` includes the pair blocks. Set `batch_join_probe=False` to retain the general composite-key path for comparison.

A resident composite key with one integer and one matching Decimal128 column can also use a typed lookup in either column order. The binder checks the decimal types, including scale, before the lookup compares signed coefficients. Null components never match. This path uses scalar probes and the same `batch_join_probe` control. It leaves spill execution unchanged.

When integer probe keys mostly fall outside a bounded build range, the probe can test subsequent blocks with SIMD. A block wholly outside that range needs no per-key lookup. A possible hit sends the block through the normal resolver, which still checks nulls, unoccupied slots and duplicates. Hardware without vector acceleration uses scalar lookups.

`vectorJoinProbeRows` counts positions examined by vector instructions. It can include a partial block before a scalar lookup resumes. Set `vectorized_join_probe=False` to disable this check while keeping the rest of the batched probe active. Run `python tools/benchmarks/join_probe.py --runs 7` with an installed wheel to compare a dense matching workload and a workload dominated by out-of-range keys. The benchmark alternates modes, checks counts and totals, and profiles both queries outside the timed iterations.

For sparse integer keys in a small domain, a two-byte index maps each possible key to a match list. Up to four 64-bit words mark the hits in a block. Inner joins can visit just those positions in order and still emit every duplicate build row. This path covers at most 65,536 slots, with a range smaller than 64 times the distinct key count, subject to available scratch memory. Wider domains retain hash lookups.

`sparseJoinProbeRows` counts positions resolved by this index. `sparseJoinProbeMisses` includes nulls, holes and keys outside its bounds. Set `sparse_join_probe=False` to disable the sparse index independently of dense lookups and SIMD checks.

### Parallel hash probes

With `execution_parallelism` above one, an eligible resident inner join can split a large probe batch across workers. The read-only index must contain at least 16,384 distinct Int32 or Int64 keys. Dense and compact sparse indexes retain priority. A batch needs at least 32,768 rows, so the default 8,192-row batches stay serial. For larger inputs try `Session(batch_size=131072, execution_parallelism=4)`.

The driver reserves up to 262,144 match positions per block, reducing the block size when memory is tight. Workers read disjoint stripes and store only matching positions and payload references in private buffers. After they join, the driver emits matching probe rows in their original order and preserves every duplicate build row. Small batches, unsupported joins and insufficient headroom retain serial processing. Disk replay keeps its own bounded lookup path.

`parallelJoinProbeRows` counts positions resolved in parallel blocks. `maxJoinProbeWorkers` records the largest worker count requested for a block. Set `parallel_join_probe=False` to disable this path independently. Disabling `batch_join_probe` also disables it.

## Unique integer keys

For an inner join on a unique key, each row on the other side can match at most once. A fact table with six rows joined to a grouped dimension therefore has an output bound of six, even if the dimension has no cardinality estimate. If both sides have unique join keys, the smaller known row bound applies. This proof also works when a composite join includes the known unique column.

The planner tracks that guarantee through direct aliases, filters, limits and joins that cannot multiply the relevant rows. It discards the guarantee when a projection drops the key or a join can multiply it. An upper bound alone supplies neither an exact count nor a byte estimate. Compare `joinOrders[].steps[].outputRowsUpperBound` with `outputRows` after a full execution. Set `unique_join_bounds=False` to disable the tighter bounds and their propagation through joins.

A spill-enabled inner join can use a compact set when the right input contains only a single Int32 or Int64 join key. A single-column grouping or DISTINCT must establish uniqueness. Filters and direct aliases can preserve that proof. Dropping part of a composite key, projecting a count or computing a new expression cannot establish it. Input statistics never establish uniqueness.

The planner must choose the right side for the build. Automatic plans report `reason=unique-key` for this choice. The probe keeps all qualifying left rows, including duplicates, in their original column order. Null keys never match.

With spill enabled, a left semi or left anti join on a single Int32 or Int64 key can also use the compact set when the build contains only that key. These joins need only the presence or absence of a non-null value. Duplicate keys therefore consume one slot, including duplicates seen when the set is full. A null probe never matches. The semi join drops it and the anti join keeps it. Neither join multiplies the probe rows. The probe reserves selected rows and output buffers against the shared memory budget even when the set fits. An inner join still needs a uniqueness proof to use the set. Without that proof a [buffered build](#keeping-an-inner-join-in-arrow) can retain every duplicate instead.

If a new distinct key does not fit, the set contributes one copy of each retained key to the partitions. The remaining input can contain duplicates, including earlier keys. The partition reader uses the existing semi or anti logic and never assumes that this combined input is unique. The compact build counters below cover these joins as well as unique inner joins.

The set starts as a hash table and stores zero separately. For a proven unique inner build, the first growth past 1,024 slots checks all 768 occupied slots and the incoming nonzero key. If they fit within 32,768 consecutive integer values, the engine switches to an exact bitmap starting at the smallest observed nonzero key. Each set bit represents one key. Missing values within the range still miss. Signed keys can span zero and include either integer extreme.

The bitmap can double to cover a higher key when the new capacity requires at most one 64-bit word per retained key. A nonzero key below the base, a wider gap or a failed density check triggers a return to hashing for the rest of the build. Semi and anti joins keep the hash representation. [Spilled unique partitions](#compact-spill-replay) make a separate decision after reserving their replay table.

The set respects the state-row limit and keeps its steady allocation within a third of the available budget at each growth decision. Both arrays are charged during growth and representation changes. If the next key cannot fit, the engine writes the retained keys to the regular Arrow partitions and continues from that key in the same input stream. For an inner join, inspect `buildSpilled` and `buildRows` on the completed build decision. A uniqueness proof alone does not establish that the set will fit.

All three compact probes reserve selected rows and output frames against the shared budget. A wide selected row can exceed the memory limit even when every build key fits. The engine releases the set and output reservations on refusal, cancellation and early close.

`compactKeyBuildRows` and `compactKeyProbeRows` count non-null keys retained and probe rows examined by completed in-memory builds. `compactBitmapBuildRows` counts the subset of retained keys in builds that finished in bitmap form, including zero if present. A build that returned to hashing contributes zero to this subset. A build that switches to partitions contributes zero to all three. Set `compact_key_join=False` to compare with standard partitioning. Disabling Arrow join spill also disables this optimization.


### A buffered left prefix

For a spill-enabled membership test, the engine can hold a small left input and mark its matching keys as it reads the right input. This applies to eligible semi and anti joins and to an inner join when the right side is a single proven-unique integer key. Usually this uses up to a quarter of the state rows. An inner join on a single unique integer key from a [filtered distinct count](../tools/benchmarks/filtered-count-join.md) can use up to half the rows. Each left row needs at most one distinct lookup entry. For a prefix above the ordinary limit the engine consumes the complete grouped input, even after matching every left key, so errors in its remaining rows are visible.

Both forms stop at 262,144 left rows and a quarter of available tracked memory, capped at 64 MiB.

If the whole grouped input must be read, an enabled runtime filter can reject a count-qualified key before staging it. This needs a complete left prefix and one projected Int32 or Int64 grouping key. The [count reducer](../src/RePark/Operators/Distinct/DistinctCount.Integer.cs) borrows read-only membership for that execution. A null key cannot match. The join still checks every emitted key and marks matches itself. A partial left prefix never filters the right input. Consumers that can stop early keep their existing batch boundaries and error behavior.

When the left input exceeds that allowance the [join](../src/RePark/Operators/Joins/LeftExistenceJoin.cs) drops its lookup and builds the right side. It retains the left batches, including the batch that triggered fallback, and resumes the original cursor after replay. Shared buffers count once and remain charged until the last buffered view transfers. The pending data must fit the overall query memory limit even when the right side spills. The [lifetime checks](../tools/benchmarks/membership-prefix-ownership.md) cover an empty right build, failures, cancellation, early disposal and normal replay.

### Reading bounded Arrow partitions

Compact, counted and indexed spill joins copy the keys, payload and output that survive a cursor advance. Their [partition reader](../src/RePark/Operators/Joins/JoinRunReader.cs) can borrow one pooled byte array for a complete immutable IPC run. It reserves the existing frame budget first. The file must be at most 512 KiB. Its rounded capacity plus 4 KiB for the reader must fit the reserved frame. Small buffers use the shared pool's power-of-two sizes. Above 128 KiB the reader rounds up in 64 KiB steps. It uses the shared pool for power-of-two sizes and can retain one cleared array at each intermediate size of 192, 320, 384 and 448 KiB. These four slots add at most 1.3125 MiB of idle capacity per process. The reader checks actual rental size again before reading. Oversized runs and rentals use the existing 32 KiB streaming reader.

Batches can refer directly to the borrowed file bytes. Each consumer must finish with a batch before advancing. The iterator closes the reader and returns the cleared buffer on completion, early exit, cancellation or error. Readers whose consumers can retain slices stay on the streaming path. Idle arrays in the .NET pool can outlive the query. The tracked reservation covers the live buffer, while process RSS also includes idle arrays.

### Compact spill replay

A partition of proven unique integer keys may fit in memory even when the whole build spills. For partitions admitted by the ordinary in-memory replay limits, the engine can construct an exact compact set directly from Arrow columns. It reserves space for a probe frame before building the set. If the set cannot be completed, the original runs are still intact and ordinary replay starts before any rows have been emitted. Oversized partitions retain the existing bounded replay order.

For a proven-unique partition, a row-count hint can pre-size the [compact table](../src/RePark/Operators/Joins/CompactJoinKeySet.cs). Hints for 4,096 through 32,768 slots can borrow a cleared array from the shared .NET pool after the normal reservation succeeds. The rental must match the exact slot count. Otherwise it goes back and the set allocates the requested capacity. Growth or disposal returns the cleared array. The resource account covers the live table. The runtime pool can retain idle arrays after the query completes. See the [Q21 replay measurements](../tools/benchmarks/replay-tables-and-fixed-width-gathers.md#q21-compact-replay).

The 16,384- and 32,768-word rentals can start as a bitmap based at zero. The first non-null frame must have at least 64 rows and fit the remaining row limit. Each directly inserted frame must fit in the word count and contain only keys from zero through 64 times that count minus one. The set checks the entire frame before writing any bits. A later key outside the range takes the usual incremental growth path with the previous set still charged. See the [bitmap admission measurements](../tools/benchmarks/decimal-ranges-and-join-replay.md#compact-replay).

For a hash table, a non-null replay batch can insert directly when all rows fit both the remaining row limit and the current table at three-quarter load. The check assumes every incoming key needs a slot. Zero still has its own flag. A repeated key still fails the uniqueness check. Nullable batches and batches that might need growth use the incremental path.

`compactReplayBuildRows` and `compactReplayProbeRows` count keys and probes processed by successful compact replays. These counters cover only sets with a uniqueness proof.

A spilled inner join with one Int32 or Int64 build key and no payload can also [count matches per key](../src/RePark/Operators/Joins/CompactJoinReplay.cs) without a uniqueness proof. Every duplicate produces another copy of the same probe row. The engine builds the complete count dictionary before reading any probe row, preserves probe order within each partition and gathers independent Arrow output. `countedReplayBuildRows` counts build rows represented by the dictionary, including duplicates.

This requires `compact_key_join`, Arrow spill and compact replay. The ordinary partition row and memory checks apply first. For a build partition of 512 through 131,072 rows the engine must reserve 2,048 bytes plus 128 bytes per row before building the dictionary. A declined index keeps ordinary replay. Sequential counted partitions in the same join can reuse the dictionary after clearing it. The next partition must independently qualify and the allocated capacity must be between one and two slots per incoming row. Otherwise the replay releases the previous reservation before trying the next path. This dictionary stores counts only, so it does not contribute to the payload-specific `reusedJoinIndexRows` counter. An oversized partition keeps the bounded block algorithm. See the [skew and selectivity comparison](../tools/benchmarks/bounded-join-replay.md#probe-selectivity-and-skew).

Set `compact_join_replay=False` to disable both compact replay paths while keeping staging unchanged.

### Packing small probe batches

A spilled join can turn one probe batch into up to thirty-two small Arrow IPC pages. A second spilled join can split those pages again. Once the build has spilled, the inner join can combine small incoming probe batches before partitioning. This keeps input order, applies the same runtime filter and writes the same keys to each partition. The number and boundaries of batches can change. Use `ORDER BY` for a defined result order.

- This requires Arrow join spill, flat supported columns other than the null type, a batch size of at least 512, at least 4,096 state rows and at least 4 MiB of available tracked memory when staging starts.
- Limit each group to 64 input batches and the smallest of 4,096 rows, the batch size and one eighth of the state-row limit. Only inputs at most half that row target are eligible.
- Charge retained source buffers, including parents of slices, and a separate copy allowance for each projected column. The reservation is limited to 2 MiB and one thirty-second of available memory including the existing reservation. When an input does not fit, drain earlier inputs and partition that input directly.

`packedJoinProbeRows` counts rows in successfully combined batches before runtime filtering. `joinProbeBatchesSaved` counts the reduction in input batches to the partitioner. Neither counter measures the number of IPC writes. `arrow_join_spill=False` selects the scalar spill implementation and disables both packing and indexed replay.

A lookup with a single Int32 or Int64 key and one Date32 payload can [stage probe rows directly](../src/RePark/Operators/Joins/JoinProbePacking.cs) when one non-key UTF-8 column accompanies supported fixed-width columns. The [partition buffers](../src/RePark/Operators/Joins/JoinPartitionBuffers.cs) reserve offsets and up to 32 bytes of text per row. The combined text staging budget scales with partition count at 64 KiB per partition. It tops out at 2 MiB and one sixteenth of available tracked memory. The state-row limit still applies across all partitions. The original frame and replay checks still apply. Direct staging avoids a concatenated copy and does not increment the packing counters.

Before staging any row from a batch the driver checks its sliced UTF-8 offsets. If any value exceeds 32 bytes, it flushes previous pages in order, releases the buffers and sends the whole batch and later batches through general packing. The [probe loop](../tools/benchmarks/compact-page-and-width-checks.md#driver-cpu) binds the offset view and the original byte buffer once per batch. The offsets already include the slice prefix. Each valid text range supplies both the UTF-16 character count for memory accounting and the UTF-8 bytes for the page. Null, empty and multibyte values retain independent validity and byte offsets. The private writer consumes every page synchronously before that partition reuses its storage.

### Indexed payload replay

For an inner join partition admitted by the normal replay row and byte limits, the engine can retain a single fixed-width Arrow payload column. It indexes one or two Int32 or Int64 keys. While keys are unique, a lookup returns the payload position directly. On the first repeated key, the [index](../src/RePark/Operators/Joins/IndexedJoinReplay.cs) initializes links for all preceding positions and extends the matching chain in build order. This works even when the first duplicate occurs in the final batch. The reservation covers a full link array from the start. The gathered output owns its buffers after the reader advances. No uniqueness proof is required.

When a spilled inner join can reuse its payload buffers, a [strided probe](../src/RePark/Operators/Joins/StridedJoinProbe.cs) checks for one ascending Int32 or Int64 key with a power-of-two step. It verifies the signed end bound and every key across all pages. For a complete sequence the engine computes the payload row from the offset and rejects gaps, null probes and values outside the verified interval. The original memory reservation remains in force.

A short initial page, nullable values, a duplicate, a changed step or a gap sends the partition through the ordinary dictionary. The reader reconstructs only the proven prefix and processes the failing page in full, including duplicate links. No probe row is emitted before the build finishes. The profile reports the subset of indexed rows that avoided hashing in `stridedJoinBuildRows`. These can also count toward `reusedJoinIndexRows` when the payload storage is reused. See the [signed bounds and late fallback tests](../tests/RePark.Tests/StridedJoinReplayTests.cs).

For unique keys, the [output builder](../src/RePark/Operators/Joins/JoinProbe.cs) can append each complete block of 32 to 256 matches within a larger frame. It checks all handles and reserves the additional row and selection storage before appending. A block with a missing key or insufficient output space still uses individual appends. Later complete blocks remain eligible. The selection records any gaps so a contiguous buffer copy cannot silently include a missed row.

The usual build partition range is 512 through 65,536 rows. The upper bound is 262,144 rows for one integer key with a Date32 payload and 131,072 for two integer keys with one Decimal128 payload. These wider limits apply only to actual partitions after ordinary hash replay admission. They do not change the partition layout or the memory and state-row caps. Supported payloads are Int32, Int64, Float32, Float64, Date32, Timestamp and Decimal128. The driver reserves 2,048 bytes plus 128 bytes per build row for the dictionary, positions, payload and validity. Frame and output reservations remain separate. If this admission fails, the engine uses ordinary replay before emitting a row. Oversized partitions keep the bounded block algorithm.

A [spilled left join](../src/RePark/Operators/Joins/LeftJoinReplay.cs) can index 512 through 262,144 build rows per partition with one Int32 or Int64 key and one Int32 or Int64 payload. The partition must first qualify for ordinary replay under the row and byte limits. The index keeps one tail position per distinct key. Each row occupies one slot holding its Arrow page, row position and a link to the next match. Following links from the first match through the tail preserves input order even when one key spans many pages. The index and retained pages must fit the partition's one-third replay allowance after reserving space for the largest input frames. If a page would exceed the allowance, the reader disposes the partial index and reopens the same partition for ordinary replay before probing. The output owns its gathered values, including nulls for misses. Left joins build a fresh index for each eligible partition and contribute zero to `reusedJoinIndexRows`. The [replay tests](../tests/RePark.Tests/LeftJoinReplayTests.cs) exercise fallback, duplicate order, cancellation, quota failures and the lifetime of output batches.

`indexedJoinBuildRows` counts indexed build rows across all eligible partitions. Set `batch_join_probe=False` to disable both payload indexes and batch probing. Eligible inner joins can still pack the probe. The separate `compact_join_replay` switch controls [integer joins without a payload](#compact-spill-replay). The [0.95 measurements](../tools/benchmarks/join-replay.md) include examples of both replay paths and the cost of smaller IPC pages.

A spilled inner join replays partitions sequentially. It can reuse the dictionary, duplicate links, payload bytes and validity bitmap from a completed partition. With one execution worker and one Parquet reader, all eligible partition sizes can use this storage. With parallel readers or workers, reuse is available for 24- and 32-partition Date32 lookups and for smaller date layouts when every nonempty probe batch used [direct text staging](#packing-small-probe-batches). If a smaller layout falls back to packing, the usual size rule applies. Under that rule every build partition must contain more than 65,536 rows. An empty partition fails the rule.

Storage stays local to that one join. Each partition still reads its own keys and rebuilds all matches. Before refilling, the reader clears the dictionary. It writes every link and value before use, zeros null slots and initializes the validity bitmap on the first null. Output gathers its own values, so another partition can fill the arrays even when a caller holds an earlier result.

The [replay loop](../src/RePark/Operators/Joins/JoinSpill.cs) counts the previous reservation as reclaimable when checking the next partition. It checks the actual row count, estimated bytes and both frame sizes again. An ineligible partition releases the old storage before falling back. The [buffer allocator](../src/RePark/Operators/Joins/IndexedJoinReplay.cs) looks at the build partition counts and can size the arrays up to 25% above the current count, within the state row limit. Reuse requires capacity between the new row count and that count plus 25%. Both a larger partition and a much smaller one require fresh storage. The conservative estimate of 93 bytes per slot including dictionary slack fits within the existing 128 bytes per row even at the upper boundary.

The profile's `reusedJoinIndexRows` is the portion of `indexedJoinBuildRows` rebuilt in existing buffers. A first allocation contributes zero. In-memory builds, membership sets, key counts and oversized block replay also contribute zero. See the [capacity, ownership and cancellation tests](../tests/RePark.Tests/ArrowJoinSpillTests.cs) and measured allocation savings for [one worker](../tools/benchmarks/join-index-buffers.md) and [large partitions with four workers](../tools/benchmarks/spill-reuse-and-scaling.md#six-million-line-items).
