# Repark .NET delivery plan

**Query performance is a priority in every release.** Our long-term goal is to build the fastest analytical query engine on a garbage-collected runtime. Measure how quickly people get a correct answer from Python and how much CPU, memory and disk the engine uses to deliver it. Publish comparisons for named workloads, engines and machines.

Correct answers, bounded resources, cancellation and safe Iceberg commits take precedence over speed. After fixing regressions in those guarantees, prioritize the largest reproducible end-to-end cost alongside the next compatibility milestone. Give each release a measured performance objective and report the outcome, including experiments that we decide to drop.

Start with the [current performance priorities](#analytical-execution-after-098) and the [Spark](spark-integration-plan.md) and [Iceberg](iceberg-integration-plan.md) backlogs. Continue trusted batch pilots and disposable shadow outputs. Hold unattended write promotion until the [recovery and qualification gates](#production-qualification) pass for the workload. Keep [mixed-version writes disabled](iceberg-recovery.md#upgrade-or-roll-back-local-writers).

The [0.86 recovery work](iceberg-integration-plan.md#086-operation-identity-and-rest-recovery) protects local reservations and exposes versioned REST upload evidence. The [0.87 performance work](#087-analytical-execution) covers decimal aggregation and distinct pairs. The [0.88 REST comparison](iceberg-selective-merge.md) covers sparse updates and identity partition moves.

## Analytical execution after 0.98

Prioritize Spark SQL latency and memory use on the C# Arrow engine. Start from the [direct comparison with 0.98](../benchmarks/analytical-stack.md) for the combined effect. Use the [individual studies](../benchmarks/README.md#inner-joins-and-analytical-queries) to trace a change to an operator. Generated queries provide local performance evidence only. The workload qualification and Iceberg recovery requirements still apply.

1. **Check four-worker latency and memory together.** Start with the [Q15 and Q16 comparison](../benchmarks/repeated-sums-and-sort.md). Both queries ran faster at two scales with spill enabled. The next measurements should separate the following costs.

   - **Q16 sorting.** Measure copying rows into the sort buffer and constructing Arrow output separately. Comparing common integer and text keys directly reduced time in the distinct aggregation. At SF 0.25 the final sort varied across runs and peak worker memory rose.
   - **Q15 grouping.** The reducer now updates shards directly for [windows below 512 rows](../benchmarks/short-aggregate-windows.md) and reuses completed decimal groups on identical filtered scans. Recheck the memory-only path on quiet cores. Keep [cancellation, input replacement, overflow and quota refusal](../tests/QEngine.Tests/ParquetAggregateReuseTests.cs) covered when expanding reuse.
   - **Parquet scans.** The [filtered Parquet study](../benchmarks/filtered-parquet-reads.md) reduced Q19 warm time by 28.0% with spill enabled and 38.3% with spill disabled. Peak worker memory rose in both full runs. Vary the number of queued batches for one and four readers. Measure native memory, time to first batch and throughput on Q12 and Q19.
   - **Regression checks.** Repeat the [default suite checks](../benchmarks/integer-pair-input.md#all-22-queries) on a dedicated host. Q2, Q10, Q13 and Q16 through Q19 ran slower in both orders of two comparisons. Q10 added 8.78 ms in the quieter run before the [dimension join change](../benchmarks/resident-dimension-joins.md). The [adaptive comparisons](../benchmarks/adaptive-join-partitions.md#all-22-queries) flagged Q13 and Q18. Q13 changed direction on the [next default repeat](../benchmarks/join-index-buffers.md#all-22-queries). Q1 and Q18 slowed in both orders of both default runs, and Q2 slowed in both tight comparisons. None reused index storage in those runs. The [final suite](../benchmarks/join-index-buffers.md#all-22-queries-on-c) flagged Q14 at every setting. In the [individual Q1 and Q20 checks](../benchmarks/join-index-buffers.md#checking-q20-and-q1-separately) only Q1 reproduced the slowdown. Recheck Q1 and Q14 on a dedicated host. Retain [Q9 and Q21](../benchmarks/filtered-parquet-reads.md#rechecking-slower-queries) as join controls. Compare the channel handoff and join costs separately. Keep [Q17 and Q18](../benchmarks/decimal-group-runs.md) as controls for the grouping cutoff and retain the [Q2 and Q10 checks](../benchmarks/decimal-group-runs.md#checking-q2-and-q10). With spill disabled Q2 was slower in both orders across three comparisons. The last difference was only 0.67 ms. Measure it on a quiet host with an unchanged wheel as a control.

2. **Reduce block replay and distinct-count costs.** The [bounded join study](../benchmarks/bounded-join-replay.md) measured direct Arrow staging and replay of key-only inner joins with per-key counts. With one worker, 64 MiB and 32,768 state rows, warm medians fell 14.0% on Q9 and 20.6% on Q21 at SF 0.1. Four workers were slower than one on both builds.

   - **Q9.** The [adaptive spill comparison](../benchmarks/adaptive-join-partitions.md) moved all 375,000 orders into indexed replay at SF 0.25 under tight limits. Warm time fell 27.5% with one worker and 22.5% with four. Four workers still took 872 ms versus 715 ms with one. The [index buffer study](../benchmarks/join-index-buffers.md) cut managed allocation by about 23 MB at SF 0.25 with a single worker. Keep reuse limited to one execution worker and one Parquet reader. Three of four comparisons at four workers slowed with reuse enabled. Repeat on a dedicated host before reconsidering that limit. With execution parallelism fixed at four, [one Parquet reader](../benchmarks/join-index-buffers.md#parquet-reader-count) had the lowest warm median on both passes. Raising the reader count to four added about 85 MiB to the worker peak. Measure the lifetime of decoded pages and separate reader waits, GC pauses and per-thread CPU during the join chain. Measure the effect of combining IPC writes on file operations and tracked memory. Retain Q9 at both scales and Q21 as a control without payload indexes. Retain the [skew and selectivity controls](../benchmarks/bounded-join-replay.md#probe-selectivity-and-skew), especially the case where no subdivision can separate a repeated key.
   - **Q21.** The [integer pair study](../benchmarks/integer-pair-input.md) reproduced the earlier slowdown, then measured a 21.4% reduction at default limits with one worker. Under tight limits warm time fell 14.9% with unchanged spill volume. The two distinct counts and the join chain now take about the same time in that profile. Separate pair sorting, narrow spill writes and replay reads. Inspect the cost of the two scans and compact join output reservations at SF 0.25. Check four-worker scheduling and the higher worker peak under tight limits. Preserve duplicate order, exact counts, cleanup and fallback on refusal.

3. **Check join memory at larger scales.** The [SF 0.25 sweep](../benchmarks/join-memory-limits.md) found Q9 resident at 256 MiB. Orders spilled at 192 MiB and partsupp also spilled at 128 MiB. Check those transitions at larger scales. Count all [resident indexes](../benchmarks/resident-payload-index.md) and retained Arrow buffers together. Exercise [date partitions](../benchmarks/date-partition-replay.md) on both sides of the index limit. Report worker memory, peak tracked state, writes and cold and warm latency together. At the [default limits](../benchmarks/adaptive-join-partitions.md#cost-of-replay) Q9 stayed resident with almost identical warm latency, but peak worker memory rose 23.39 MiB. The [additional measurements](../benchmarks/join-index-buffers.md#worker-costs) show why this needs more samples. Compare memory across multiple worker lifetimes and separate retained native pages from tracked query state.
4. **Profile the default one-worker path.** Q9, Q10 and Q1 each exceeded the reference by more than 150 ms at SF 0.1 in the earlier comparison. Use the [per-query profiles](../benchmarks/analytical-stack.md#where-the-most-time-remains) to reassess priorities after each change. Compare time to the first Arrow batch with conversion to Python objects.

   - **Q9 and Q13.** Q9 remains the largest default gap to DuckDB. Neither [probe accounting experiment](../benchmarks/join-memory-limits.md#q9-probe-accounting) cleared all matched controls. Both [initial Q13 prototypes](../benchmarks/indexed-left-replay.md) shortened left join replay but slowed Q9 under tight limits. A [separate left iterator](../benchmarks/isolated-left-replay.md) recovered Q9 and cut tight Q13 warm time by 42.8–48.1%. Default Q5 slowed in all eight short-session pairs. Keep the existing implementation. On a quiet host, isolate the shared payload builder change from the new iterator. Start with default Q5 and tight Q9 in short and repeated sessions.
   - **Q10.** The [31-action comparison](../benchmarks/q10-session-length.md) found 15.5% and 17.6% lower total time with four workers despite mixed first repeats. Keep the runtime defaults. Profile scalar partition replay for the [37,500-row customer table](../benchmarks/join-memory-limits.md) at 64 MiB. It spilled even with a million-row cap.
   - **Q1.** The [decimal projection comparison](../benchmarks/decimal-arguments.md) reduced warm time by 29.6% and 33.4% with default limits. Keep the normal .NET runtime settings. Separate scan and filter time from decimal reduction in long sessions.
   - **Regression checks.** Include [Q2, Q4, Q5, Q8 and Q9](../benchmarks/left-replay-controls.md#follow-up-on-the-suite-losses) in the first comparison of any left replay change. Keep [Q4, Q12, Q15 and Q19](../benchmarks/resident-dimension-joins.md#checking-q4-q12-q14-q15-q19-and-q21) in the next comparison. Recheck the [earlier slowdowns](../benchmarks/decimal-arguments.md#all-22-queries) on dedicated cores, starting with Q7 and Q16 with spill disabled, Q7 and Q8 under tight limits, and Q11 and Q18 at defaults. Use an unchanged wheel to estimate variation.

Keep the 22-query comparisons local. Require matching inputs and answers, duplicate and null handling, coverage of refused reservations, cancellation and cleanup, and a repeat on different cores. Keep the existing row, memory and spill limits in every baseline comparison.

## 0.89–0.93 targets and evidence

These numbers identify engineering milestones. The development wheel still reports 0.88.0. Identify a tested build by its source revision and wheel digest. The [individual studies](../benchmarks/README.md#inner-joins-and-analytical-queries) record the workloads, limits and regressions behind each decision.

| Target | Query engine evidence | Python, Spark and release work |
| --- | --- | --- |
| **0.89** | The [filtered decimal study](../benchmarks/q1-filtered-groups.md) compares Q1 with the installed 0.88 baseline. Worker profiles include allocation and GC measurements. | Audit Repark and PySpark signatures, types, defaults, errors and side effects. Recheck the six generated order queries. Link results to the runner, wheel, fixture and exclusions. Test a minimal install at the declared Python and PyArrow floor. |
| **0.90** | The [startup study](../benchmarks/q20-pair-groups.md) separates startup, first batch and warm execution. | [Repark-style SQL](spark-batch.md#repark-style-sql) shares session ownership and execution with the Spark façade. Check view visibility, worker reuse and cleanup for implicit sessions, explicit `stop()` and context managers. |
| **0.91** | The [Q1 and Q21 follow-up](../benchmarks/q1-q21-followup.md) measures typed aggregation and distinct counts. | Verify scalar queries without `FROM`, division, decimal literals, casts, nulls, overflow and errors against the pinned Spark profiles. |
| **0.92** | The [operator study](../benchmarks/operator-profiles.md) covers joins, grouping, distinct counts, sorting, ranking windows and spill. | Check [session profiles](spark-batch.md#explicit-session-profiles), catalog isolation and configuration precedence. Measure Arrow, Polars and pandas conversion separately. |
| **0.93** | The [UTF-8 study](../benchmarks/utf8-search.md) compares single-threaded, parallel, constrained-memory and concurrent loads. | Check shared behavior against pinned Spark and Rust Repark builds. Document migration differences and verify installation, recovery and rollback for supported profiles. |

### One SQL dialect

Both the PySpark-style and Repark-style interfaces target the same supported **Spark SQL** subset. Keep one C# parser, binder, optimizer, executor and Iceberg implementation. Python builds typed requests and validates results. Module-level `sql()` uses the same SQL rules as an explicit session. Preserve existing `qengine` imports and document any behavior changes before migration.

Use stock Spark as the reference for supported SQL semantics, with version and settings recorded. Use Rust Repark to check API ergonomics and shared behavior. Its separate native ANSI SQL semantics are outside this plan. For example, test that integer `5 / 2` produces `2.5` through both interfaces. Spark ANSI mode remains a Spark setting. Declare unsupported operations explicitly and keep the runtime free of PyIceberg and Rust Repark dependencies.

## Performance decisions

### First optimization for 0.89

In [two 0.88 baseline runs](../benchmarks/tpch.md#088-baseline-for-optimization-planning), Q1 had the largest warm-time gap to DuckDB. Almost 99% of rows passed the filter. The [0.89 comparison](../benchmarks/q1-filtered-groups.md) measured a drop from 198.5 to 158.7 ms for warm Q1 on generated SF 0.1 inputs. The warm total across 22 queries fell only 0.6% and the cold total rose 1.0%. Recheck the dominant cost on each new baseline.

### How to choose and verify changes

1. Run the [22-query Parquet comparison](../benchmarks/tpch.md#separating-startup-scanning-and-materialization) on the installed baseline and candidate wheels. Start at scale factor 0.1 with one thread and spill disabled. Repeat the baseline on the same quiet host to measure noise. Recheck the [earlier results](#inputs-to-the-plan) before assuming that the same queries still dominate.
2. Rank warm queries by the extra milliseconds they take versus DuckDB on the same input. Rank cold starts separately. Use [operator self time and allocations](operations.md#find-expensive-aggregate-stages) to locate the largest costs. When workload frequencies are known, weight each cost by its invocation count. Separate worker startup, scanning, computation, transport and Python conversion before choosing a change.
3. Record a hypothesis, affected queries, expected resource trade-off and success criterion before tuning. Compare the candidate with the same installed baseline in both execution orders. Check an unaffected workload and a case that forces the general path. Run the full 22-query suite before a release performance claim.
4. Keep a faster path when its gain exceeds baseline variation in both orders and the complete result matches. Investigate repeatable losses on individual queries even when the suite improves. For a memory or spill optimization, state the latency trade-off. Drop inconclusive optimizations and retain the findings.

### What to measure

| Workload | Measurements and comparisons |
| --- | --- |
| Analytical SQL | Use the [report comparator](../benchmarks/compare-tpch.md) for each query's cold and warm medians, variance, typed results and resource peaks. Report first-batch and complete-result times separately. Add larger spill-enabled runs under fixed limits. |
| Managed runtime and native peers | Start with the [five-engine grouped workload](../benchmarks/README.md#five-engine-grouped-comparison). Compare Classic Spark on the JVM as a managed-runtime peer. Use DuckDB, Polars and Rust Repark as additional references. Record versions, native components, thread budgets, setup and result boundaries. Extend to common joins and scans before making broader claims. |
| .NET memory and GC | Record opt-in whole-worker measurements for allocated bytes per input row, Gen 0/1/2 collections, pause duration and large object heap growth. Today's `selfAllocatedBytes` covers only the driving thread. Measure process-tree peak RSS, accounted state and native Arrow buffers separately. Mark missing counters as unavailable. |
| Scale and concurrency | Measure [join and spill behavior](../benchmarks/README.md#inner-joins-and-analytical-queries), [out-of-core sort](../benchmarks/out_of_core.md) and [concurrent workers](../benchmarks/README.md#larger-parquet-iceberg-and-concurrent-worker-checks). Report queries per second, median latency, sample count, spill traffic, peak scratch and cleanup. Report p95 latency only with enough repeated requests to characterize the tail. Check memory returns to a stable level across repeated actions. |
| Iceberg | Repeat the [selective MERGE cases](iceberg-selective-merge.md). Track files opened, bytes read, Parquet and metadata uploads, staging and bytes per changed row. Verify no-op proof, pinned reads, conflicts and recovery independently. |

Use the same input hashes, SQL, result consumption, cache state, CPU budget and memory and spill limits for paired versions. Disclose any differences between engines. Keep raw samples and command lines with the revision, wheel SHA-256, runtime, hardware and run ID. Time ordinary execution with profiling off. Collect profiles separately. A skipped, failed or semantically different result cannot count as a win.

### Release report

For each workload, show the baseline and candidate side by side. Record the absolute change in milliseconds and the candidate-to-baseline ratio. Include the slowest regression, even if the overall time falls. Explain whether the gain came from doing less work, using more parallelism or retaining more state. Link the evidence and state the decision for the next release.

## Production qualification

The [two-hour local recovery run](iceberg-production-qualification.md#local-endurance-on-december-14-2026) passed on the tested 0.88.0 Linux wheel. It covered 1,380 failures across three injection points, with fresh tables per cycle. Repeat on a new candidate build before transferring that result. The next local drill should retain one warehouse across cycles and measure file growth, history retention and cleanup.

Continue the [provider, physical recovery and rollback drills](iceberg-production-qualification.md#subsequent-delivery-order) in parallel, with a **0.90 readiness review**. Require an isolated tenant, two physical workers, coordinator restoration, an independent baseline and owner-approved resource and latency budgets for the relevant drills. Keep missing infrastructure explicitly unqualified. Continue trusted batch pilots and disposable shadow outputs. Hold unattended write promotion until that workload passes its recovery and qualification gates. Keep [mixed-version writes disabled](iceberg-recovery.md#upgrade-or-roll-back-local-writers).

## Previous milestones

| Version | Deliverable | Evidence to preserve |
| --- | --- | --- |
| 0.85 | Verified Python input, native proof of failed append staging, receipt validation, REST upload inventory and session scratch ownership | Reject lossy declared rows before staging or mutation, including nested values. A proven staging failure can resume exactly once. Lost or malformed acknowledgements leave progress untouched. Replaying a committed epoch skips the transform. Identify a stranded object by digest and size after a denied manifest PUT. View replacement releases unused scratch and keeps live readers valid. |
| 0.86 | [Operation identity and REST upload recovery](iceberg-integration-plan.md#086-operation-identity-and-rest-recovery) | Scope new MERGE reservations to the operation family. Verify the public retry table with mixed-version clients. Reconcile the 0.85 inventory with object versions after process death. Interrupt at each PUT, before submission and after commit. Verify no blind resubmission after proof expiry. Use independent Java reads and report retained or ambiguous objects before proposing cleanup. |
| 0.87 | Analytical performance | Profile Q1 and Q17 inside fused scan and aggregation stages, then Q21 distinct counts. Separate startup, first batch, warm execution and Python conversion. Require identical results on all 22 queries, fixed inputs, bounded memory, comparable thread counts and paired trials against the previous wheel and DuckDB. |
| 0.88 | Selective REST rewrites and partition moves | Measure sparse changes across 1, 8 and 128 files. Compare staged and uploaded bytes per changed row. Verify untouched file identity, sequences, deletes, pins, no-ops and both concurrency outcomes with Java before expanding partition support. |

## 0.88 selective REST rewrites

The [native REST writer](../src/QEngine.Iceberg/Catalogs/Rest/IcebergRestWriter.SqlMerge.cs) validates every selected path against the pinned inventory. It shares the [manifest selection checks](../src/QEngine.Iceberg/Transactions/IcebergRewriteSelection.cs) with the local writer. The [offline comparison and recovery drills](iceberg-selective-merge.md) cover the 1, 8 and 128 file cases, missing metrics, no-op proof, two writers, replay and identity partition moves. Keep these matrices local. Delete manifests, multiple specs, non-identity transforms and live provider qualification remain out of scope for this write path.

## 0.87 analytical execution

Use the [22-query harness](../benchmarks/tpch.md) for matched runs. Keep the raw results with the exact inputs, package checksums, environment and commands for that revision.

1. **Identify the cost.** Profile source reads, filter output, aggregate expressions and the remaining reduction independently. Include the key ranges read by distinct counts. Keep counters exclusive, execution-scoped and absent from ordinary query execution.
2. **Preserve result semantics.** Q1 exercises an exact decimal arithmetic path for signed 64-bit coefficients and a batch of null-free string-group metrics. Wider or rescaled values keep the existing precision and rounding rules. Q17 shares a decimal sum and its non-null count for the same input, including parallel partials. Q21 stores small pair sets in pages, charges promotion before growing a hash set and indexes earlier groups on late disorder. Keep input order, null handling, overflow, cancellation and state-limit checks.
3. **Verify on installed wheels.** Run the [paired comparison](../benchmarks/tpch.md#separating-startup-scanning-and-materialization) locally in both orders, record all 22 results, and publish per-query time, variance, memory and spill. Compare startup probes separately from the timed SQL runs. Keep the benchmark out of hosted CI.

## 0.86 release gates

1. **Local catalog and writer.** Reproduce the same-UUID append after a MERGE reservation. Bind the operation family in the same SQLite transaction that authorizes publication, including no-ops. Exercise both winning orders and a delayed 0.85 writer. Require proof of the operation family before reporting MERGE success. Preserve historical reads and treat old receipts without that proof as ambiguous.
2. **Public recovery API.** Test the [recovery table](iceberg-recovery.md#choose-a-recovery-action-for-a-public-sql-merge) through fresh Python processes. Include changed SQL, a changed source, schema evolution, a later data snapshot, a replacement table and a lost reply. Verify the original snapshot and receipt or a typed conflict or unknown outcome. Count every stage, PUT and POST during recovery.
3. **REST journal and independent reader.** Terminate the writer before and after each upload, at claim, at submission and after catalog success. Reopen the same journal. Compare planned names, lengths and digests against actual object versions. Check retained snapshots with Java, expire the original proof and confirm recovery cannot issue a second conditional write. Keep ambiguous objects and publish an inventory for review.
4. **Release decision.** Test installed old and new wheels in both upgrade directions on disposable copies. If an older writer can bypass the new reservation rule, block mixed-version writes and document the drain and rollback sequence. Keep unattended writes and automatic cleanup disabled in the deployment plan until the relevant gates pass.

## Inputs to the plan

The 0.84 audit reproduced fractional Python values persisted as integers, a stalled append after staging exhaustion, an invalid acknowledgement saved as progress under fault injection, and unused session IPC retained until close. A failed manifest upload in disposable versioned storage left an unjournaled Parquet object without a catalog POST. A successful retry did not reclaim that object.

Two local runs of the [22-query comparison](../benchmarks/tpch.md) on 0.84 matched all reference answers at scale factor 0.1. With one thread, three repeats and spill disabled, the median across warm QEngine to DuckDB time ratios was 4.10 and 4.74. Q1, Q17 and Q21 accounted for 42–45% of the summed time difference. These small shared-machine runs guide investigation only.

## Evidence and CI budget

Add focused regressions to existing jobs. Keep the Java fault suite, comparative benchmarks, two-hour endurance, scale and physical drills local or explicitly dispatched. Record separate passed, failed, skipped and unqualified results. The 0.84 release note and the locally retained mixed workload summary had different counts (43 versus 49 injected faults). Neither five-minute run satisfies endurance. Tie future summaries to the exact run ID, source revision and wheel hash.

Keep native execution, storage and commit authority in C#. Python owns the typed façade, checkpoint coordination and validation of protocol responses. Preserve independent external readers and the zero-PyIceberg runtime.

## Audit follow-through

| 0.84 finding | Review checkpoint |
| --- | --- |
| 01–05 · Data integrity, recovery and resource ownership | Check the 0.85 regressions on the installed wheel. The 0.86 inspector covers interrupted upload reconciliation for finding 04. Retain uncertain uploads. Automatic cleanup remains outside scope. |
| 06–07 · Reservation reuse and retry semantics | Retain the 0.86 family races and changed-input checks. Local and REST replay contracts remain distinct. Keep the public recovery table current. |
| 08 · Analytical performance | Run the [comparison](../benchmarks/tpch.md) with per-query medians, variance, memory and spill. Recheck the [0.88 sparse rewrite measurements](iceberg-selective-merge.md) and rank current bottlenecks against the 0.89 baseline. |
| 09, 12, 14 · Compatibility, evidence and installation | Start recording run-specific evidence in 0.85. Automate the compatibility inventory, evidence checks and minimum-version install in 0.89. |
| 10–11 · Deployment coverage and coordinator recovery | At the 0.90 readiness review, report coordinator and worker resources through restore. Record missing evidence separately for each provider and workload. |
| 13 · Maintainability | As each module changes, separate interoperability fixtures from scenarios and scheduling from checkpoint persistence. Test option defaults and wire names against older hosts. Keep public Python signatures stable. |
