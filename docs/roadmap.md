# Repark .NET delivery plan

**Query performance is a priority in every release.** Our long-term goal is to build the fastest analytical query engine on a garbage-collected runtime. Measure how quickly people get a correct answer from Python and how much CPU, memory and disk the engine uses to deliver it. Publish comparisons for named workloads, engines and machines.

Correct answers, bounded resources, cancellation and safe Iceberg commits take precedence over speed. After fixing regressions in those guarantees, prioritize the largest reproducible end-to-end cost alongside the next compatibility milestone. Give each release a measured performance objective and report the outcome, including experiments that we decide to drop.

## Tentative 0.89–0.93 priorities

| Target | Query engine priority | Python, Spark and release work |
| --- | --- | --- |
| **0.89** | Measure the installed 0.88 wheel. Add opt-in worker allocation and GC measurements. Test one optimization against the largest measured cost and record the decision. | Audit Repark and PySpark signatures, types, defaults, errors and side effects. Recheck the six generated order queries. Link each result to its runner, wheel, fixture and exclusions. Test a minimal install at the declared Python and PyArrow floor. |
| **0.90** | Separate worker startup, first batch, warm session reuse and Arrow conversion. Prove equivalent Python calls share a plan and do not introduce a second worker or an extra materialization. | Prototype `ReparkSession`, snake_case aliases and module-level `sql()`. Specify active session lookup, catalog and view visibility, ownership and cleanup. Retain explicit `stop()` and optional context managers. |
| **0.91** | Profile scan, filter and projection costs. Test pruning, typed batch kernels and reduced copying where they save the most work. Compare optimized and general paths on the same typed inputs. | Close Spark SQL gaps in scalar queries without `FROM`, division, decimal literals, casts, nulls, overflow and errors. Verify the same cases through both Python interfaces. |
| **0.92** | Measure hash joins, grouping, distinct counts, sort, window and spill on uniform and skewed data. Optimize the dominant operator. Track allocations per input row, GC pauses and temporary I/O. | Add TOML profiles and catalog configuration for research workflows. Measure Arrow, Polars and pandas conversion separately. Check configuration precedence and isolation across sessions. |
| **0.93** | Repeat the full comparison under single-threaded, parallel, constrained-memory and concurrent loads. Publish per-query results, resource costs, regressions and unsupported cases. | Run differential tests against pinned Spark and Rust Repark builds. Document migration differences and verify installation, recovery and rollback for the supported profiles. |

These are proposed milestones. Reorder the candidate optimizations when profiles identify a larger cost. Keep the [Spark backlog](spark-integration-plan.md) and [Iceberg backlog](iceberg-integration-plan.md) aligned with the measured workloads.

### One SQL dialect

Target **Spark SQL** through both the existing PySpark-style interface and the proposed Repark-style interface. Keep one C# parser, binder, optimizer, executor and Iceberg implementation. Python builds typed requests and validates results. A module-level query can acquire a session internally. It must use the same Spark SQL rules as an explicit session. Preserve existing `qengine` imports and document any behavior changes before migration.

Use stock Spark as the reference for supported SQL semantics, with version and settings recorded. Use Rust Repark to check API ergonomics and shared behavior. Its separate native ANSI SQL semantics are outside this plan. For example, test that integer `5 / 2` produces `2.5` through both interfaces. Spark ANSI mode remains a Spark setting. Declare unsupported operations explicitly and keep the runtime free of PyIceberg and Rust Repark dependencies.

## Performance decisions

### First optimization for 0.89

Start with **Q1 filtering and decimal aggregation**. In [two 0.88 baseline runs](../benchmarks/tpch.md#088-baseline-for-optimization-planning), Q1 accounted for the largest warm-time gap to DuckDB. Almost 99% of rows passed the filter. Profile the cost of materializing filtered columns and computing decimal arguments separately. Compare a near-full batch with a sparse one and check exact sums, averages, nulls and overflow. Follow with Q20 and Q21 if the ranking holds at larger scales.

### How to choose and verify changes

1. Run the [22-query Parquet comparison](../benchmarks/tpch.md#separating-startup-scanning-and-materialization) on the installed 0.88 wheel. Start at scale factor 0.1 with one thread and spill disabled. Repeat the baseline on the same quiet host to measure noise. Recheck the [earlier results](#inputs-to-the-plan) before assuming that the same queries still dominate.
2. Rank warm queries by the extra milliseconds they take versus DuckDB on the same input. Rank cold starts separately. Use [operator self time and allocations](operations.md#find-expensive-aggregate-stages) to locate the largest costs. When workload frequencies are known, weight each cost by its invocation count. Separate worker startup, scanning, computation, transport and Python conversion before choosing a change.
3. Record a hypothesis, affected queries, expected resource trade-off and success criterion before tuning. Compare the candidate with the same installed baseline in both execution orders. Check an unaffected workload and a case that forces the general path. Run the full 22-query suite before a release performance claim.
4. Keep a faster path when its gain exceeds baseline variation in both orders and the complete result matches. Investigate repeatable losses on individual queries even when the suite improves. For a memory or spill optimization, state the latency trade-off. Drop inconclusive optimizations and retain the findings.

### What to measure

| Workload | Measurements and comparisons |
| --- | --- |
| Analytical SQL | Use the [report comparator](../benchmarks/compare-tpch.md) for each query's cold and warm medians, variance, typed results and resource peaks. Report first-batch and complete-result times separately. Add larger spill-enabled runs under fixed limits. |
| Managed runtime and native peers | Start with the [five-engine grouped workload](../benchmarks/README.md#five-engine-grouped-comparison). Compare Classic Spark on the JVM as a managed-runtime peer. Use DuckDB, Polars and Rust Repark as additional references. Record versions, native components, thread budgets, setup and result boundaries. Extend to common joins and scans before making broader claims. |
| .NET memory and GC | Add opt-in whole-worker measurements for allocated bytes per input row, Gen 0/1/2 collections, pause duration and large object heap growth. Today's `selfAllocatedBytes` covers only the driving thread. Measure process-tree peak RSS, accounted state and native Arrow buffers separately. Mark missing counters as unavailable. |
| Scale and concurrency | Measure [join and spill behavior](../benchmarks/README.md#inner-joins-and-analytical-queries), [out-of-core sort](../benchmarks/out_of_core.md) and [concurrent workers](../benchmarks/README.md#larger-parquet-iceberg-and-concurrent-worker-checks). Report queries per second, median latency, sample count, spill traffic, peak scratch and cleanup. Report p95 latency only with enough repeated requests to characterize the tail. Check memory returns to a stable level across repeated actions. |
| Iceberg | Repeat the [selective MERGE cases](iceberg-selective-merge.md). Track files opened, bytes read, Parquet and metadata uploads, staging and bytes per changed row. Verify no-op proof, pinned reads, conflicts and recovery independently. |

Use the same input hashes, SQL, result consumption, cache state, CPU budget and memory and spill limits for paired versions. Disclose any differences between engines. Keep raw samples and command lines with the revision, wheel SHA-256, runtime, hardware and run ID. Time ordinary execution with profiling off. Collect profiles separately. A skipped, failed or semantically different result cannot count as a win.

### Release report

For each workload, show the baseline and candidate side by side. Record the absolute change in milliseconds and the candidate-to-baseline ratio. Include the slowest regression, even if the overall time falls. Explain whether the gain came from doing less work, using more parallelism or retaining more state. Link the evidence and state the decision for the next release.

## Production qualification

Continue the [provider, endurance, physical recovery and rollback drills](iceberg-production-qualification.md) in parallel, with a **0.90 readiness review**. Require an isolated tenant, two physical workers, coordinator restoration, an independent baseline and owner-approved resource and latency budgets for the relevant drills. Keep missing infrastructure explicitly unqualified. Continue trusted batch pilots and disposable shadow outputs. Hold unattended write promotion until that workload passes its recovery and qualification gates. Keep [mixed-version writes disabled](iceberg-recovery.md#upgrade-or-roll-back-local-writers).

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
