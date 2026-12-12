# QEngine delivery plan

This plan sets the order for the [Spark](spark-integration-plan.md) and [Iceberg](iceberg-integration-plan.md) engineering backlogs. Continue trusted batch pilots and disposable shadow outputs. Hold unattended write promotion until the affected recovery and qualification gates pass. A version number identifies a target, never a production approval.

The [0.86 recovery work](iceberg-integration-plan.md#086-operation-identity-and-rest-recovery) protects local reservations and exposes versioned REST upload evidence. Keep [mixed-version writes disabled](iceberg-recovery.md#upgrade-or-roll-back-local-writers). The [0.87 performance work](#087-analytical-execution) covers decimal aggregation and distinct pairs. The [0.88 REST comparison](iceberg-selective-merge.md) covers sparse updates and identity partition moves. Next, 0.89 focuses on Spark migration coverage and repeatable package verification.

| Target | Deliverable | Required evidence |
| --- | --- | --- |
| 0.85 | Verified Python input, native proof of failed append staging, receipt validation, REST upload inventory and session scratch ownership | Reject lossy declared rows before staging or mutation, including nested values. A proven staging failure can resume exactly once. Lost or malformed acknowledgements leave progress untouched. Replaying a committed epoch skips the transform. Identify a stranded object by digest and size after a denied manifest PUT. View replacement releases unused scratch and keeps live readers valid. |
| 0.86 | Operation identity and REST upload recovery | Scope new MERGE reservations to the operation family. Verify the public retry table with mixed-version clients. Reconcile the 0.85 inventory with object versions after process death. Interrupt at each PUT, before submission and after commit. Verify no blind resubmission after proof expiry. Use independent Java reads and report retained or ambiguous objects before proposing cleanup. |
| 0.87 | Analytical performance | Profile Q1 and Q17 inside fused scan and aggregation stages, then Q21 distinct counts. Separate startup, first batch, warm execution and Python conversion. Require identical results on all 22 queries, fixed inputs, bounded memory, comparable thread counts and paired trials against the previous wheel and DuckDB. |
| 0.88 | Selective REST rewrites and partition moves | Measure sparse changes across 1, 8 and 128 files. Compare staged and uploaded bytes per changed row. Verify untouched file identity, sequences, deletes, pins, no-ops and both concurrency outcomes with Java before expanding partition support. |
| 0.89 | Spark migration coverage and release automation | Index public signatures by version, route, types, errors and side effects. Recheck the six generated order queries. Bind each case to the actual runner, wheel digest, fixture, result and exclusions. Run a minimal install check at the declared Python and PyArrow floor. |
| 0.90 | Qualification by workload | Complete the [provider, endurance, physical recovery and rollback drills](iceberg-production-qualification.md). Require an isolated tenant, two physical workers, coordinator restoration, an independent baseline and owner-approved resource and latency budgets. Keep missing infrastructure explicitly unqualified. |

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
| 08 · Analytical performance | Run the [comparison](../benchmarks/tpch.md) with per-query medians, variance, memory and spill. Profile joins on a quiet host. Measure sparse rewrite costs in 0.88. |
| 09, 12, 14 · Compatibility, evidence and installation | Start recording run-specific evidence in 0.85. Automate the compatibility inventory, evidence checks and minimum-version install in 0.89. |
| 10–11 · Deployment coverage and coordinator recovery | In 0.90, measure total coordinator and worker resources through restore and report each supported provider and workload separately. |
| 13 · Maintainability | As each module changes, separate interoperability fixtures from scenarios and scheduling from checkpoint persistence. Test option defaults and wire names against older hosts. Keep public Python signatures stable. |
