# Local benchmark

Use the [RAM-backed analytical checks](ram-backed-analytical-checks.md) for a low-write local workflow, paired comparisons of all 22 queries with and without spill, and the isolated integer grouping results against Polars and DuckDB.

The [bounded join and decimal scan study](bounded-dimensions-and-decimal-scans.md) covers Q2 and Q10 at two scales, first actions for Q21 and Q8, Q19 and Q20 variability, and serial CPU. It includes [all 22 queries](bounded-dimensions-and-decimal-scans.md#full-matrix) and the [overnight plan](../../docs/overnight-query-plan.md).

The [oversized count and partial page study](oversized-counts-and-partial-pages.md) measures bounded Q13 across three sizes, Q18 decimal sums, Q8 membership reads and serial Q3, Q4 and Q8. It compares [two earlier revisions](oversized-counts-and-partial-pages.md#earlier-baseline) and includes [all 22 queries](oversized-counts-and-partial-pages.md#full-matrix).

The [serial scan and bounded reduction study](serial-scans-and-bounded-reductions.md) covers Q5 and Q7 decoding, Q20 CPU, Q13 spill on both sides of the state limit and Q6 startup. It includes the [22-query results and regression repeats](serial-scans-and-bounded-reductions.md#full-matrix).

The [grouped join and worker memory study](left-count-and-resident-joins.md) measures Q13 serial counts, Q20 parallel joins, Q21 worker RSS and Q6 first actions. Its [reproduction steps](left-count-and-resident-joins.md#reproduce) include allocator verification for each worker.

The [spill replay and Parquet reader study](spill-replay-and-reader-width.md) measures Q21 mid-session p95, Q6 at different reader counts, Q17 run generation and serial Q13 against two earlier wheels. It includes the full 22-query comparison and same-build controls.

The [bounded count and replay study](bounded-counts-and-replay.md) follows Q16 through sorting, Q21 through 60 calls on one worker, Q17 through a dense spill merge and Q6 through decimal expansion. It includes both orderings and same-build controls.

The [decimal reader and first-action study](decimal-readers-and-first-actions.md) compares Q6 first batches, Q9 garbage collection, Q18 and Q21 startup and Q17 spill pages. It includes all 22 queries and same-wheel controls.

The [ordered join and decimal page study](ordered-join-and-decimal-pages.md) traces Q9 allocation spikes and Q18 page churn. It measures Q21 distinct counts, worker startup and all 22 queries in three execution modes.

The [resident Parquet join comparison](resident-parquet-selection.md) measures Q3, Q7 and Q10 before and after applying the existing join lookup to a filtered scan. It includes both 22-query runs with spill disabled.

The [count filter and Arrow partition study](count-key-and-replay-buffers.md) measures Q21 and Q9 worker allocation, separates fresh and prestarted execution, and checks the warm regressions from the 22-query comparison.

The [integer replay study](strided-replay-and-first-pull.md) checks Q9 across 96 warm calls, splits Q3 and Q21 startup at schema delivery and repeats the [five-engine grouped query](strided-replay-and-first-pull.md#five-engine-check) with and without page reuse.

The [overnight comparison](overnight-shift.md) checks the opening and final engines on all 22 queries. The [worker study](overnight-workers.md) follows Q3, Q8, Q9 and Q21 from launch through repeated actions. Use the [checkpoint index](../../docs/overnight-performance-plan.md#evidence-by-checkpoint) for individual changes.

The [Q3 and Q21 comparison](date-groups-and-count-joins.md) checks all 22 queries on one engine. The [date grouping study](date-group-runs.md) follows Q3 allocation and first-action time. The [second grouped join](unestimated-counts.md) shows how reading a shared Parquet scan earlier affected Q21 spill and allocation.

The [filtered distinct count join study](filtered-count-join.md) follows Q21 from process launch through 52 warm calls. It checks spill avoided at SF 0.1 and the extra memory required before falling back at SF 0.25.

The [membership join checks](membership-prefix-ownership.md) reproduce a missing memory reservation and cursor leak during fallback. They include Q21 at two scales and 96 generated semi and anti join cases.

The [optional payload trial](optional-payload-levels.md) compares required, optional and nullable columns with a regular selection, then checks the same reader on Q8 through 24 warm actions.

The [changing density study](changing-selection-density.md) checks Q8 join payload reads with sparse starts, dense tails and the opposite pattern. It compares both join orders and counts the extra key reads on fallback.

The [Q9 output trial](decimal-join-output.md) separates decimal gathers from order replay. It compares both costs at two scales and checks 96 warm actions at SF 0.1.

The [Q9 worker follow-up](worker-cpu-at-scale.md) checks the early CPU increase at SF 0.5 through 96 warm calls. It separates elapsed time, process CPU and compilation for fresh and prestarted sessions.

The [Q9 grouping study](adaptive-text-integer-groups.md) checks string and integer keys at two scales, in isolation, with other queries and through call 96. It includes spill and high-cardinality cases.

The [Q9 session and join trace](late-session-join-cpu.md) checks Q3, Q9, Q16 and Q22 again, separates driver stages from worker CPU through 96 calls and records the SF 0.5 reference issue.

The [Q21 pair reader study](parallel-parquet-pairs.md) separates process launch, first execution, GC and join costs over 52 warm actions. It includes both 22-query sweeps, longer repeats and the cost of pooled Arrow buffers.

The [Q8 join and payload study](selective-join-payloads.md) compares selective Parquet decoding with the ordinary scan in both join orders. It includes native call counts, dense fallback costs, bounded scratch, skew and both 22-query runs.

The [filtered build study](narrowing-filtered-builds.md) checks the resident Q3 regression and measures Q3 and Q8 order selection, including sparse matches, full batches, retained memory and both 22-query modes.

The [spill filter study](early-spill-selection.md) measures selection before gathering Q3 probes, checks Q21 first actions and Q9 worker CPU, and reports both 22-query sweeps and longer repeats.

The [reader and worker baselines](overnight-reader-widths.md) separate resident and spilling Q3, compare one to four Parquet readers and measure Q21 startup and Q9 over 96 calls. The [native Q8 experiment](selective_payload_native/README.md) checks selective payload decoding against full projection.

The [compact page and width checks](compact-page-and-width-checks.md) measure Q17 spill packing, Q21 width checks and Q9 probe text handling. They include Q7 and Q8 selection ranges, same-build controls and both 22-query modes.

The [compact merge and filtered scan study](compact-merge-and-filtered-scans.md) covers Q17 range merging, Q7 and Q8 reader policy, Q21 startup and Q9 mid-session latency. It includes isolated CPU traces, unchanged-wheel controls and both full query sweeps.

The [integer staging and resident filter study](integer-staging-and-resident-filter.md) covers Q21 startup, Q9 through 96 warm calls, Q17 spill CPU and the serial Q7, Q8 and Q13 regression checks. It includes both 22-query sweeps and comparisons against the earlier baseline.

The [decimal range and join replay study](decimal-ranges-and-join-replay.md) separates Q6 filter time, Q9 block output, Q21 bitmap admission and Q17 spill controls. It includes paired 22-query sweeps and unchanged-wheel controls.

The [compact replay and short filter study](compact-frames-and-short-filters.md) measures Q21 replay CPU, Q9 allocation over different session lengths, Q17 first actions and serial Q19. It includes 22-query comparisons in both orders and an unchanged-wheel control.

The [replay and overflow routing study](replay-and-overflow-routing.md) measures Q21 counted replay, Q17 calls 49–96 and spill, and Q9 probe staging at 24 and 32 partitions. It includes the short sweep regressions and their longer checks.

The [dense decimal grouping and streamed frame study](dense-sums-and-streamed-frames.md) isolates Q17 admission and Arrow output, checks Q21 across 96 profiles and explains why the Q9 reader experiment was reverted.

The [Arrow partition and worker CPU study](arrow-partitions-and-worker-cpu.md) measures Q21 across 96 warm calls, separates Q9 frame reads from disposal and checks the Q17 regression with and without tiered compilation.

The [replay and gather study](replay-tables-and-fixed-width-gathers.md) separates Q21 worker CPU from replay work, checks Q9 with 8, 24 and 32 partitions and measures Q7 startup across independent workers.

The [typed join and decimal reduction study](typed-join-inputs-and-decimal-reduction.md) follows Q21 and Q1 through 96 calls, checks Q7 resident output and Q4 allocation, and compares all 22 queries in both orders.

The [first join, sparse filter and Q21 study](first-joins-and-sparse-filters.md) separates Q7 compilation from warm cost, measures Q5 and Q6 against unchanged wheels and checks 96 Q21 calls against two baselines.

The [resident join and worker latency study](resident-joins-and-worker-latency.md) isolates Q7 selection costs, checks Q21 through 96 calls and reports startup and full-suite regressions alongside the warm gains.

The [worker, join replay and serial regression study](worker-pair-buffers-and-replay.md) compares 48-call Q21 sessions, separates Q9 frame reading from selection and output, and retests Q13–Q15 against two earlier builds.

The [clustered sorting and lookup batch measurements](clustered-sort-and-lookup-batches.md) cover Q21 worker lifetime and sort CPU, Q10 key copying, Q9 probe batches and the memory and latency trade-offs in both execution orders.

The [clustered page and composite key study](pair-pages-and-composite-misses.md) checks Q21 warm calls, Q10 allocation after admission freezes and a rejected Q9 staging change. It includes one-worker spill controls and per-query results across both full suites.

The [composite grouping and spill replay measurements](composite-groups-and-spill-pages.md) compare Q10 overflow, Q21 private page allocation and Q9 date lookups at three scales. They include two-client results, unchanged-wheel controls and follow-up checks for Q1 and other regressions.

The [short Parquet scan and order lookup study](short-scans-and-order-lookups.md) covers Q6 reader scheduling, Q21 startup and mask replay, Q10 filtered joins and Q9 at 750,000 orders. It includes two concurrent clients, both 22-query modes and unchanged-wheel controls.

The [sparse and shared join filter study](sparse-and-shared-join-filters.md) measures Q7 selection before copying Arrow columns, Q9 price lookup spill and Q17 completed groups. It includes worker sessions, three scales and follow-up checks for individual regressions.

The [grouped join filter study](grouped-join-filters.md) measures Q20 at three scales, 40-call worker sessions, Q17 spill controls and the individual regression checks.

The [compact rows and partial counts study](compact-decimal-rows-and-counts.md) covers Q17 spill at two scales, Q20 startup, concurrent memory limits and the 22-query controls.

The [decimal row buffer study](decimal-row-buffers.md) measures Q17 and Q20 allocation, early and late merge costs, and Q10 variability with two installs of the same wheel.

The [Q1 and decimal spill study](decimal-spill-pages-and-warm-latency.md) compares exact price adjustments and private Arrow buffer reuse. It separates Q17 and Q20 worker allocation from startup, merge and session latency.

The [decimal ordering study](decimal-group-ordering.md) compares Q20 pair sorting and Q17 buffer compaction, with worker CPU, spill limits and exact result checks.

The [decimal input study](decimal-group-input.md) compares batch access to integer keys and Decimal128 coefficients across Q17, Q20 and a workload with 864 recurring keys.

The [decimal merge cursor and EOF study](decimal-merge-cursors-and-eof.md) reproduces Q20 with unchanged-wheel controls, traces all five Q17 intermediate consolidations, and measures batch-cached merge cursors, direct column builders and direct multi-level EOF merges across SF 0.25 and SF 0.1 controls.

The [decimal run width study](decimal-run-widths.md) measures Q17 and Q20 spill files, separates Q20 accumulation from merging, and explains why we kept the existing sort.

The [dense refill and worker counter study](dense-refill-and-worker-counters.md) compares Q17 with a recurring-key workload, checks Q7 and Q8 with simultaneous clients and measures CPU and resident memory on the same Q9, Q21 and Q20 actions.

The [decimal refill and pair index study](decimal-refill-and-pair-index.md) measures Q17 write volume, Q20 first-batch time and allocation, and Q7 residency across 24 fresh workers.

The [decimal spill and semi-join study](decimal-widths-and-semi-joins.md) breaks down Q17 writes, separates Q18 and Q20 schema arrival from first-batch time and compares Q7 and Q8 with and without extra Parquet read-ahead.

The [decimal merge and join replay study](merge-and-join-replay.md) profiles Q17 run generation and merging, measures first SQL actions and explains why we dropped the Q9 and Q21 buffer reuse changes.

The [Q17, Q16 and startup study](decimal-spill-sort-startup.md) measures typed decimal spill runs, in-memory sorting and first SQL actions. It includes both 22-query checks and repeats the individual bounded slowdowns.

The [integer grouping study](integer-group-pages.md) compares paged state and direct lookup with the typed Arrow baseline. It includes skewed and sparse controls, first actions, GC and a bounded Q17 spill profile.

The [Wave 5 and Wave 5b in-memory and TA-Lib study](wave5-in-memory-and-ta.md) measures zero-GC `int`-handle hash joins, pooled direct ordered integer and pair probes, L2 bitset pre-filtering with clustered-key caching, unmanaged join match IDs, direct-buffer late Parquet materialization, branchless batch calendar projection, unboxed composite and integer `COUNT(DISTINCT)` grouping, and zero-copy/SIMD `RePark.Ta` windows across paired RAM-backed (`--no-spill`, `A1 → B1 → B2 → A2`) SF 0.1 and SF 0.25 runs on package `0.100.0`.

The [spill partitioning, flat replay and composite admission study](spill-partitioning-and-replay.md) measures reusable fixed-width join partition staging buffers, buffered spill I/O, zero-clear lazy-validity and flat left-join replay, direct batch membership probing, expanded wide-composite admission and `IntegerPairSort` fallback for disordered `COUNT` partials across paired SF 1 (`A1/B1/B2/A2`) and full 22-query SF 0.25 matrices.

The [22-query Arrow pool comparison](arrow-pools-and-first-actions.md) checks worker memory, latency and CPU in both run orders. The [Q21 session study](arrow-pools-and-first-actions.md#adjacent-q21-controls) compares adjacent filter settings and [tiered compilation](arrow-pools-and-first-actions.md#q21-tiered-compilation-check). The [Iceberg recovery study](iceberg-remote-cache.md#reducing-allocations-during-recovery) measures elapsed time and allocation at three cache sizes.

The [Q18 mapping and Q21 thread study](worker-mappings-and-threads.md) compares Arrow memory pools, measures anonymous resident memory and accounts for threads created during the first query. The [Iceberg crash tests](iceberg-remote-cache.md#interrupted-publication-and-concurrent-eviction) show how the cache recovers from an interrupted publication and measure [startup cost](iceberg-remote-cache.md#cache-startup-cost).

The [Q18 queue and residency study](reader-queue-and-retention.md) measures how many Parquet buffers waited in channels, how worker RSS changed after an explicit release and how the next action performed. It also [isolates Q21 allocation after startup](reader-queue-and-retention.md#first-query-compilation). The [Iceberg disk tests](iceberg-remote-cache.md#persistent-cache-and-worker-restarts) cover cold misses, historical reads and repair after worker restart.

The [latest 22-query comparison](reader-pool-and-scheduling.md) includes Q18 native allocation and Arrow parent measurements, Q21 context switches and longer repeats. The [multi-file Iceberg checks](iceberg-remote-cache.md#multiple-files-and-historical-versions) cover request contention, eviction and pinned version recovery.

See the [two-client memory and first-action results](reader-memory-and-startup.md) for Q18 input buffering, Q17 controls and Q21 worker counters. The [Iceberg concurrency checks](iceberg-remote-cache.md#concurrent-cache-misses) cover cancellation, retries and wide and narrow transfers.

The [first-action diagnostic](tpch-cold-actions.md) measures Q21 startup and query work in fresh and prestarted workers. The [concurrent reader study](concurrent-tpch-memory.md) checks Q17 and Q18 with synchronized clients and fixed CPU placement. The [Iceberg range study](iceberg-remote-cache.md#sparse-projections-with-a-2-mib-setting) separates duplicate transfers from extra unique bytes on narrow and wide scans.

Start with the [pinned Parquet and distinct count comparison](pinned-decode-and-counts.md) for the earlier 22-query results, Q17 native pull sizes, Q21 allocation and the Q10 memory repeat. The [composite grouping and Parquet reader study](composite-admission-and-decoder.md) covers the earlier memory costs and fixed eight-core Q17 and Q13 sweep. The [paired controls](paired-pr-controls.md) distinguish the complete PR comparison from the Q21 bitmap change and measure unchanged builds in both orders.

The [Q21 and Parquet reader study](bitmap-and-readers.md) covers dense integer joins and a fixed eight-core Q17 and Q9 sweep. The [Q9 spill and worker study](spill-reuse-and-scaling.md) covers Q5 runtime controls and the Q17 cache experiment. The [Q12 join and batch size study](left-build-and-batches.md) covers build memory and larger logical batches. See the [ordered spill and filter study](range-replay-and-filters.md) for Q21 under pressure, Q17 and Q19 at two scales and the 22-query comparison. The [Q13, Q21 and Q18 follow-up](replay-and-reduction.md) covers bounded left join replay, distinct counts and ordered decimal sums. The [Q17 and Q9 scaling study](scale-2026-12-22.md) covers one to eight cores, concurrent processes and spill limits. Use the [paired runner](run_tpch_matrix.py) to repeat a [selected scale and query order](tpch.md#setup). Earlier studies cover [Q13, Q10 and Q20](spill-and-sort-2026-12-21.md), [Q1 and Q9](q1-q9-2026-12-21.md), [Q9, Q18 and Q10](q9-q18-q10-2026-12-21.md) and [Q17 and Q9](q17-q9-2026-12-21.md). The [December 21 baseline](baseline-2026-12-21.md) also covers resource measurements and million-row peer workloads.

## Inner joins and analytical queries

Run `python tools/benchmarks/join_strategy.py --runs 7` with the installed wheel. The benchmark joins 5,000 dimension rows to 500,000 fact rows. It alternates automatic and fixed-right execution on the same two Parquet files, checks three totals after each action and reports first-run and warm timings separately. The profile action runs outside the timer. Compare `buildStateBytes` and `peakMemoryBytes` with process memory measured separately.

Run `python tools/benchmarks/join_pipeline.py --runs 7` to measure join ordering and runtime filtering together, independently and with both disabled. Each mode reads the same three Parquet files and uses an 8,192-row state cap. The 40,000-row price input forces a spill. A four-row region lookup selects 4% of the default 500,000 facts. Each action checks the count and three payload sums. The harness rotates execution order and reports warm medians, intermediate row counts, filter rejections and spill bytes. Compare this deliberately selective workload with less selective real joins before choosing settings.

See the [TPC-H guide](tpch.md) for 22 DuckDB comparisons, generator versions, correctness rules and resource supervision. The [Q1 case study](q1-filtered-groups.md) compares filtered decimal groups with the 0.88 wheel. The [Q20 and startup study](q20-pair-groups.md) measures integer pair grouping, Python imports, first batch and worker reuse. The [Q1 and Q21 follow-up](q1-q21-followup.md) measures decimal reuse and short distinct runs against that build. These local benchmarks are opt-in. [Compare two verified reports](compare-tpch.md) to check input identity and review cold and warm timings separately.

The [Q10 dimension join study](resident-dimension-joins.md) measures the cost of keeping integer and string payloads in Arrow, including a customer table that exceeds the state limit. It compares both execution orders and checks all 22 queries against DuckDB.

The [Q9 and Q10 memory sweep](join-memory-limits.md) shows which tables spill as memory and row limits change. The [Q10 session study](q10-session-length.md) separates the effects of Parquet readers, execution workers and .NET compilation over 31 actions.

The [Q13 left join experiment](indexed-left-replay.md) reduced warm time by 45.5–56.0% when spilled partitions fit in memory. The [regression checks](left-replay-controls.md) explain why the engine kept its original replay algorithm. A [separate iterator](isolated-left-replay.md) recovered Q9 but slowed Q5 across eight short-session pairs.

The [decimal argument study](decimal-arguments.md) measures Q1 with and without spill enabled, one and four workers, and repeated execution in the same worker. It also checks Q14 and all 22 queries against DuckDB.

The [0.92 operator study](operator-profiles.md) measures joins, grouping, distinct counts, sorting, ranking windows and forced spill on uniform and skewed inputs. It includes separate timings for Arrow collection and conversion to Polars and pandas.

The [0.93 UTF-8 study](utf8-search.md) compares two installed wheels across all 22 queries with one core, four cores, bounded state and two concurrent clients. The [matrix runner](run_tpch_matrix.py) verifies report identity and resource limits across clients and both execution orders. See the [reproduction instructions](utf8-search.md#reproduce-the-comparisons) for CPU selection and local resource supervision.

The reference defaults to the execution lane count. To run DuckDB with a single thread, add `--duckdb-threads 1` to the matrix command. This keeps RePark execution lanes, Parquet readers and CPU placement unchanged. The runner checks the requested count in every client report. Keep the same reference setting for the control and both orders of each comparison. Report unequal engine thread counts and avoid using those times for a head-to-head speed claim.

The matrix modes `spill` and `parallel-spill` enable spill with the default 256 MiB and 1,000,000-row limits on one and four workers. The `serial` and `parallel` modes use the same limits with spill disabled. Use `bounded` for one worker with spill enabled, 64 MiB and 32,768 state rows. A spill-enabled run can finish entirely in memory. Check `spillRuns` in the profiles before drawing conclusions about disk costs.

The [0.94 grouping study](adaptive-group-capacity.md) measures the cost of keeping repeated integer keys in memory, with Q17 and Q18 probes, a four-core regression check and two 22-query comparisons.

The [0.95 join study](join-replay.md) compares Arrow spill packing and indexed payload replay on Q9 and Q21, checks all 22 queries and revisits the no-spill Q17 and Q22 regressions.

The [0.96 study](partial-replay.md) measures verified partial-group order on Q18 and reports scan and join timings for Q8 and Q17 across execution and Parquet reader settings.

The [0.97 distinct-count study](clustered-pair-replay.md) measures Q21 spill replay and checks the earlier Q14 and Q18 slowdowns against repeated runs of the same wheel.

The [0.98 decimal aggregation study](decimal-pair-spill.md) measures Q20 on two input sizes and checks the Q13, Q17 and Q18 timing changes. Run `python -m tools.benchmarks.decimal_pair_sum --runs 5` from the repository root with the installed wheel and [TPC-H dependencies](tpch.md) to measure Q20’s filtered SUM without its joins. The benchmark generates local Parquet data, verifies every group against DuckDB and prints a JSON report.

The [0.99 sort study](bounded-sort-comparisons.md) compares UTF-8 prefix handling and ordered sort buffers on Q2 and Q16. It includes independent Q15 checks, full bounded and parallel results, and reproduction commands.

The [integer spill key study](integer-join-partitions.md) compares two selective index experiments with direct Arrow hash calculation. It includes Q9 and Q21, a [sparse and dense join benchmark](join_partition_keys.py), both 22-query matrices and the bounded Q1 regression.

The [bounded join study](bounded-join-replay.md) follows Q9 and Q21 from Arrow staging through partition replay. Run `python tools/benchmarks/join_key_counts.py --runs 7` with the installed wheel for a DuckDB-checked comparison at two match rates and two partition layouts. Add `--no-compact-replay` to isolate the effect of counting matches on the same build.

The [integer pair input study](integer-pair-input.md) isolates Q21's two distinct counts, checks the earlier default-limit slowdown and compares ordered, skewed and spilled two-column sorts. It includes one- and four-worker results, memory accounting and all 22 query controls.

The [adaptive join comparison](adaptive-join-partitions.md) measures the cost of splitting a large build across more spill partitions. It checks Q9 at two scales, Q21, one and four workers, memory limits, disk writes and unchanged-wheel controls.

The [join index buffer study](join-index-buffers.md) measures the cost of building an index for each spill partition. It includes Q9, Q21, five single-key and paired-key probe patterns and a full suite comparison against the adaptive build.

The [decimal merge page study](decimal-merge-pages.md) measures Q20's peak state with smaller private IPC pages. It reports memory savings alongside the extra disk traffic and the repeated latency cost on the smaller input.

The [buffered left join study](buffered-left-join.md) compares Q13 with and without enough space for an in-memory build, then checks all 22 queries with default spill limits, tight limits and spill disabled.

The [integer membership study](compact-existence-joins.md) measures semi and anti joins at two scales. It also checks the memory limit for a unique inner join and reports the Q21 regression.

The [buffered inner join study](buffered-inner-joins.md) compares Q9 and Q20 at two scales, measures the cost when the build falls back to partitioning and checks four-worker regressions on three sets of cores.

The [adaptive decimal study](adaptive-decimal-inputs.md) measures Q1 with cached string groups at two scales, checks Q22 and repeats the full no-spill comparison after a four-worker slowdown.

The [typed partial page study](typed-partial-pages.md) measures Q18 and Q13 at two scales. It tracks allocation savings, spill volume and a four-worker slowdown on Q9 and Q21.

The [integer key study](buffered-integer-keys.md) measures Q21, Q9 and Q20 when the right build can contain duplicate keys. It also checks compact set use and fallback at tighter limits.

The [left join key range study](left-join-key-range.md) tracks Q13 at three scales, including the change in join and aggregate work when a duplicate-heavy build fits in memory.

The [direct Arrow staging study](direct-arrow-staging.md) measures how much copying a spilling inner join can avoid once the observed build exceeds the scalar staging allowance.

The [left join occupancy study](left-join-key-occupancy.md) measures Q13 at four scales and checks when a bounded bitmap helps a duplicate-heavy build fit in memory.

The [resident payload index study](resident-payload-index.md) measures the cost of retaining a compact build index to avoid writing partitions and reading them back in Q9.

The [date partition study](date-partition-replay.md) follows Q9 after both large builds spill and measures indexed replay on partitions above 65,536 rows.

The [direct comparison with 0.98](analytical-stack.md) tests the combined changes on all 22 queries under four configurations, then repeats selected joins at two larger scales. It includes slower queries, peak memory, spill writes and DuckDB reference times.

The [decimal grouping study](decimal-group-runs.md) compares scattered part keys on Q17 with clustered order keys on Q18. It includes all 22 queries, isolated runs with the same wheel in both positions and a larger generated input.

The [filtered Parquet study](filtered-parquet-reads.md) measures Q19 and Q15 with four readers. It includes the baseline reader sweep, tests across all 22 queries with and without spill, and follow-ups on slower queries and worker memory.

The [short aggregate window study](short-aggregate-windows.md) separates Q15’s filtered Parquet scan from its supplier sum. It compares serial shard updates with parallel reduction at five Arrow batch sizes, including both sides of the 512-row cutoff.

The [repeated sums and sorting study](repeated-sums-and-sort.md) measures Q15 supplier totals shared across consumers and the mixed integer and UTF-8 comparisons used by both sorts in Q16. It includes matched Release builds, a control and per-query regression checks.

The [row sizing and typed count study](row-sizer-and-typed-count.md) adopts per-batch `RetainedSize.RowSizer` in join probe output and partition staging plus `IntegerPairSort` for uncombined integer `COUNT(col)` aggregates, verified with quiet-core `A/A` + `A/B` (`ABBA`/`BAAB`) controls and full 22-query matrices across 1 and 4 workers.

The [unboxed join key and inline decimal grouping study](hash-key-bytes-and-inline-decimal-groups.md) adopts typed `HashKeyBytes<TKey>()` accounting (eliminating Q10's `customer` spill at SF 0.25 64 MiB, SF 0.5 128 MiB, and SF 1.0 256 MiB while routing large single-column fixed-payload builds to `ProbePayloadBatches`) and spill-safe zero-allocation inline `FilteredStringGroups` (cutting Q1 allocations by >97% and warm time by 15%–47%), verified across quiet-core `A/A`+`ABBA`/`BAAB`, SF 1.0, and all four 22-query matrix modes.

## Five-engine grouped comparison

Run `python tools/benchmarks/engines.py --rows 1000000 --runs 5 --workers 4 --output /tmp/engines.json` in a fresh process with RePark .NET, DuckDB, Polars, RePark, PyArrow and Classic PySpark installed. The script configures local execution and requests the same number of workers. Engine-specific reader, scheduler and background thread counts may differ.

The test writes one deterministic Parquet file, registers it once in each session and rotates engine order. Each timed action filters half the rows and collects counts and integer sums for up to 128 groups. An independent arithmetic formula checks every group after each action. The report separates the first action from warm samples, excludes session setup and records the input hash and engine versions. Operating-system file caching is shared. These measurements describe this query on this host. The report includes a separate RePark .NET profile collected after all timed actions to distinguish scan work, operator allocations and retained state.

To measure how much RePark .NET benefits from decoded pages left by an earlier action, repeat the command with `--no-reuse-parquet-pages` and a different output file. The session still reuses its worker. The report records `repark_dotnet_reuse_parquet_pages`, checks `workerParquetReusedRows` after timing and leaves the other engines and operating system caches unchanged. Alternate the two settings on each CPU set.

## Filtered global aggregate

The local and Spark comparison scripts run a filtered global aggregate over one million consecutive int64 values, keep the upper half, and verify the count and sum on every run. The result is 500,000 rows counted and a sum of 374,999,750,000.

## RePark .NET 0.2 measurements from December 5, 2026

| Workload | Five observed times, milliseconds | Median |
| --- | --- | ---: |
| RePark .NET on registered Arrow IPC | 199, 202, 201, 196, 207 | 201 ms |
| RePark .NET from a local Parquet file | 263, 253, 235, 229, 244 | 244 ms |
| PySpark 4.3.0 from the same Parquet file, local[1] | 292, 294, 233, 268, 240 | 268 ms |

The registered Arrow measurement includes Python plan submission, a fresh .NET process, binding, execution, IPC result decoding and process exit. Creating the input table and staging its IPC stream happen before the timer. Median throughput was 4.98 million input rows/s for this query.

The Parquet comparison creates one Snappy-compressed file. Each measured action begins at opening that same file and ends after collecting a single result row and finishing local cleanup. RePark .NET starts a worker per action and reads Parquet directly in that process. This file contains one row group, so the filter evaluates every row. Spark infers the file schema and runs a query in an existing session with one local execution thread. Input generation, one warm-up query per engine and the initial 3.83-second Spark session startup are excluded. Timed runs alternate engine order. Neither engine explicitly caches the table. The operating system can cache the file. Timings include the RePark .NET session cleanup. Correctness is checked outside the timed interval in both engines.

The host was a Linux x86-64 AMD Ryzen Threadripper 3970X, with .NET 11.0.0, Release builds, CPython 3.12.3, PyArrow 26.0.1 and JDK 21. The overlapping timings and single workload limit the comparison to this machine and query. Joins, high-cardinality grouping, concurrent queries, process RSS, clusters and cold storage need separate measurements.

## Sort under a retained-state limit

The packaged Linux wheel scanned a Parquet file containing 262,144 rows, three columns and 32 row groups. Integer statistics eliminated 16 groups. The scan read two column chunks in each remaining group. The engine sorted all 131,072 qualifying rows by descending ID under a 512 KiB operator-state budget. A second execution streamed the result and verified each ID and value.

| Profile counter | Observed |
| --- | ---: |
| Peak estimated retained operator state | 218,320 bytes |
| Peak simultaneous spill storage | 3,265,976 bytes |
| Cumulative spill bytes written, including intermediate merges | 15,413,344 bytes |
| Run files written over the lifetime of the query | 180 |
| Memory and disk reservations after enumeration | 0 bytes |
| Profile elapsed time, from binding to final output batch | 1.09 s |

The [spill benchmark](spill.py) creates private input and spill directories and verifies the spill directory is empty after execution. The state measurement excludes runtime, decoding, transient allocations and consumer-owned output.

## Reproduce

Run from the repository root after the Release build and editable Python install described in the main README. The comparison also requires the pinned Spark oracle and a compatible JDK.

```bash
python tools/benchmarks/spill.py --rows 262144 --memory-bytes 524288
python tools/benchmarks/local.py --rows 1000000 --runs 5
SPARK_LOCAL_IP=127.0.0.1 python tools/benchmarks/compare_spark.py --rows 1000000 --runs 5
```

The timing commands report individual runs, medians and runtime versions. The spill command reports physical execution counters.

## Decimal revenue and concurrent queries

`revenue.py` generates scale-factor-one lineitem data with DuckDB and writes it to Parquet. The C# engine evaluates the date range, decimal predicates and sum of discounted extended prices. The script checks the exact answer against DuckDB's independent evaluation on the source table. The workload uses the query 6 formula with expanded date and discount bounds. [DuckDB TPC-H workload](https://duckdb.org/docs/current/core_extensions/tpch)

The 0.3 development build scanned 6,001,215 rows in a 205,482,956-byte Parquet file and returned `123141078.2283`. One local end-to-end action took 0.882 s. An independent profile read 196 column chunks across 49 row groups and recorded a peak host working set of 80,572,416 bytes. Generator time is excluded. These measurements represent this one query and machine.

The concurrent grouped-query run used 32,768 input rows, eight workers and 64 actions, each with 512 KiB of retained-state budget. All output groups matched independent counts. Median latency was 0.473 s, p95 was 0.710 s, and the spill directory was empty after the run. An extended run completed 1,024 actions on 65,536 rows with eight concurrent workers in 91.132 s. Every output matched the reference, p95 latency was 1.006 s, and zero spill files remained. Results include process startup and can vary with load.

```bash
python -m pip install duckdb==2.0.0 duckdb-extension-tpch==2.0.0
python tools/benchmarks/revenue.py --scale-factor 1
python tools/benchmarks/concurrency.py --queries 64 --concurrency 8
```

The [out-of-core sort](out_of_core.md) verified the order, payloads and multiplicity of 524,288 rows without collecting the result. Its 526 MiB input was 5.01 times the largest measured worker working set. Multi-pass merging wrote 3.97 GiB of temporary data.

## Synthetic Iceberg snapshots

Generate a local Iceberg table in a temporary directory, pin a snapshot, append rows and compare grouped counts and sums on the pin. The native reader and Polars use the same pinned data files. An independently computed result checks both implementations. Each run creates and removes its own catalog. This test covers a data-only snapshot. It does not measure cloud storage, delete processing or a concurrent workload.

Run these commands from the repository root after [building the wheel](../../README.md#run-a-query).

```bash
uv venv --python 3.12 .tools/bench
py=.tools/bench/bin/python
uv pip install --python "$py" polars==2.2.0 pyarrow==26.0.1 dist/repark_dotnet-0.100.0-py3-none-linux_x86_64.whl
POLARS_MAX_THREADS=2 scripts/iceberg/offline.sh "$py" tools/benchmarks/iceberg_groups.py \
  --rows 100000 --samples 2 --workers 2
scripts/iceberg/offline.sh "$py" scripts/iceberg/qualify_inventory.py
```

The second command checks that an inventory of 24 generated records in three files spans two pages. The offline wrapper runs on Linux with user and network namespaces enabled. It clears inherited credentials and restricts networking to loopback.

## Remote Iceberg block cache

The [remote cache study](iceberg-remote-cache.md) compares uncached, cold-cache, warm RAM and warm disk reads of a 1,000,000-row table through the offline S3 Tables and Glue emulator. Each cached mode is compared with an uncached control at the same point in the worker's lifetime. The [projection follow-up](iceberg-remote-cache.md#projection-results-under-pressure) compares 64 KiB and 2 MiB blocks with a compressed table larger than both caches.

## Parquet semi join

[existence.py](existence.py) runs locally outside GitHub Actions. Each invocation generates two deterministic Parquet files, checks their SHA-256 hashes in the report, and verifies a count and sum on every query. The left side contains null keys. The right side contains duplicates and an unused payload. At one million left rows, exactly 333,334 rows qualify and the sum is 166,667,166,667.

Use Python 3.12 environments with PyArrow and the selected engine installed. Use the same PyArrow version, input size, run count and host for comparisons. Set `PY` to the matching interpreter and `ENGINE` to `repark_dotnet`, `repark`, `duckdb`, `polars` or `spark`. The Spark profile also needs its JDK. Run one engine at a time.

```bash
mkdir -p artifacts/benchmark
SPARK_LOCAL_IP=127.0.0.1 python3 scripts/ci/watch_resources.py \
  --report "artifacts/benchmark/$ENGINE-resources.json" --disk-path . --interval 0.1 -- \
  "$PY" tools/benchmarks/existence.py "$ENGINE" --runs 5 > "artifacts/benchmark/$ENGINE.json"
```

The report separates session setup, first query and repeated query timings. Each query opens the files and collects its result. RePark .NET 0.24 reuses a private native worker with the bundled CLI. Its startup is included in the first query. Run `python tools/benchmarks/existence.py repark_dotnet --runs 5 --one-shot` to measure the same workload with a fresh process per query. This mode has its own baseline identity. Other engines reuse their session or runtime. DuckDB and Polars use one thread, RePark uses one target partition and Spark uses `local[1]`. File generation and result checks are outside the query timer. The supervisor samples process-tree RSS across the entire run including setup. OS file caches and background load can affect results.

To compare a new build against an earlier report from the same engine, pass `--baseline artifacts/benchmark/repark_dotnet.json --max-slowdown 1.20` and redirect the new result to another file. This example fails above 120% of the earlier median. The check rejects mismatched workloads, hosts, input hashes, run counts or result totals. Choose a tolerance from repeated measurements on the target machine.

### Reader scaling and Arrow transfer

Install the wheel being measured. Run each case in its own Python process. The default one-reader result retains the 0.11 workload identity. A larger reader limit is included in the identity so it cannot pass a serial baseline check.

```bash
for readers in 1 2 4 8; do
  python tools/benchmarks/existence.py repark_dotnet --runs 5 --parquet-parallelism "$readers" > "readers-$readers.json"
done
for size in 512 8192 65536; do
  python tools/benchmarks/arrow_transfer.py --batch-size "$size" --runs 15 > "arrow-$size.json"
done
```

The Arrow test stages a million rows with Int64 and Float64 columns once. Each timed action reopens the staged input, streams the full result and constructs a PyArrow table. The test checks equality outside the timer. Throughput uses logical result bytes and includes local scan and transport time. The [0.12 performance plan](../../docs/history/performance-0.12.md) defines the correctness, resource and rollback checks.

## Shared scans, joins and reductions

Run the five paired benchmarks from the repository root with the current wheel installed.

```bash
python tools/benchmarks/execution_paths.py --warmup 10 --runs 41 > /tmp/repark-dotnet-paths.json
```

Each case uses 1,048,576 input rows, checks the full result for every iteration, separates cold startup, alternates execution order and reports warm medians. The control disables only the optimization under test. The benchmark checks the dispatch counters and verifies that the query released its state.

- **Admission** estimates whether a short cached prefix is worthwhile for a dense filter. Compare `parquetPageCacheBypasses` and `peakMemoryBytes` with the fixed prefix control.
- **Join** probes a 131,072-key dictionary with four workers and a 1-in-32 hit rate. Compare `parallelJoinProbeRows` and `maxJoinProbeWorkers`.
- **Aggregate** computes COUNT, SUM, AVG, MIN and MAX on the same integer column. Inspect `multiAggregateMetricUpdates` and `multiAggregateRows`.
- **Decimal** shares an exact coefficient sum between SUM and AVG on one Decimal128 column.
- **Parquet** reads one filtered projection three times. Both modes reuse predicate positions. The enabled mode can also reuse decoded values. Compare `parquetPageReuseGroups`, `parquetColumnChunksRead` and `peakMemoryBytes`.

The first action, extra warm-up pairs and measured pairs are recorded separately. For a short-lived worker comparison, also run with `--warmup 0 --runs 11`. For an end-to-end comparison, run [Q15 and Q21](tpch.md#adaptive-page-retention-and-clustered-counts) with the adaptive policy enabled and disabled.

## Paired RePark .NET wheels

Install each wheel into its own virtual environment with matching Python and PyArrow versions. Pass absolute interpreter paths to preserve virtual environment selection.

```bash
python tools/benchmarks/paired_groups.py \
  --baseline-python "$PWD/.venv-old/bin/python" \
  --candidate-python "$PWD/.venv-new/bin/python" \
  --workers 4 --rows 1000000 --warmups 3 --samples 31 \
  --output /tmp/paired-groups.json
```

Both sessions use the same read-only Parquet file. Each sample times SQL through collection and row conversion. The harness alternates which session goes first, verifies all groups against independent arithmetic totals outside the timer and profiles both sessions after sampling. The JSON includes per-action times, worker identities, input and native hashes, and the ratio of candidate to baseline medians. Values below one indicate lower latency. Use `--baseline-cli` and `--candidate-cli` with absolute executable paths to compare native hosts under one installed Python package. The default interpreter for each side is the running Python executable.

## Paired Polars comparison

Run from an environment with the installed RePark .NET wheel, PyArrow and Polars. Clear `REPARK_CLI` and `PYTHONPATH` to measure the bundled host and package.

```bash
python tools/benchmarks/paired_polars.py --rows 1000000 --workers 4 \
  --warmups 4 --samples 30 --compare-no-page-reuse --output /tmp/paired-polars.json
```

The comparison uses the same input, actions and independent arithmetic oracle as the five-engine test. It rotates engine order and verifies every result outside the timed section. First-action samples use fresh processes and sessions. They include native worker launch on the first RePark .NET action and exclude imports and session setup. They do not flush the operating system's file cache. Warm samples use separate persistent sessions after warmup. The optional third session disables RePark .NET page reuse. Report its timing alongside the default warm median, the first-action median and the retained worker bytes. These measurements characterize repeated local queries on one file.

## Larger Parquet, Iceberg and concurrent worker checks

These are opt-in runs. Use an installed RePark .NET wheel and record its revision. Keep the original [grouped control](#paired-polars-comparison) separate so its file layout, selectivity, collection and cache controls stay comparable between releases.

```bash
python tools/benchmarks/competitive.py --rows 1000000 10000000 100000000 \
  --samples 3 --warmups 1 --workers 4 --output competitive.json
python tools/benchmarks/worker_pressure.py --sessions 6 --rounds 20 --rows 500000 --workers 4
POLARS_MAX_THREADS=4 python tools/benchmarks/iceberg_groups.py \
  --rows 1000000 --samples 5 --workers 4
```

The first command requires Polars and DuckDB. Use `--rows 257 --samples 1` for a smoke test. Each scale uses identical read-only Parquet files across engines. Four workloads test a 90% hot key, up to one million groups, a filtered 4,096-key dimension join with a weighted sum, and a two-column top 100 with deterministic ties. The high-cardinality query groups before returning the first 256 ordered keys. Its oracle checks those returned rows. The generator uses chunks of at most 65,536 rows. Allow disk for all requested scales. Use `--work-dir` to pick an existing scratch directory.

The report separates fresh processes from repeated actions, records the file digests and engine settings, and verifies the ordered results of every collection against arithmetic progressions calculated outside the timer. RePark .NET reuses the host for warm runs and disables page reuse and spill. DuckDB has a private spill directory capped at four times its memory setting. Polars uses its default collect engine. Query construction and materialization into Python tuples are timed. Setup, imports, file generation, verification and subsequent diagnostic queries are excluded. Operating system caches remain active. Engine memory settings govern different resources. Use the [resource supervisor](../../scripts/ci/watch_resources.py) around the command to record process and machine headroom.

The pressure test runs independent sessions against a shared file with changing predicates. It alternates page reuse, explicit bypass and a 4 MiB operator budget. Each collection checks first-seen order, count and sum. A separate profile checks released state, retained bytes and spill.

The Iceberg comparison uses a historical, data-only snapshot. Both timed paths include native .NET manifest planning. Polars reads the resulting Parquet paths with `scan_parquet`. RePark .NET executes the pinned table scan. This measures different execution engines sharing one Iceberg planner.

### Local Iceberg MERGE probes

Use an installed wheel. Each trial creates a disposable local table, forces source spill at 64 rows, times the eager SQL call in a fresh native host, and verifies every current and historical row outside the timed interval. The four patterns use the same source. Target keys repeat across four values, repeat with equal numbers of hits and misses, cycle over 64 values, or remain distinct. The memory budget is the session default of 256 MiB; the spill budget is 256 MiB. Execution and Parquet parallelism remain at their defaults of one.

```bash
scripts/iceberg/offline.sh python tools/benchmarks/iceberg_merge_probes.py --mode spill --pattern mixed --rows 32768
```

Use `--mode memory` for a resident control. Run both wheel versions in alternating order on the same machine. Report elapsed time separately from sampled process-tree memory and retain the distinct-key control when interpreting a speedup under skew.

`--pairs 6` runs six repeated/distinct pairs, reversing their order in successive pairs. Each sample has a fresh session, table and native MERGE process; the Python benchmark process and operating system caches remain warm. Add `--profile` with a 0.82+ wheel for a bounded phase capture alongside each verified result. Uninstrumented runs still work with older wheels. Keep timing evidence from profiled and uninstrumented trials separate.

For example, with a release wheel already installed into `.tools/ice82/release-py`:

```bash
python3 scripts/ci/watch_resources.py \
  --interval 0.5 --min-free-ram-bytes 17179869184 --min-free-disk-bytes 21474836480 \
  --disk-path . --disk-path .tools/ice82/temp \
  --report .tools/ice82/merge-profile-resources.json -- \
  scripts/iceberg/offline.sh taskset -c 8-11 \
  .tools/ice82/release-py/bin/python tools/benchmarks/iceberg_merge_probes.py \
  --mode spill --rows 32768 --pairs 6 --profile > .tools/ice82/merge-profile.jsonl
```

The `seconds` field times only the eager `spark.sql` call. Input list generation, initial table creation, the historical pin and source Arrow conversion/staging precede that timer. The phase capture starts before source `createDataFrame`, so `python.arrow.convert_stage` contains `python.arrow.stage_ipc`; both normally precede SQL. SQL also stages its empty return frame inside `python.merge.bind_execute`. Request construction walks the lazy plan, and request encoding includes its full JSON payload. Native source indexing includes reading the staged source IPC and building the spill index. This benchmark transfers source data through a local IPC file, not through stdin.

Phase durations are inclusive and must not be summed. Python events carry parent indices; native meter summaries carry enclosing phase names and occurrence counts. Write `stage` contains source indexing and target output; target output contains probe windows. Matched commits usually occur in a probe window, but their reported enclosing phase is `stage` because failure cleanup can run after target output has unwound. Write `commit` contains promotion, manifest work, directory sync and publication. Native mutation timing also includes receipt serialization. It is enclosed by the Python launch-to-exit transport interval, which includes runtime startup and result transfer. `managedHostMs` begins at managed entry; `bootstrap_exit_transport_residual_ms` is the remaining launch/exit/transport interval, not a pure startup measurement. Meter/listener overhead, JIT, filesystem cache state and synchronous durability calls remain part of profiled times. This is local, single-process execution evidence, not a distributed throughput claim.
