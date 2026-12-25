# Next analytical execution cycle

**First decision.** Determine which regressions reproduce, then address the largest confirmed cost in milliseconds. Preserve the Q21 allocation savings where possible. Leave reader counts, .NET tiering and spill policy unchanged during diagnosis.

This plan follows the [delivery priorities](roadmap.md#current-priorities). The first cycle has an estimated eight hours of engineering work. Review, CI and access to dedicated hardware can take longer. The remaining experiments form a ranked queue.

## Cycle checkpoint

- The [historical comparisons](../tools/benchmarks/paired-pr-controls.md) cover both PRs, both unchanged-wheel controls and the longer Q4, Q5, Q9, Q10, Q12, Q14 and Q21 sessions. The focused timing losses did not reproduce beyond the controls. Keep hash membership and runtime defaults unchanged.
- The [candidate study](../tools/benchmarks/composite-admission-and-decoder.md) records the decision on Q10, the pressure and larger-scale controls, and the repeat of all 22 queries with [Arrow schema verification](../tools/benchmarks/compare-tpch.md). The [physical reader counters](operations.md#measure-parquet-pulls-and-waits) make it possible to measure decoder calls separately from logical output.
- The [public follow-up](https://github.com/TRO-Wolf/repark-dotnet/pull/76) at `d6d68a1` includes the schema checks, Q10 admission change, pinned decoding, distinct-count filtering and loopback projection benchmark. [All six checks passed](https://github.com/TRO-Wolf/repark-dotnet/actions/runs/51339033378) at that revision. Review #75 first and recheck #76 against the resulting base before merging. Independent review and dedicated-host confirmation remain open.
- The [physical reader comparison](../tools/benchmarks/pinned-decode-and-counts.md) covers physical decode sizes, Q21 filtering, Q10 memory and the spill control. The follow-up studies isolate [first actions](../tools/benchmarks/tpch-cold-actions.md#q21-on-december-23), [concurrent client memory](../tools/benchmarks/concurrent-tpch-memory.md) and [Iceberg projection traffic](../tools/benchmarks/iceberg-remote-cache.md#sparse-projections-with-a-2-mib-setting). Use the [updated priorities](roadmap.md#current-priorities) before planning further changes. The sections below preserve the original experiment design.

## What the last comparison tells us

The [22-query comparison](../tools/benchmarks/bitmap-and-readers.md#all-22-queries) measured the change from `a88840c` to `a98f0b8`. The warm total rose 8.1% and the DuckDB total rose 8.3% on the same shared host. These figures cannot establish the performance of [#76](https://github.com/TRO-Wolf/repark-dotnet/pull/76) against [#75](https://github.com/TRO-Wolf/repark-dotnet/pull/75). They also cannot identify which delays came from the host.

| Priority for diagnosis | Added warm time at SF 0.25 | First question |
| --- | --- | --- |
| Q10 | 102.1 ms | Do the wide customer columns cost most during the join, grouped sum or top 20 selection? |
| Q4 | 89.5 ms | Does the shared integer set slow a semi join that stays on the hash path? |
| Q9 | 79.8 ms | Does the resident join slow down with matched CPU and reader counts? The smaller suite never spilled. |
| Q5 | 76.5 ms | How much time goes to scan waits, compilation and GC while the buffered build stays the same size? |

These four account for 347.9 ms of the 368.1 ms net increase, using the rounded per-query deltas. [Q4 changed direction](../tools/benchmarks/bitmap-and-readers.md#q4-semi-join) across session lengths. Q21 alone finished a build in bitmap form. It saved 9.0 MiB per execution at SF 0.25 and 35.7 MiB at SF 1. At SF 1 the worker used 12.0% more profiled CPU. Keep both resource and timing results visible.

## First eight hours

| Estimated time | Work | Deliverable and decision |
| --- | --- | --- |
| 0–1 hour | Check both PR heads, required jobs and independent review. Verify the wheel and input identities. Run the serial smoke test and an unchanged-wheel control. | A run manifest with revisions, wheel digests, settings and host activity. Correct any comparison mismatch before interpreting time. |
| 1–3 hours | Run the PR and bitmap comparisons below. Start with Q10, Q4, Q9 and Q5. Run Q21 as the positive control. | Per-query changes for each order, cold and warm, plus the range observed without a code change. Rank the losses that reproduce. |
| 3–5 hours | Trace the slowest confirmed path. Collect counters over the same intervals as the actions. Check Q4 separately in short and longer sessions. | A time breakdown and a falsifiable explanation. If results reverse, test the measurement method and report uncertainty. |
| 5–7 hours | Prototype one bounded C# change with a forced fallback test. If no loss reproduces, measure Q17 decoder work with fixed affinity. | One isolated candidate or a documented decision to retain the current code. |
| 7–8 hours | Recheck the affected cases, run the full query comparison when a candidate is ready, and reconcile tests and resource reports. | Publish the evidence locally, name the worst regression and update the [roadmap](roadmap.md). Carry incomplete checks forward explicitly. |

### Review and ownership

- **Integrator.** Keep #75 first in review order. The [follow-up diff](https://github.com/TRO-Wolf/repark-dotnet/compare/50b4660...d6d68a1) isolates #76. After #75 lands, verify the merge base, file set and required checks against the resulting `main`. Preserve the Iceberg static partition validation tests. Record the exact reviewed revision separately from any new prototype.
- **Benchmark owner.** Own the run manifest, scheduler observations and report comparison. Run one timed study at a time. Keep builds, tests and other heavy work off the measurement host during timings.
- **Query engine owner.** Trace the qualifying plans and implement only the selected change under [QEngine](../src/QEngine/). Keep planner decisions and execution in C#. Keep the Python API typed and thin.
- **Independent verifier.** Check the general and optimized paths against generated fixtures. Review nulls, decimals, duplicates, ordering, retained Arrow batches, cancellation, spill cleanup and memory refusal. Recompute the reported comparisons from the raw observations before accepting a claim.

## Comparison protocol

Use the [installed-wheel setup](../tools/benchmarks/baseline-2026-12-21.md#reproduction), [paired runner](../tools/benchmarks/run_tpch_matrix.py) and [report comparator](../tools/benchmarks/compare-tpch.md). Use the same driver at `444ca08` throughout the historical comparisons. Verify identical SQL, generated input hashes, typed results, consumption, query order and resource settings within each pair.

| Question | Baseline | Comparison | Decision |
| --- | --- | --- | --- |
| How much does this host vary? | `a88840c` | Same wheel digest installed in a second environment | Establish the per-query range with unchanged code. Repeat using the PR baseline for PR-wide claims. |
| What does the follow-up PR change? | #75 at `50b4660` | #76 at `32fdc82` | Evaluate the full 30-commit difference. Record fresh wheel digests. |
| What does the bitmap change? | `a88840c` | `a98f0b8` | Use the [recorded wheel digests](../tools/benchmarks/bitmap-and-readers.md#builds-and-checks). Verify bitmap use per query. |
| Did the proposed fix work? | Exact parent of the proposed change | Candidate with one change | Compare the same affected, unaffected and forced fallback cases. |

1. Start with all 22 queries at SF 0.1, one physical core and spill disabled. For the main comparison use SF 0.25 with four physical cores, four execution lanes, four readers, four DuckDB threads, 8,192-row Arrow batches, 256 MiB tracked memory, one million state rows and 1 GiB spill. Use a fixed CPU list and record activity on sibling threads. Label shared-host runs exploratory.
2. In each comparison run baseline, candidate, candidate, baseline in fresh processes. Use one new session per query per invocation. Match the earlier three warm repeats for the suite. Repeat the focused comparisons with 15 warm actions. For Q4 add a 41-action series. Declare the full warm median primary, with the first three and last 20 of the 41 as separate diagnostics. Keep all samples, including outliers.
3. Report first action, first pull, complete Arrow result and Python conversion separately. Run three profiles after timed actions in focused studies. The [current profiler](../src/QEngine/Execution/OperatorProfiler.cs) measures separate executions. For timing attribution, record action boundaries and worker PID, then sample process CPU, runnable wait, GC and JIT over matching intervals in a separate diagnostic run. If a counter is unavailable, mark it missing. Check instrumentation overhead against a plain run.
4. Require the same direction in both orders and a change larger than the largest absolute unchanged-wheel difference for that query and configuration. Repeat qualifying results on quiet cores before making a release claim. If either order disagrees, retain the evidence and avoid tuning against the average. A resource improvement must name any latency or CPU cost.
5. Rerun all 22 queries on the chosen candidate. Report Q3, Q8, Q11, Q19 and Q20 individually because both prior pairs slowed. Separate Q1 and Q12 controls, Q21 allocation and Q13 worker counts. Require identical verified results, zero outstanding tracked memory and spill after profiling, and no unexplained repeatable loss before recommending promotion.

### Run the first comparison

From the checkout root, set `A` and `B` to the absolute Python executables in two separate installed-wheel environments. For the first control install the same baseline wheel in both. Set the Bash array `CPUS` to four allowed CPU IDs on distinct physical cores. Use a fresh output directory for each pair of environments.

```bash
set -euo pipefail
out=$(mktemp -d)
run_query_comparison() {
  local label=$1
  shift
  python3 scripts/ci/watch_resources.py --interval 0.1 \
    --min-free-ram-bytes 19327352832 --min-free-disk-bytes 21474836480 \
    --disk-path . --disk-path "$out" --report "$out/$label-resources.json" -- \
    scripts/iceberg/offline.sh python3 -m tools.benchmarks.run_tpch_matrix \
    --baseline "$A" --candidate "$B" --cpus "${CPUS[@]}" \
    --runs 1 --batch-size 8192 --output-dir "$out/$label" "$@"
}
run_query_comparison smoke --mode serial --scale-factor 0.1 --warm-repeats 3
run_query_comparison suite --mode parallel-spill --scale-factor 0.25 --warm-repeats 3
printf 'Comparison reports in %s\n' "$out"
```

The matrix runner records both orders and one profile per query. For the focused 15- and 41-action studies use the [per-invocation trial helper](../tools/benchmarks/scale-2026-12-22.md#reproduction) with `--profile-repeats 3`. Its `b` selects the baseline and `t` selects the candidate. Use `bttb` for the first block and `tbbt` for the confirmation block. Use a separate supervisor report per invocation for [phase memory](../tools/benchmarks/tpch.md#memory-by-phase).

## Choose one implementation

| Evidence | Candidate and checks |
| --- | --- |
| Q10 spends most of its extra time copying wide rows | Measure bytes at the join, [aggregation](../src/QEngine/Operators/Aggregates/) and [top-k](../src/QEngine/Operators/Sort/StatefulTopK.cs) boundaries. Delay one measured copy where ownership permits. Keep every grouping column unless uniqueness is proven. Test equal revenue, customer-key ties, late winners, nulls and spill. |
| Q4 hash insertion or lookup regresses | Compare [compact key membership](../src/QEngine/Operators/Joins/CompactJoinKeySet.cs) with the pre-bitmap implementation. Isolate the hash-only path if it removes measured work. Test semi and anti joins with duplicates, zero, extrema, holes and row limits. Keep Q21 bitmap and spill controls. |
| Q9 slows in memory or during replay | Split the SF 0.25 resident case from SF 1 replay. Measure build, probe, index reset, payload copies and partition I/O separately. For [spill replay](../src/QEngine/Operators/Joins/JoinSpill.cs), retain the 65,536 and 65,537 row boundaries, small partitions, skew, duplicate order and both refusal paths. |
| Q5 costs follow the runtime | Verify the [buffered build](../tools/benchmarks/spill-reuse-and-scaling.md#q5-and-q12-controls) and Q12 control. Reproduce with tiering at default first. Use identical overrides on both wheels only for diagnosis. Keep the defaults if gains shift between startup and warm execution. |

## Subsequent work

1. **Q17 and scaling.** Repeat the [eight-core sweep](../tools/benchmarks/bitmap-and-readers.md#fixed-eight-core-sweep) at SF 1. Hold CPU visibility and execution at eight and four respectively while varying readers across one, four and eight. Then hold readers at four and vary execution lanes. Trace [pinned ranges](../src/QEngine/Storage/Parquet/ParquetScanReuse.cs), actual decoder calls, wait time, chunks and native RSS. Compare bounded physical decode sizes while preserving the 8,192-row logical output. Use Q13 to demonstrate parallel aggregation. Verify worker counters before attributing a gain to parallelism.
2. **Q21 reduction.** Test applying exact count predicates before materializing the 313,343 rejected group rows when only the key is projected. Preserve exact counts, aliases, nulls and spill fallback. Compare SF 0.25, SF 1 and the 65,536-row pressure case against the bitmap build.
3. **Iceberg and Spark.** Measure [cold block overfetch](../tools/benchmarks/iceberg-remote-cache.md) on the loopback emulator, with narrow and wide projections and a dataset larger than the cache. Compare fresh, warm RAM and warm disk separately. Keep caching opt-in, the runtime free of PyIceberg and the Spark SQL contract shared. Run the full Spark Classic and JDBC comparisons outside routine CI. Track live-provider and independent physical recovery evidence under [production qualification](roadmap.md#production-qualification).

## Operating limits

Use synthetic inputs, disposable storage and [loopback isolation](../scripts/iceberg/offline.sh). No production tables or live credentials. Use the [resource supervisor](../scripts/ci/watch_resources.py) with the previous host's 18 GiB available RAM and 20 GiB free disk floors, sampling every 100 ms. Stop on a reserve breach, mismatched result or leaked state. Save raw reports locally and publish only reproducible summaries.

Use locked Release builds and the [contributor checks](../CONTRIBUTING.md#verify-locally). Run focused native tests and installed-wheel checks before the full suite. Run Ruff and both mypy profiles for Python changes. Keep benchmarks and endurance work local. Use the existing [CI jobs](ci.md) for correctness and preserve independent approval on `main`.
