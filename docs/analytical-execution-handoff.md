# Analytical execution handoff for Q20 and Q17

> [!NOTE]
> **Completed handoff.** This plan was executed on `codex/bounded-merge-and-worker-latency` (`e400c5d`, `d48f499`, `a4a25cd`). See [decimal-merge-cursors-and-eof.md](../tools/benchmarks/decimal-merge-cursors-and-eof.md) for the verified Q20 reproduction, unchanged-wheel controls, Q17 intermediate trace, accepted changes, and SF 0.1 regression checks. After those commits, `ReadKey` was replaced by `RunCursor` in [DecimalGroupPages.cs](../src/RePark/Operators/Aggregates/DecimalGroupPages.cs) and Q17 writes four intermediate decimal runs instead of five. See [roadmap.md](roadmap.md#current-priorities) for the next unresolved costs.
>
> **Follow-up after the audit.** The [input comparison](../tools/benchmarks/decimal-group-input.md) uses `a93672f` as its baseline and selects `ff1e937`. The [ordering study](../tools/benchmarks/decimal-group-ordering.md) measures the next two changes against `42a80f7`, which builds the same wheel. Use the [current roadmap](roadmap.md#current-priorities) for the next experiment. The steps below preserve the original comparison and shell helpers.

**Start by reproducing the Q20 regression before editing the engine.** The goal is to recover the time and CPU lost in repeated four-core sessions while keeping the smaller Arrow spill files. Q17 intermediate merges come next. The [roadmap](roadmap.md#current-priorities) tracks the broader queue.

## Starting point

At handoff, the public [draft PR #101](https://github.com/TRO-Wolf/repark-dotnet/pull/101) is on `codex/bounded-merge-and-worker-latency`, stacked on [#100](https://github.com/TRO-Wolf/repark-dotnet/pull/100). Its last benchmark report is at `fb7a1c1`. Check the current remote head, branch, working tree and PR base before changing anything. Preserve unrelated work and existing review status. Read [AGENTS.md](../AGENTS.md) and the [performance criteria](roadmap.md#performance-decisions).

| Label | Revision | Purpose |
| --- | --- | --- |
| A | `2b201d2` | Older, wider files. Reproduce the original cost and measure how much is recovered. |
| B | `b40d8e4` | Selected narrower files. Use this build as the baseline for the next optimization. Engine, Python and tests match `fb7a1c1`. |
| D | New candidate based on B | Change one measured cost. Record its exact revision and wheel hash. |

The [original report](../tools/benchmarks/decimal-run-widths.md#builds-and-method) gives the wheel digests and environment. C was the packed sorting trial at `66b951b`. It slowed complete Q20 sessions and was reverted in `83f4613`. Leave sorting, JIT settings, reader counts and resource defaults unchanged. If the branch has advanced, measure the new head against B separately before attributing any difference to D.

### What to reproduce

Generated TPC-H inputs at scale factor (SF) 0.25 contained 1,499,579 lineitem rows. Four cores, four Parquet readers, 8,192 rows per batch, 32,768 state rows, 64 MiB tracked memory and 1 GiB live spill were used. These are logical IPC bytes on tmpfs. Physical SSD throughput remains unmeasured.

| Prior measurement, A → B | Q20 | Q17 |
| --- | ---: | ---: |
| Total spill writes per action | 8.99 → 6.61 MiB | 18.90 → 14.61 MiB |
| Peak live spill | 8.59 → 6.21 MiB | 6.17 → 4.64 MiB |
| All spill runs per action | 24 → 24 | 55 → 55 |
| Decimal files only, initial + intermediate on B | 8 + 0 | 34 + 5 |

[Q20 sessions](../tools/benchmarks/decimal-run-widths.md#q20-startup-and-repeated-actions) went from 9.56 to 10.17 seconds for 40 actions (+6.4%). Worker CPU went from 14.90 to 15.96 seconds (+7.1%). Both paired increases exceeded variation between repeats of each build. The first call moved just +0.3%. Q17 warm medians fell 8.5–9.5%, but whole sessions took 0.2–1.2% longer. These are shared-host observations. Compare paired changes on the new host instead of setting absolute timing thresholds.

## Prepare an isolated run

1. Use Linux and the same Bash session from the repository root throughout. Follow the [RAM-backed setup](../tools/benchmarks/ram-backed-analytical-checks.md#reproduce-safely-on-linux) **only through the definition of `run_checked`**. Select four allowed logical CPUs on distinct physical cores in `cpus`. The historical capability flag in the later example does not apply here.
2. Use a new private executable tmpfs directory. Keep source archives, build outputs, Python environments, temporary files, bundle extraction, spill and reports there. The prior run used supervisor thresholds of 40 GiB available RAM and 18 GiB free on each filesystem, with 250 ms sampling. Check RAM, swap, disk and tmpfs before each substantial run. Stop on a supervisor trip or sustained swap growth. Reduce concurrent work if headroom is low. Keep datasets off SSD.
3. Build [Release wheels](../tools/benchmarks/decimal-spill-sort-startup.md#reproduction) from separate clean source archives using [the pinned SDK](../global.json) and locked dependencies. Use Python 3.12 and the [offline TPC-H dependencies](../tools/benchmarks/tpch.md#setup). Install each wheel in a separate environment and record SHA-256. Set `A` and `B` to the absolute paths of their **Python executables**. Set `D` the same way after building a candidate. Keep one copy of the benchmark drivers fixed across builds.
4. Run data tests through `run_checked`, which wraps the [resource supervisor](../scripts/ci/watch_resources.py) and [loopback isolation](../scripts/iceberg/offline.sh). Use generated data only, with no live credentials or production tables. Run measurements sequentially. The previous scratch directory was removed.

## 1. Reproduce and localize Q20

Run this block after setup. Each invocation uses one fresh worker and one worker prestarted with parsing per leg. Each worker performs a first action and 39 warm calls. Four legs yield 320 checked actions.

```bash
test "${#cpus[@]}" -eq 4
cores=$(IFS=,; echo "${cpus[*]}")
q20_sessions() {
    local label=$1 left=$2 right=$3 leg=0 interpreter
    for interpreter in "$left" "$right" "$right" "$left"; do
        leg=$((leg+1))
        run_checked "$label-$leg" taskset -c "$cores" "$interpreter" \
            -m tools.benchmarks.tpch_cold_actions --query 20 --scale-factor .25 \
            --runs 1 --warm-repeats 39 --batch-size 8192 \
            --max-memory-bytes 67108864 --max-state-rows 32768 --max-spill-bytes 1073741824 \
            --execution-parallelism 4 --parquet-parallelism 4 --worker-totals --worker-residency \
            --output "$scratch/$label-$leg.json"
    done
}
q20_sessions reproduce "$A" "$B"
```

**Read the results before proposing a patch.** In each JSON file check `verified`, input hashes, output schema, CPU placement, worker identity and zero remaining spill files. In each sample sum `actions[].seconds` and `actions[].action_counters.worker_cpu_seconds` separately. Keep fresh and prestarted results visible, then average the two session totals per leg to match the report. Compare legs 2 vs 1 and 3 vs 4, and measure same-build variation with 4 vs 1 and 3 vs 2. Separate the first action and warm calls 1–13, 14–26 and 27–39. The largest gap was early on four cores and late in the one-core control.

- **If the regression disappears or reverses**, run `q20_sessions reverse "$B" "$A"` and an unchanged-wheel control using two installations of B. Check load, inputs, affinity and runtime identity. If the difference stays within repeat variation, document that outcome and proceed to Q17.
- **If it persists**, use separate diagnostic builds to compare A and B. Keep uninstrumented installed wheels for the decision. The earlier [stage timings](../tools/benchmarks/decimal-run-widths.md#where-the-time-went) measured a large final merge on A. They do not identify what made B slower.

| Question | Where to look | Evidence to collect |
| --- | --- | --- |
| Did physical reads change? | [Parquet counters](operations.md#measure-parquet-pulls-and-waits) and [operator self time](operations.md#find-expensive-aggregate-stages) | Pull waits, decode calls, rows and bytes. Separate scan work from aggregation. |
| Did narrower columns change page costs? | [DecimalGroupPages](../src/RePark/Operators/Aggregates/DecimalGroupPages.cs) and [SortCursor.Load](../src/RePark/Operators/Sort/StatefulExternalSort.cs) | Count pages and time bounds checks, IPC write, page load and Arrow output separately. Filter shared cursor diagnostics to decimal runs. |
| Is merging more expensive per row? | [DecimalGroupRuns](../src/RePark/Operators/Aggregates/DecimalGroupRuns.cs), especially `MergePairs` and `ReadKey`, plus `AddPartial` in the pages file | Count input rows, groups and queue updates. Exclude nested page I/O and time paused while yielding output. Avoid a stopwatch per row. |
| Are compilation, GC or scheduling involved? | [Action diagnostic](../tools/benchmarks/tpch-cold-actions.md) | Compare separate runs with `--worker-runtime-deltas` or `--thread-scheduler`. Keep the extra observed session separate. Missing runnable wait is unknown. Context switches do not measure wait duration. |

Choose the largest reproducible **increase** in exclusive time. For example, if repeated integer access dominates, test selecting the typed reader once per batch. Keep mixed widths, validity bits and batch lifetimes intact. Write a focused regression test before changing that path. Keep the change in C#.

## 2. Test a single change

If proceeding directly to Q17, define the helper and the `bounded` array below, then skip the calls until the Q17 candidate is ready. Otherwise, after the focused tests pass and D is installed, compare B with D. Use a new label for each repeat. The matrix runs both orders and collects profiles separately. Each row below specifies scale, sessions per leg, warm repeats and profiles after the interpreter paths.

```bash
matrix() {
    local name=$1 left=$2 right=$3 scale=$4 sessions=$5 warm=$6 profiles=$7
    shift 7
    run_checked "$name" python3 -m tools.benchmarks.run_tpch_matrix \
        --baseline "$left" --candidate "$right" --cpus "${cpus[@]}" \
        --scale-factor "$scale" --runs "$sessions" --warm-repeats "$warm" \
        --profile-repeats "$profiles" --output-dir "$scratch/$name" "$@"
}
bounded=(--mode parallel-spill --spill bounded)
q20_sessions candidate "$B" "$D"
matrix focus "$B" "$D" .25 1 8 3 "${bounded[@]}" --queries 20,17 --schema-timings
matrix swapped "$D" "$B" .25 1 12 3 "${bounded[@]}" --queries 17,20 --schema-timings
matrix single "$B" "$D" .25 1 30 3 --mode bounded --queries 20 --schema-timings
```

Use the actual wheel identities when interpreting `pair-1-0.json` and `pair-2-0.json`. In `swapped`, D is the matrix baseline. Compare complete sessions, first schema, first batch, warm medians, CPU, allocations, GC pauses, RSS, tracked state, writes and peak live spill. Keep process counters separate from driving-thread allocations.

**Decision for Q20.** Keep a latency change if both paired session gains over B exceed same-build variation, CPU and startup do not reproducibly worsen, and the spill savings hold. For a promising result, run `q20_sessions recovery "$A" "$D"` to quantify any remaining gap to A. Report partial recovery explicitly. If a change only speeds up an isolated stage or fails a correctness check, remove it and record the evidence.

## 3. Investigate Q17 independently

Start from the last accepted build. Give the next experiment its own revision and compare it with that baseline. Reuse the two SF 0.25 matrix orders above. Q17 did not spill at SF 0.1.

1. Trace `AddRun`, `Consolidate` and `MergeCounts` in [DecimalGroupRuns](../src/RePark/Operators/Aggregates/DecimalGroupRuns.cs). For each of the five intermediate files record inputs, rows consumed and emitted, pages, bytes read and rewritten, live bytes while both generations exist and exclusive elapsed time. Distinguish the final tail from full eight-reader carries.
2. If rewrites dominate, use those counts to model whether a different grouping would eliminate a pass. If merging dominates, inspect repeated key reads and matching-head comparisons first. Preserve the eight-reader limit, memory charges and deletion of input files only after successful output. Check disk limits while old and new runs coexist.
3. Preserve the [864-key fixture](../tools/benchmarks/dense-refill-and-worker-counters.md#recurring-keys) with zero spills. Accept a speed claim only on complete sessions in both orders. For a resource-only gain, report the latency cost separately. Repeat Q20 against the accepted baseline to detect cross-query regressions.

## 4. Verify and hand back

Run the controls below for the proposed final build. Set `B` and `D` to the selected baseline and final interpreter respectively. Use the original B as an additional control if two changes have accumulated.

```bash
matrix repeat "$B" "$D" .1 3 7 2 "${bounded[@]}" --queries 7,15,17,18,20 --schema-timings
matrix cpu "$B" "$D" .1 2 8 3 "${bounded[@]}" --queries 19,11,9,4
matrix startup "$D" "$B" .1 7 4 3 --mode serial --queries 20,18,3 --schema-timings
matrix all-serial "$B" "$D" .1 1 2 1 --mode serial
matrix all-bounded "$B" "$D" .1 1 2 1 "${bounded[@]}"
```

- **Read individual regressions.** Prior [control runs](../tools/benchmarks/decimal-run-widths.md#regression-controls-at-sf-01) showed Q19 CPU up 12.2%, Q7 and Q15 warm times up 1.3% and 1.1%, and Q4 up 5.1% within variation. Check Q18 and Q3 startup, plus Q9 and Q21 CPU and RSS. Repeat outliers in reverse order before changing unrelated operators.
- **Prove equivalence.** Compare ordered values and schemas with the general reducer and generated query results with DuckDB. Filter the Release test project with `--filter FullyQualifiedName~PairDecimalGroupTests`. Cover [widths](../tests/RePark.Tests/DecimalRunWidthTests.cs), [pair spills](../tests/RePark.Tests/DecimalPairSpillTests.cs) and [matching counts](../tests/RePark.Tests/DecimalSumCountSpillTests.cs). Include nullable keys and amounts, signed limits, mixed-width carries, duplicate groups, wide cancellation, final overflow, hard quotas, cancellation and retained batches. Require zero leaked tracked resources or files.
- **Verify the selected tree.** Follow [local verification](../CONTRIBUTING.md#verify-locally) in scratch with a locked restore, Release solution tests and [installed-wheel Python tests](../scripts/verify_release.sh). Include [benchmark tests](../tests/benchmarks) explicitly. Run Ruff and mypy for Python changes. Follow the [adapter checks](../scripts/spark/README.md) for adapter edits. Keep timing and scale tests local.
- **Deliver the decision.** Put a concise report under [tools/benchmarks](../tools/benchmarks/README.md), link it from the index and update the [roadmap](roadmap.md#current-priorities). Include build hashes, commands, inputs, host limits, both pairs, repeat variation, accepted and rejected changes, tests and open questions. Keep raw reports and machine paths out of Git. Remove only this run's scratch after saving the summary. Commit and push the reviewed changes to the public feature branch, verify the remote SHA and report the PR status and the next unresolved cost.
