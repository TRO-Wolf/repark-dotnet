# Working on RePark .NET

Start with the [delivery plan](docs/roadmap.md), [source map](docs/architecture.md#source-map) and [contributing guide](CONTRIBUTING.md). The Python distribution is named `repark-dotnet` (import `repark_dotnet`), with C# solution `RePark.slnx` and CLI `RePark.Cli`. Start query work with the [current performance priorities](docs/roadmap.md#current-priorities). Check the source and tests before describing a feature as available.

## Priorities

1. Protect typed results, data integrity, snapshot isolation, retry identity, cancellation and memory and disk limits. Fix regressions in these guarantees first.
2. Treat query speed and resource efficiency as release priorities. Within the requested scope, prioritize the largest measured end-to-end cost. Pair feature work with a check of the affected execution path.
3. Target one Spark SQL dialect for PySpark-style and Repark-style calls. Keep planning, computation, storage and commit authority in C#. Keep Python typed and thin. Use the same plans for equivalent calls. Keep Rust Repark and PyIceberg out of runtime dependencies.

## When changing a query path

- **Measure first.** Name the workload, baseline, suspected bottleneck and success criterion. Use an installed Release wheel and generated inputs. Start with the smallest representative [benchmark](tools/benchmarks/README.md). Profile separately from timed execution. Use [exclusive operator costs](docs/operations.md#find-expensive-aggregate-stages) to locate the work.
- **Reduce work before adding complexity.** Check projection and filter pushdown, pruning and intermediate materialization. Keep Arrow data columnar. Look for per-row allocations, boxing, repeated decoding, Python round trips and copies. Use vectorization, pooling, fusion or parallelism when a profile supports the change. Account for retained buffers and preserve ownership through exceptions, cancellation and early disposal.
- **Prove equivalence.** Compare optimized and general paths. Check schema, nulls, duplicate multiplicity, defined ordering, decimal precision, overflow and errors. Exercise empty, skewed and spill-triggering cases where relevant. For writes, check replay, conflicts and historical reads on disposable tables.
- **Compare fairly.** Alternate baseline and candidate order on identical inputs and limits. Separate cold start, first batch, warm execution and result conversion. Record allocation scope, GC activity where available, process-tree RSS, tracked state and spill. The operator profiler measures allocations on the driving thread only. Never infer whole-process allocation from it.
- **Report the decision.** Follow the [performance criteria](docs/roadmap.md#performance-decisions). Include the command, revision and wheel identity, input size, controls, repetitions, variation, individual regressions and resource trade-offs. Mark unmeasured effects explicitly. Keep a simpler implementation when a proposed fast path has no reproducible benefit.

## Verification and delivery

- Use [the pinned SDK](global.json), locked dependencies and Release builds. Add focused tests for changed behavior. Run `scripts/check_python.sh` for Python changes, including Ruff and mypy. Use the [installed-wheel matrix](scripts/spark/README.md) for adapter changes and [release checks](scripts/verify_release.sh) for packaging changes.
- Use synthetic data, disposable catalogs and [loopback isolation](scripts/iceberg/offline.sh) for local data tests. Never test against production tables or use live credentials. Watch available RAM and free disk with the [resource supervisor](scripts/ci/watch_resources.py) during substantial runs. Respect existing quotas and stop before exhausting the host.
- Keep targeted correctness tests in [hosted CI](docs/ci.md). Run paired comparisons, scale tests and endurance drills locally or by explicit dispatch. Avoid wall-clock pass criteria on shared runners. Documentation-only changes need link and consistency checks.
- Work on a branch and use a pull request for `main`. Respect review rules. Keep local paths, credentials, private data and raw machine reports out of commits. Link reproducible public evidence when publishing results.
