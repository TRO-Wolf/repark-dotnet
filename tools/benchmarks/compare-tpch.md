# Compare TPC-H artifacts

Run the dependency-free comparator on two JSON reports from `tools/benchmarks/tpch.py`.

```bash
python3 tools/benchmarks/compare_tpch.py baseline.json candidate.json \
  --allow-version-change --max-regression-percent 10 --output comparison.json
```

By default, inputs (including SHA-256), generator, host/runtime, resource limits,
query selection/order, SQL, typed ordered results and execution controls must match.
Version changes require `--allow-version-change`. Allow a deliberate control change
with a repeatable flag, for example `--allow-control no_parallel_join_probe`.
`--allow-control runs` permits different session counts. SQL, inputs and result identity cannot be waived.

If the candidate advertises one additional worker capability, pass
`--expect-added-capability streamingStateStep` to the comparator or
`run_tpch_matrix`, substituting the name you expect. The comparison fails
unless that entry is new and removing it gives the original ordered list.
The pair report records both lists. The matrix still checks baseline repeats
without this exception. The worker protocol must match throughout.

`--allow-control batch_size` permits different RePark .NET logical batch sizes.
The original driver used the session default of 8,192 rows, so v1 reports
without `batch_size` compare as 8,192. An explicit value must be a positive
signed 32-bit integer, even when the control may differ.

To compare Arrow allocators, set `ARROW_DEFAULT_MEMORY_POOL` before starting
the driver and pass `--expect-arrow-pool` with the expected backend name.
This option checks each existing .NET worker after its timed actions and
any profiles. It issues a read-only memory request without releasing pages.
Use `--allow-control arrow_pool` only when deliberately changing pools.
Both artifacts must identify the actual pool for every query and session.
A missing worker, mismatched backend or missing observation invalidates
the comparison. An ordinary run without the option can still use older wheels.

The driver records the four `DOTNET_` and `COMPlus_` overrides for
`TieredCompilation` and `TieredPGO` in `dotnet_tiering`. An empty object means
none were set. Older reports lack the field and their overrides are unknown.
Use `--allow-control dotnet_tiering` for an intentional experiment or a
comparison with a legacy report after checking its launch command. The
comparator reports both settings in `differences`. It rejects other names
and values outside the strings `"0"` and `"1"` even with the allowance.

The comparator also checks `repark_dotnet.output_schema` for each query, including
Arrow field order, names, nullability, integer width and decimal precision
and scale. It reports the matched schema alongside the result digest.
Two legacy reports without schemas can still compare normalized values.
When only one report has schema evidence, rerun both wheels with the same
current driver. A version or control allowance cannot waive schema drift.

The JSON includes each engine's cold/warm medians, sample counts,
population variances in seconds squared, candidate/baseline ratios, result identity
and native/DuckDB memory and spill peaks. Both artifacts must agree on
[`--phase-timings`](tpch.md#separating-startup-scanning-and-materialization).
In that mode the comparator checks every phase sample, including the ordering
of first pull and Arrow completion and the sum of Arrow and conversion time.
It reports medians under `phase_median_seconds`.

Ratios below one are faster. `--max-regression-percent` gates each query's RePark .NET
warm median. Cold and DuckDB timings remain visible. Equality at the threshold passes.
The command exits with **0** for comparable, passing results, **1** when a threshold
is exceeded, and **2** for invalid or incomparable evidence. Invalid evidence produces
a JSON error instead of ratios.

Validation requires successful verification, positive finite raw timings,
consistent medians, required resource counters, matching output row counts, clean
native accounts, quota compliance and no writes when spill is disabled. Duplicate
JSON keys and unsupported result markers are rejected. This establishes internal
consistency and declared identities. It cannot authenticate provenance or detect
self-consistent fabricated measurements. Resources come from separate profiles after
the timed actions. Native process working set may cover the worker's lifetime.
Small sample counts do not establish statistical confidence.

See the [evidence guide](tpch-evidence.md) for session and profile validation,
optional memory and schema measurements, and [both execution orders](tpch-evidence.md#compare-both-execution-orders).

Only the standard library is needed by the CLI. Its tests need pytest.

```bash
python3 -m pytest --noconftest tests/benchmarks/test_compare_tpch.py
```

`--noconftest` keeps the repository's unrelated native/remote fixtures out of this
standalone test run.
