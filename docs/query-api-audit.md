# Local query API audit

## 0.100.0 rerun against Classic Spark 4.3.0

A fresh local rerun on package `0.100.0` (Release wheel `repark_dotnet-0.100.0-py3-none-linux_x86_64.whl`, SHA-256 `6b2909b71ac20045bab611b4969b765de75db98d2555eaec6288eb2b9479177c`) compared `scripts/spark/probe_query_api.py --include-search` against Classic PySpark 4.3.0 with Java 21 (CPython 3.12.3, PyArrow 26.0.1 in both isolated environments).

- **Generated orders and UTF-8 search parity:** **12 of 12** queries matched PySpark 4.3.0 on schemas and typed row multiplicities (`fixture` SHA-256 `f84c622ba481db5c47436e0e214e5d2c79fb21500a858f714bd4ec0a4bf1932d`, `comments` SHA-256 `f9c405be0a5f4cb6fa2e91e58fc1975a29ab1a8c9368cf5144911ef1e7bb382a`).
- **Behavior probes (all earlier 0.89–0.93 gaps closed):**

| Probe | PySpark 4.3.0 | RePark .NET `0.100.0` Spark façade |
| --- | --- | --- |
| `getOrCreate()` reuse | `true` | `true` |
| `SELECT 5 / 2 AS q` without a table | `2.5` | `2.5` |
| Named parameter binding (`args={"x": 1}`) | `1` | `1` |
| Blank filter (`df.filter("   ")`) | `ParseException` | `ParseException` |
| Missing table (`spark.table("missing")`) | `AnalysisException` | `AnalysisException` |
| Post-`stop()` lookup | — | `RuntimeError` |

- **Minimal install floor check:** `scripts/check_minimal_install.py --wheel <wheel>` passed on CPython `3.10.20` with only `pyarrow==18.0.0` and `repark-dotnet==0.100.0` (`uv pip check` clean).
- Spark 3.5 qualification ended in December 2026; active verification uses Spark 4.3 Classic/Connect and Spark 4.1.4 / Iceberg 1.12.0 JDBC. See the [December 21 rerun](audit-2026-12-21.md#spark-and-python) and [delivery plan](roadmap.md#current-priorities) for current status.

---

## Historical 0.89–0.93 audit observations

The sections below preserve the original 0.89–0.93 development-wheel observations (distribution `0.88.0`, [Q1 comparison](../tools/benchmarks/q1-filtered-groups.md)). No aliases, implicit sessions or SQL syntax were retroactively altered in the historical tables.

## 0.93 text filters and wheel recovery

The [local probe](../scripts/spark/probe_query_api.py) keeps its six original order queries by default. With `--include-search` it adds six filters on a nullable UTF-8 Parquet column. The cases include ordered literal runs, negative matches, prefix and Unicode suffix tests, overlapping anchors and consecutive wildcards. The fixture has 144 rows across three groups and includes nulls, empty strings, embedded newlines and multibyte characters. The comparison checks both fixture digests, the complete query list, schema and row multiplicity. It makes no ordering assertion.

All 12 cases matched the [0.93 candidate](../tools/benchmarks/utf8-search.md#reproduce-the-comparisons) on Classic 3.5.8 with Java 17, Classic 4.3.0 with Java 21 and Rust Repark 1.5.5. We used CPython 3.12.3 and PyArrow 26.0.1 throughout. The comments file set SHA-256 was `f9c405be0a5f4cb6fa2e91e58fc1975a29ab1a8c9368cf5144911ef1e7bb382a`. The positive and negative ordered-run filters matched 36 and 99 rows respectively. Nine nulls matched neither. Prefix, suffix and anchor cases each matched 18 rows and the consecutive-wildcard case matched 27.

The local Rust reference required a matching debug extension, SHA-256 `a3e9ff03491ef29251c83b917540d932ad69d71acf15d3f289b20d50d5245b27`, and Pydantic 2.13.4. A stale extension next to the reference sources could not import the exception classes. We isolated the working build and repeated the comparison in a clean environment. The debug build was used for correctness only. Neither Rust Repark nor PyIceberg is a runtime dependency of RePark .NET.

Use the [probe commands below](#repeat-locally) with `--include-search` on every invocation. The generated orders digest is unchanged. Spark 3.5.8 uses Java 17 and Spark 4.3.0 uses Java 21. Keep the Rust extension in its own environment and match PyArrow versions across engines.

### Upgrade and rollback rehearsal

Use a fresh, disposable virtual environment for this check. Prepopulate the local package cache with CPython 3.10 and PyArrow 18.0.0. Set `A_WHEEL` and `B_WHEEL` to the two local wheel paths from the [0.93 comparison](../tools/benchmarks/utf8-search.md#reproduce-the-comparisons). They report the same distribution version, so the check forces replacement and compares the installed native executable with the exact bytes in the requested wheel.

```bash
set -eu
scratch=$(mktemp -d)
uv venv --offline --python 3.10 "$scratch/env"
py="$scratch/env/bin/python"
uv pip install --offline --python "$py" pyarrow==18.0.0
for wheel in "$A_WHEEL" "$B_WHEEL" "$A_WHEEL"; do
  uv pip install --offline --python "$py" --reinstall --no-deps "$wheel"
  scripts/iceberg/offline.sh "$py" -I scripts/check_minimal_install.py --wheel "$wheel"
done
```

All three installations passed on CPython 3.10.20 with only RePark .NET and PyArrow 18.0.0. Deliberately checking the rolled-back installation against B failed as expected. The [installation probe](../scripts/check_minimal_install.py) runs a successful search, forces a state-limit failure on a sort and checks that a later search returns the right values on the same worker with no retained query or spill charges. It also checks the decimal, Arrow and session behavior below. This covers local wheel replacement and query failure recovery. Restoring distributed workers, live catalogs and persisted table state requires separate drills.

## Earlier candidate results

**0.92 profiles and conversion.** Both builders can read [explicit TOML profiles](spark-batch.md#explicit-session-profiles) and both DataFrame spellings can convert directly from Arrow to Polars. The [development wheel](../tools/benchmarks/operator-profiles.md) passed 42 installed-wheel `s0` checks on Classic 3.5.8 with Java 17 and 46 on Classic 4.3.0 with Java 21. Those comparisons cover the shared SQL subset. The [profile tests](../tests/spark/test_repark_profiles.py) separately check selection, overrides, session isolation, catalog replacement and Polars conversion. Automatic Repark environment discovery and a complete Rust Repark differential remain outside this comparison.

**0.91 SELECT follow-up.** [Numeric literals](types.md#numeric-literals-in-select) now retain decimal scale through the native session, `SparkSession.sql` and `repark_dotnet.sql`. The installed [development wheel](../tools/benchmarks/decimal-scans.md) passed 42 tests on Classic 3.5.8 with Java 17 and 46 on 4.3.0 with Java 21 in the `s0` phase. This adds five schema and result checks and three ANSI failure checks to each profile. Both Python SQL entry points ran all eight source-free result queries and three error cases. The minimal CPython 3.10 and PyArrow 18 install also passed.

| Classic condition | RePark .NET code |
| --- | --- |
| `DIVIDE_BY_ZERO` | `division_by_zero` |
| `CAST_OVERFLOW` | `numeric_overflow` |
| `NUMERIC_VALUE_OUT_OF_RANGE` (including the 4.3 subcondition) | `numeric_overflow` |

These cases check the mapping while preserving RePark .NET's existing exception classes. Float32 scalar literals, parameter binding and version-specific nullability for mixed decimal `BETWEEN` remain open. The earlier observations below describe their original builds.

**0.90 follow-up.** The [Repark-style entry points](spark-batch.md#repark-style-sql) and table-free SELECT are now in the development checkout. The 0.89 observations below describe the earlier wheel. The 0.90 [Classic comparisons](../scripts/spark/test_generated_orders.py) add three source-free queries and two invoice aggregates to the six order queries. All eleven matched Spark 3.5.8 and 4.3.0 on schemas and typed rows. Parameter binding and error-class differences remain open.

The installed-wheel `s0` [matrix](../scripts/spark/case-matrix.json) passed 34 tests on Classic 3.5.8 with Java 17 and 38 on 4.3.0 with Java 21. Both profiles require the three source-free cases and compare decimal amounts adjusted for tax and discounts plus per-account distinct item counts. The [performance follow-up](../tools/benchmarks/q1-q21-followup.md) records the development wheel identity. Spark 3.5 still lists the order-sensitive aggregate, temporal decimal and ranking cases as unsupported, plus a known decimal overflow difference. The composed pipeline case remains pending in both profiles. The [minimal install check](../scripts/check_minimal_install.py) also passed on CPython 3.10.20 with only PyArrow 18.0.0 and the development wheel. It now checks discovery, implicit cleanup and deferred catalog imports.

## What ran

The [API probe](../scripts/spark/probe_query_api.py) inspects Python signatures in separate installations, registers a disposable view and runs each query through a session. It compares file digests, schema JSON and typed row multiplicities. It also records selected behavior differences. A successful comparison covers the six result sets only.

| Run | Installation | Result |
| --- | --- | --- |
| [Generated orders](../scripts/spark/test_generated_orders.py) | Candidate versus Classic Spark 3.5.8 with Java 17 and 4.3.0 with Java 21 | 6 of 6 in each profile |
| [API probe](../scripts/spark/probe_query_api.py) | Candidate, Classic Spark 4.3.0 and a local Rust Repark 1.5.5 development build | 6 of 6 per comparison, differences below |
| [Minimal install](../scripts/check_minimal_install.py) | CPython 3.10.20, PyArrow 18.0.0 and the candidate, Linux x86-64 | Native and Spark-style decimal SQL, Arrow, collected rows, worker profiling and explicit stop passed |

The [fixture and SQL](../scripts/spark/fixtures.py) use 18 rows in four files including an empty part. Both columns are nullable signed 64-bit integers. The API probe used CPython 3.12.3 and PyArrow 26.0.1. The file set SHA-256 was `f84c622ba481db5c47436e0e214e5d2c79fb21500a858f714bd4ec0a4bf1932d`. Positive amounts returned 11 rows, missing fields 4, credits 4, grouped totals 6, grouped counts 6 and distinct pairs 15. No query orders its result. The [Classic runner](../scripts/spark/classic.py) sets UTC, ANSI mode, case-insensitive resolution and four shuffle partitions. All fixture identifiers use matching case.

This is a local batch sample. It excludes mixed-case identifiers, DDL and writes, Iceberg catalogs, external clusters, the executor bridge, Connect, Python UDFs and full-library parity. Rust Repark was used only as an external reference. Its separate module-level native ANSI dialect is outside the target. The engine and wheel have no Rust Repark or PyIceberg dependency.

## User-visible differences

The following signature checks use PySpark 4.3.0. A shared spelling alone does not establish equivalent semantics. See the [session implementation](../python/repark_dotnet/spark/sql/session.py), [DataFrame implementation](../python/repark_dotnet/spark/sql/dataframe.py) and [façade tests](../tests/spark/test_spark_facade.py).

| Call | Reference behavior | Candidate and follow-up |
| --- | --- | --- |
| Session builder | All three reuse the session on a second `getOrCreate()`. Rust Repark also exposes `get_or_create()`. | RePark .NET consults the thread's active session, then the default. `create()` creates a new session. Reconfiguring a fixed engine limit on reuse can raise `ValueError`. Test thread ownership and view isolation before introducing implicit lookup. |
| `sql` | PySpark accepts `sqlQuery`, `args=None` and keyword parameters. Rust Repark's session takes `query: str`. Rust Repark also has a module function. | RePark .NET accepts `sqlQuery` and optional Iceberg write identifiers. Binding `:x` with `args={"x": 1}` returns 1 in PySpark, raises `TypeError` in Rust Repark and `NotImplementedError` in RePark .NET. There is no RePark .NET module-level SQL entry point in that audited build. |
| `createDataFrame` | PySpark accepts iterable, RDD and conversion inputs, with `schema=None`, `samplingRatio=None`, `verifySchema=True`. Rust Repark exposes `create_dataframe(data, schema=None)` and camel case. | RePark .NET accepts local rows, mappings and Arrow inputs. It stages local data and rejects sampling and disabling verification. Check [input verification](../tests/spark/test_spark_verified_inputs.py) before aliasing. |
| Reading and views | Rust Repark also offers `read_parquet(path)` and `create_or_replace_temp_view(name)`. | All three used `read.parquet(path)` and `createOrReplaceTempView(name)`. The latter changes subsequent resolution in the same session. `table` takes `tableName` in RePark .NET and PySpark, `table_name` in Rust Repark. |
| Filtering, grouping and output | The common API includes `filter`, `where`, `select`, `groupBy`, `collect` and `toArrow`. Rust Repark additionally exposes `group_by` and `to_arrow`. | RePark .NET accepts a SQL string or Column filter. Do not infer PySpark's ordinal grouping support from the variadic signature. `collect()` materializes named Rows in the Spark façade and dictionaries in the core session. `toArrow()` materializes a table. |
| Cleanup | RePark .NET and Rust Repark raise `RuntimeError` when looking up the view after `stop()`. | A context manager is optional. RePark .NET `stop()` closes the owned session and removes matching active and default references. An implicit helper must leave a caller-owned session usable. |

| Probe | PySpark 4.3.0 | Rust Repark session | RePark .NET Spark façade |
| --- | --- | --- | --- |
| `SELECT 5 / 2 AS q` without a table | 2.5 | 2.5 | `QueryError` |
| Blank filter | `ParseException` | `ParseException` | `ValueError` |
| Missing table | `AnalysisException` | `AnalysisException` | `KeyError` |

Prioritize the missing scalar SQL case and error mapping before claiming drop-in compatibility. Keep one Spark SQL planner for either Python spelling. Future wrappers should prove equivalent plans, session ownership and the absence of extra worker launches or result conversions.

## Repeat locally

Use separate, fresh environments. Set `QE`, `SPARK` and `REPARK` to absolute Python executable paths and `WHEEL` to the candidate wheel. Install the same PyArrow build in all comparison environments. The Rust reference requires its own working native extension. Run from the checkout root with Java 21 for Spark 4.3.0. Use disposable home directories and loopback isolation for each process.

```bash
set -eu
out=$(mktemp -d)
probe=scripts/spark/probe_query_api.py
scripts/iceberg/offline.sh "$QE" "$probe" repark_dotnet --output "$out/repark_dotnet.json"
scripts/iceberg/offline.sh env JAVA_HOME="$JAVA_HOME" PYSPARK_PYTHON="$SPARK" \
  "$SPARK" "$probe" pyspark --reference "$out/repark_dotnet.json" --output "$out/spark.json"
scripts/iceberg/offline.sh "$REPARK" "$probe" repark \
  --reference "$out/repark_dotnet.json" --output "$out/repark.json"

uv venv --python 3.10 "$out/floor"
uv pip install --python "$out/floor/bin/python" pyarrow==18.0.0 "$WHEEL"
uv pip check --python "$out/floor/bin/python"
scripts/iceberg/offline.sh "$out/floor/bin/python" -I scripts/check_minimal_install.py
```

For the two Classic profiles, use the [Spark test environments](../scripts/spark/README.md) with their matching JDKs and run `python -m pytest -q scripts/spark/test_generated_orders.py` under the same isolation. The floor check exercises a clean base installation only. Optional integrations have separate dependencies and version requirements.
