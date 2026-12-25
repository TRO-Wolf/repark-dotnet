"""Independent Java Iceberg reference for native composite-key SQL MERGE."""

from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass

from _sql_merge import _advance, _inspect, _metadata, _State
from pyspark.sql import SparkSession
from repark_dotnet.iceberg import NativeCatalog
from repark_dotnet.spark.sql import SparkSession as NativeSparkSession

Key = int | str | None
Row = tuple[Key, Key, int, int]
SourceRow = tuple[Key, Key, int, int, str]
Revisions = dict[str, list[tuple[str, _State, list[Row]]]]
MERGE = (
    "MERGE INTO {target} AS t USING {source} AS s ON {condition} "
    "WHEN MATCHED AND s.action = 'delete' THEN DELETE "
    "WHEN MATCHED AND s.action = 'update' THEN UPDATE SET part = t.part + s.part, value = t.part + s.value "
    "WHEN NOT MATCHED AND s.action = 'insert' THEN "
    "INSERT (a, d, part, value) VALUES (s.b, s.c, s.part, s.value)"
)


@dataclass(frozen=True)
class _Case:
    kind: str
    types: tuple[str, str]
    condition: str
    first: list[Row]
    incoming: list[SourceRow]
    expected: list[Row]

    @property
    def target(self) -> str:
        return f"lab.ns.native_composite_merge_{self.kind}"

    @property
    def control(self) -> str:
        return f"lab.ns.spark_composite_merge_{self.kind}"

    @property
    def source(self) -> str:
        return f"lab.ns.composite_merge_source_{self.kind}"

    def sql(self, target: str) -> str:
        return MERGE.format(target=target, source=self.source, condition=self.condition)


def _cases() -> list[_Case]:
    first: list[Row] = [
        (1, "alpha", 1, 10),
        (1, "beta", 1, 20),
        (2, "alpha", 1, 30),
        (2, "repeat", 1, 40),
        (2, "repeat", 1, 41),
        (None, "alpha", 1, 90),
        (1, None, 1, 91),
        (None, None, 1, 92),
        (101, "keep", 2, 1010),
        (102, "keep", 2, 1020),
        (102, "keep", 2, 1020),
        (201, "keep", 3, 2010),
        (202, "keep", 3, 2020),
    ]
    return [
        _Case(
            "bigint_string",
            ("BIGINT", "STRING"),
            "t.a = s.b AND s.c = t.d",
            first,
            [
                (1, "alpha", 11, 100, "delete"),
                (1, "beta", 12, 200, "update"),
                (2, "alpha", 99, 999, "ignore"),
                (2, "repeat", 14, 400, "update"),
                (4, "new", 4, 500, "insert"),
                (None, "alpha", 4, 900, "insert"),
                (None, "alpha", 4, 903, "insert"),
                (1, None, 4, 901, "insert"),
                (None, None, 4, 902, "insert"),
                (9, "ignored", 5, 0, "ignore"),
            ],
            [
                (1, "beta", 13, 201),
                (2, "alpha", 1, 30),
                (2, "repeat", 15, 401),
                (2, "repeat", 15, 401),
                (None, "alpha", 1, 90),
                (1, None, 1, 91),
                (None, None, 1, 92),
                (101, "keep", 2, 1010),
                (102, "keep", 2, 1020),
                (102, "keep", 2, 1020),
                (201, "keep", 3, 2010),
                (202, "keep", 3, 2020),
                (4, "new", 4, 500),
                (None, "alpha", 4, 900),
                (None, "alpha", 4, 903),
                (1, None, 4, 901),
                (None, None, 4, 902),
            ],
        ),
        _Case(
            "int_bigint",
            ("INT", "BIGINT"),
            "s.b = t.a AND t.d = s.c",
            [(1, 10, 1, 10), (1, 20, 1, 20), (2, 10, 1, 30), (None, 10, 1, 40), (1, None, 1, 50)],
            [
                (1, 20, 2, 200, "update"),
                (2, 10, 3, 300, "delete"),
                (1, 30, 4, 400, "insert"),
                (None, 10, 4, 500, "insert"),
                (1, None, 4, 600, "insert"),
            ],
            [
                (1, 10, 1, 10),
                (1, 20, 3, 201),
                (None, 10, 1, 40),
                (1, None, 1, 50),
                (1, 30, 4, 400),
                (None, 10, 4, 500),
                (1, None, 4, 600),
            ],
        ),
        _Case(
            "crossed_bigint",
            ("BIGINT", "BIGINT"),
            "s.c = t.d AND t.a = s.b",
            [(10, 20, 1, 1), (20, 10, 1, 2), (10, 10, 1, 3)],
            [(20, 10, 2, 200, "update"), (10, 20, 3, 300, "delete"), (20, 20, 4, 400, "insert")],
            [(20, 10, 3, 201), (10, 10, 1, 3), (20, 20, 4, 400)],
        ),
    ]


def _create(spark: SparkSession, name: str, case: _Case) -> None:
    ddl = f"a {case.types[0]}, d {case.types[1]}, part BIGINT, value BIGINT"
    spark.sql(
        f"CREATE TABLE {name} ({ddl}) USING iceberg PARTITIONED BY (part) "
        "TBLPROPERTIES ('format-version'='2', 'write.merge.mode'='copy-on-write', 'write.distribution-mode'='none')"
    )
    ranges = 3 if case.kind == "bigint_string" else 1
    spark.createDataFrame(case.first, ddl).repartitionByRange(ranges, "part").writeTo(name).append()


def _source(spark: SparkSession, name: str, types: tuple[str, str], rows: list[SourceRow]) -> None:
    ddl = f"b {types[0]}, c {types[1]}, part BIGINT, value BIGINT, action STRING"
    spark.sql(f"CREATE TABLE {name} ({ddl}) USING iceberg TBLPROPERTIES ('format-version'='2')")
    spark.createDataFrame(rows, ddl).coalesce(1).writeTo(name).append()


def _verify_rows(spark: SparkSession, revisions: Revisions) -> None:
    """Check all revisions and physical partitions with one combined Spark action."""
    checks: list[tuple[str, str, _State, list[Row], str]] = []
    for name, states in revisions.items():
        checks.extend(
            (name, label, state, expected, f"{name} VERSION AS OF {state.snapshot_id}")
            for label, state, expected in states
        )
        checks.append((name, "current", states[-1][1], states[-1][2], name))
    actual: dict[int, list[tuple[str | None, str | None, int, int]]] = {index: [] for index in range(len(checks))}
    files: dict[int, Counter[str]] = {index: Counter() for index in range(len(checks))}
    for row in spark.sql(
        " UNION ALL ".join(
            f"SELECT {index} AS probe, CAST(a AS STRING) AS a, CAST(d AS STRING) AS d, part, value, "
            f"_file AS file_path FROM {query}"
            for index, (_, _, _, _, query) in enumerate(checks)
        )
    ).collect():
        actual[row.probe].append((row.a, row.d, row.part, row.value))
        files[row.probe][row.file_path] += 1
        assert row.part == checks[row.probe][2].files[row.file_path].partition
    for index, (name, label, state, expected, _) in enumerate(checks):
        assert Counter(actual[index]) == Counter(
            (None if a is None else str(a), None if d is None else str(d), part, value)
            for a, d, part, value in expected
        ), f"{name}/{label}"
        assert files[index] == Counter({path: file.rows for path, file in state.files.items()})
    # The metadata helper only consumes revision states, not its old row shape.
    _metadata(spark, {name: [(label, state, []) for label, state, _ in states] for name, states in revisions.items()})


def _snapshots(states: list[tuple[str, _State, list[Row]]]) -> list[dict[str, object]]:
    result: list[dict[str, object]] = []
    for label, state, rows in states:
        item: dict[str, object] = asdict(state)
        item.update(case=label, rows=len(rows))
        result.append(item)
    return result


def verify_composite_merge(catalog: NativeCatalog, spark: SparkSession) -> dict[str, object]:
    """Run identical composite MERGE SQL against native and independent Spark tables."""
    spark = spark.newSession()
    cases = _cases()
    revisions: Revisions = {}
    for case in cases:
        _source(spark, case.source, case.types, case.incoming)
        for name in (case.target, case.control):
            _create(spark, name, case)
            state = _inspect(catalog, spark, name)
            assert state.sequence == 1 and state.parent_id is None and state.history == [state.snapshot_id]
            revisions[name] = [("initial", state, case.first)]
        if case.kind == "bigint_string":
            assert sorted((file.partition, file.rows) for file in state.files.values()) == [(1, 8), (2, 3), (3, 2)]

    primary = cases[0]
    duplicate_source = f"{primary.source}_duplicate"
    no_match_source = f"{primary.source}_no_match"
    _source(spark, duplicate_source, primary.types, [(1, "beta", 1, 21, "update"), (1, "beta", 1, 22, "update")])
    _source(spark, no_match_source, primary.types, [(999, "absent", 0, 0, "ignore")])
    duplicate_sql = (
        "MERGE INTO {target} AS t USING " + duplicate_source + " AS s ON " + primary.condition + " "
        "WHEN MATCHED THEN UPDATE SET value = s.value"
    )
    failures: dict[str, str] = {}
    differences: dict[str, str] = {}
    with NativeSparkSession.builder.appName("iceberg-native-composite-merge").create() as native:
        native.register_catalog("lab", catalog)
        pins = {case.target: [native.table(case.target)] for case in cases}
        for case in cases:
            native.sql(case.sql(case.target))
            spark = spark.newSession()
            spark.sql(case.sql(case.control))
            for name in (case.target, case.control):
                after = _inspect(catalog, spark, name)
                _advance(revisions[name][-1][1], after, len(case.expected))
                revisions[name].append(("merge", after, case.expected))
            pins[case.target].append(native.table(case.target))

        for writer, name in (("native", primary.target), ("spark", primary.control)):
            before = _inspect(catalog, spark, name)
            try:
                if writer == "native":
                    native.sql(duplicate_sql.format(target=name))
                else:
                    spark.sql(duplicate_sql.format(target=name))
            except Exception as error:
                message = str(error)
                marker = "Multiple MERGE source rows" if writer == "native" else "[MERGE_CARDINALITY_VIOLATION]"
                assert marker in message, message
                failures[writer] = message[message.index(marker) :].splitlines()[0]
            else:
                raise AssertionError(f"{writer} must reject duplicate complete source keys")
            spark = spark.newSession()
            assert _inspect(catalog, spark, name) == before, "Rejected MERGE must preserve all files and history"

        no_match_sql = MERGE.format(target="{target}", source=no_match_source, condition=primary.condition)
        native.sql(no_match_sql.format(target=primary.target))
        spark = spark.newSession()
        spark.sql(no_match_sql.format(target=primary.control))
        assert _inspect(catalog, spark, primary.target) == revisions[primary.target][-1][1]
        after = _inspect(catalog, spark, primary.control)
        if after != revisions[primary.control][-1][1]:
            _advance(revisions[primary.control][-1][1], after, len(primary.expected), empty=True)
            revisions[primary.control].append(("no_match_empty_overwrite", after, primary.expected))
            differences["no_match"] = "Spark publishes an empty overwrite snapshot; native preserves its head"
        for case in cases:
            for pin, (_, _, historical) in zip(pins[case.target], revisions[case.target], strict=True):
                assert Counter(tuple(row) for row in pin.collect()) == Counter(historical)
            assert Counter(tuple(row) for row in native.sql(f"SELECT * FROM {case.target}").collect()) == Counter(
                case.expected
            )

    preserved: dict[str, list[str]] = {}
    for name in (primary.target, primary.control):
        before, after = revisions[name][0][1], revisions[name][1][1]
        assert before.files.keys() - after.files.keys() == {
            path for path, file in before.files.items() if file.partition == 1
        }, "Only the file containing complete composite matches may be replaced"
        retained = sorted(before.files.keys() & after.files.keys())
        assert len(retained) == 2
        preserved[name] = retained
    _verify_rows(spark, revisions)
    return {
        "cases": [
            {
                "name": case.kind,
                "key_types": case.types,
                "target": case.target,
                "spark_control": case.control,
                "source": case.source,
                "sql": case.sql("{target}"),
                "expected_rows": case.expected,
                "native_snapshots": _snapshots(revisions[case.target]),
                "spark_snapshots": _snapshots(revisions[case.control]),
            }
            for case in cases
        ],
        "same_spark_and_native_sql": True,
        "mixed_key_types": True,
        "reversed_equalities_and_reordered_pairs": True,
        "cross_column_pairs": True,
        "partial_key_collisions_do_not_match": True,
        "null_in_any_component_never_matches": True,
        "repeated_target_rows_updated": True,
        "duplicate_null_source_keys_inserted": True,
        "duplicate_source_rejected_without_commit": failures,
        "simultaneous_original_row_assignments": True,
        "identity_partition_moves": True,
        "preserved_files": preserved,
        "java_inventory_and_metadata_totals": True,
        "spark_sql_current_and_historical_rows": True,
        "physical_rows_match_manifest_partitions": True,
        "pinned_native_rows": True,
        "native_no_match_preserves_head": True,
        "differences": differences,
    }
