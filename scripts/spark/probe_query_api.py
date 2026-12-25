"""Record the local batch API and generated query results in one isolated installation."""

from __future__ import annotations

import argparse
import inspect
import json
from collections.abc import Callable
from contextlib import ExitStack
from importlib import import_module
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from classic import classic
from compare import assert_result
from fixtures import ORDER_QUERIES, fixture_digest, order_fixture

SEARCH_QUERIES = {
    "orderedRuns": "SELECT id, memo FROM comments WHERE memo LIKE '%special%requests%'",
    "negatedRuns": "SELECT id, memo FROM comments WHERE memo NOT LIKE '%special%requests%'",
    "prefix": "SELECT id, memo FROM comments WHERE memo LIKE 'forest%'",
    "suffix": "SELECT id, memo FROM comments WHERE memo LIKE '%🍎'",
    "anchors": "SELECT id, memo FROM comments WHERE memo LIKE 'aa%aa'",
    "repeat": "SELECT id, memo FROM comments WHERE memo LIKE 'a%%a%a%'",
}


def comment_fixture(path: Path) -> Path:
    path.mkdir()
    values = [
        None,
        "",
        "special requests",
        "requests special",
        "specialrequests",
        "special🍎requests",
        "special\nrequests",
        "forest",
        "forestry",
        "Forest",
        "🍎",
        "é🍎",
        "aa",
        "aaa",
        "aaaa",
        "aaaaa",
    ]
    rows = values * 9
    table = pa.table({"id": pa.array(range(len(rows)), pa.int64()), "memo": pa.array(rows, pa.string())})
    pq.write_table(table, path / "part.parquet", row_group_size=67)
    return path


def signatures(owner: object, names: str) -> dict[str, str | None]:
    result: dict[str, str | None] = {}
    for name in names.split():
        method = getattr(owner, name, None)
        result[name] = str(inspect.signature(method)) if callable(method) else None
    return result


def observe(action: Callable[[], list[Any]]) -> dict[str, object]:
    """The negative probes record exception classes without storing local error text."""
    try:
        return {"result": [list(row) for row in action()]}
    except Exception as error:
        return {"error": type(error).__name__}


def probe(engine: str, directory: Path, *, include_search: bool = False) -> dict[str, Any]:
    module = import_module(
        {"repark_dotnet": "repark_dotnet.spark.sql", "pyspark": "pyspark.sql", "repark": "repark"}[engine]
    )
    session = module.ReparkSession if engine == "repark" else module.SparkSession
    path = order_fixture(directory / "orders")
    results: dict[str, Any] = {}
    with ExitStack() as stack:
        if engine == "pyspark":
            spark, _, _ = stack.enter_context(classic(directory, "api"))
        else:
            spark = session.builder.getOrCreate()
            stack.callback(spark.stop)
        orders = spark.read.parquet(str(path))
        orders.createOrReplaceTempView("orders")
        queries = dict(ORDER_QUERIES)
        if include_search:
            comments = comment_fixture(directory / "comments")
            spark.read.parquet(str(comments)).createOrReplaceTempView("comments")
            queries.update(SEARCH_QUERIES)
        for case, query in queries.items():
            frame = spark.sql(query)
            results[case] = {"schema": frame.schema.jsonValue(), "rows": [list(row) for row in frame.collect()]}
        observations = {
            "reused": session.builder.getOrCreate() is spark,
            "blankFilter": observe(lambda: orders.filter("").collect()),
            "missingTable": observe(lambda: spark.table("absent_generated_orders").collect()),
            "parameters": observe(lambda: spark.sql("SELECT :x AS v", args={"x": 1}).collect()),
            "scalar": observe(lambda: spark.sql("SELECT 5 / 2 AS q").collect()),
        }
        api = {
            "module": signatures(module, "sql"),
            "builder": signatures(session.builder, "getOrCreate get_or_create create"),
            "session": signatures(session, "sql table read_parquet createDataFrame create_dataframe newSession stop"),
            "frame": signatures(
                type(orders),
                "filter where select groupBy group_by collect createOrReplaceTempView create_or_replace_temp_view "
                "to_arrow toArrow show",
            ),
        }
    if engine != "pyspark":
        observations["stopped"] = observe(lambda: spark.table("orders").collect())
    return {
        "engine": engine,
        "version": version({"repark_dotnet": "repark-dotnet"}.get(engine, engine)),
        "fixture": fixture_digest(path),
        **({"comments": fixture_digest(directory / "comments")} if include_search else {}),
        "signatures": api,
        "observations": observations,
        "queries": results,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("engine", choices=["pyspark", "repark_dotnet", "repark"])
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--reference", type=Path, help="Compare generated query results with a separate installation")
    parser.add_argument("--include-search", action="store_true", help="Include nullable UTF-8 LIKE filters")
    args = parser.parse_args()
    with TemporaryDirectory() as scratch:
        report = probe(args.engine, Path(scratch), include_search=args.include_search)
    rendered = json.dumps(report, indent=2)
    with args.output.open("x") as output:
        output.write(rendered + "\n")
    if args.reference:
        reference = json.loads(args.reference.read_text())
        if report["fixture"] != reference["fixture"] or report.get("comments") != reference.get("comments"):
            raise ValueError("Generated Parquet inputs differ. Use the same PyArrow build.")
        if report["queries"].keys() != reference["queries"].keys():
            raise ValueError("The two probes ran different query sets")
        for case in report["queries"]:
            expected = reference["queries"][case]
            actual = report["queries"][case]
            assert_result(expected["schema"], expected["rows"], actual["schema"], actual["rows"])
        print(f"{len(report['queries'])} generated results matched {reference['engine']} {reference['version']}")


if __name__ == "__main__":
    main()
