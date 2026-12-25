"""Predicates share the expression binder across SQL, filters and projections."""

from datetime import date
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError, Session


def test_membership_three_valued_logic_and_precedence() -> None:
    with Session(batch_size=2) as s:
        s.createDataFrame({"v": [None, -1, 0, 1, 2, 3], "other": [5, 5, 3, 9, 2, 2]}).createOrReplaceTempView("t")
        r = s.sql("""
            SELECT v IN (1, other, NULL) AS member, v NOT IN (1, NULL, 1) AS absent,
                   v BETWEEN 1 - 2 AND 1 + 1 AS ranged, NOT v BETWEEN 0 AND 1 AS outside
            FROM t
        """).toArrow()
        assert r["member"].to_pylist() == [None, None, None, True, True, None]
        assert r["absent"].to_pylist() == [None, None, None, False, None, None]
        assert r["ranged"].to_pylist() == [None, True, True, True, True, False]
        assert r["outside"].to_pylist() == [None, True, False, False, True, True]
        assert s.sql("SELECT v FROM t WHERE v NOT BETWEEN 0 AND 2 AND v <> -1 OR v IN (1, 1)").collect() == [
            {"v": 1},
            {"v": 3},
        ]


def test_parquet_filter_reads_non_output_predicate_columns(tmp_path: Path) -> None:
    path = tmp_path / "events.parquet"
    pq.write_table(
        pa.table(
            {
                "id": range(4),
                "lo": [0, 3, 0, None],
                "v": [Decimal("1.2"), Decimal("1.3"), Decimal("2.0"), None],
                "d": [date(2026, 1, i + 1) for i in range(4)],
                "text": ["a_b", "a%b", "a_b", "x"],
                "pattern": ["a!_b", "a!%b", "no", None],
            }
        ),
        path,
        row_group_size=1,
    )
    with Session(parquet_parallelism=2) as s:
        s.read.parquet(path).createOrReplaceTempView("t")
        assert s.sql("""
            SELECT id FROM t WHERE text LIKE pattern ESCAPE '!'
            AND v IN (1.2BD, 1.30BD, 42) AND id BETWEEN lo AND 10
            AND d BETWEEN DATE '2026-01-01' AND DATE '2026-01-03'
        """).collect() == [{"id": 0}]


def test_like_matches_unicode_scalars_and_full_strings() -> None:
    with Session(batch_size=1) as s:
        s.createDataFrame({"s": [None, "", "🍎", "a\nb", "a%b", "a_b", "a🍎b", "baab"]}).createOrReplaceTempView("t")
        r = s.sql("""
            SELECT s LIKE '_' AS single, s LIKE 'a_b' AS middle,
                   s LIKE 'a!%b' ESCAPE '!' AS exact, s NOT LIKE 'a%b' AS inverse
            FROM t
        """).toArrow()
        assert r["single"].to_pylist() == [None, False, True, False, False, False, False, False]
        assert r["middle"].to_pylist() == [None, False, False, True, True, True, True, False]
        assert r["exact"].to_pylist() == [None, False, False, False, True, False, False, False]
        assert r["inverse"].to_pylist() == [None, True, True, False, False, False, False, True]


@pytest.mark.parametrize(
    "predicate",
    ["v IN ()", "v NOT IN (1,)", "v BETWEEN 1 OR 2", "v LIKE 'a' ESCAPE 'ab'", "v NOT 1", "v IN (missing)"],
)
def test_malformed_predicates_fail_at_analysis(predicate: str) -> None:
    with Session() as s:
        s.createDataFrame({"v": ["v"]}).createOrReplaceTempView("t")
        with pytest.raises(QueryError):
            s.sql("SELECT v FROM t WHERE " + predicate).toArrow()


def test_string_predicates_treat_wildcards_as_literals() -> None:
    with Session() as s:
        s.createDataFrame({"s": ["abc", "a%c", "a_", None]}).createOrReplaceTempView("t")
        r = s.sql("SELECT contains(s, '%') AS c, startswith(s, 'a') AS a, endswith(s, '_') AS b FROM t")
        assert r.toArrow().to_pydict() == {
            "c": [False, True, False, None],
            "a": [True, True, True, None],
            "b": [False, False, True, None],
        }


def test_long_membership_list_and_excessive_nesting() -> None:
    with Session() as s:
        s.createDataFrame({"k": [None, -1, 999, 1000]}).createOrReplaceTempView("t")
        items = ", ".join(str(n) for n in range(1000))
        assert s.sql(f"SELECT k FROM t WHERE k IN ({items})").collect() == [{"k": 999}]
        with pytest.raises(QueryError, match="deeply nested"):
            s.sql("SELECT k FROM t WHERE k" + " IN (TRUE)" * 100).collect()


@pytest.mark.parametrize("batch", [True, False])
@pytest.mark.parametrize("kind", ["int", "long", "date"])
def test_literal_filters_prune_nonmatching_groups_and_preserve_nulls(tmp_path: Path, batch: bool, kind: str) -> None:
    path = tmp_path / "intervals.parquet"
    values = [i if i % 13 else None for i in range(399)]
    dtype = {"int": pa.int32(), "long": pa.int64(), "date": pa.date32()}[kind]
    pq.write_table(pa.table({"id": range(399), "v": pa.array(values, dtype)}), path, row_group_size=133)

    def literal(day: int) -> str:
        return f"DATE '{date.fromordinal(date(1970, 1, 1).toordinal() + day)}'" if kind == "date" else str(day)

    with Session(batch_predicates=batch, batch_size=71, parquet_parallelism=2) as s:
        s.read.parquet(path).createOrReplaceTempView("events")
        cases = [
            (f"v IN ({literal(7)}, {literal(287)}, NULL)", [7, 287], 2),
            (f"v BETWEEN {literal(150)} AND {literal(234)}", [i for i in range(150, 235) if i % 13], 1),
            (f"v NOT IN ({literal(6)}, NULL)", [], 3),
            (f"NOT (v BETWEEN {literal(12)} AND {literal(11)})", [i for i in range(399) if i % 13], 3),
        ]
        for predicate, expected, groups in cases:
            query = s.sql(f"SELECT id FROM events WHERE {predicate}")
            assert query.toArrow()["id"].to_pylist() == expected
            p = query.profile()
            assert p["parquetRowGroupsRead"] == groups
            assert p["batchPredicateRows"] == (groups * 133 if batch else 0)
            assert p["currentMemoryBytes"] == p["currentSpillBytes"] == 0


@pytest.mark.parametrize("batch", [True, False])
def test_parquet_literal_search_skips_nulls_and_preserves_not(tmp_path: Path, batch: bool) -> None:
    path = tmp_path / "comments.parquet"
    values = [None, "special urgent requests", "requests special", "", "forest%", "🍎", "specialrequests"] * 59
    pq.write_table(pa.table({"id": range(len(values)), "s": values}), path, row_group_size=133)
    with Session(batch_predicates=batch, batch_size=67, parquet_parallelism=2, reuse_worker=True) as s:
        s.read.parquet(path).createOrReplaceTempView("t")
        for predicate, residues in [
            ("s NOT LIKE '%special%requests%'", {2, 3, 4, 5}),
            ("s LIKE 'forest%' OR contains(s, '🍎')", {4, 5}),
            ("endswith(s, 'requests') AND NOT startswith(s, 'special ')", {6}),
        ]:
            query = s.sql("SELECT id FROM t WHERE " + predicate)
            assert query.toArrow()["id"].to_pylist() == [i for i in range(len(values)) if i % 7 in residues]
            assert query.profile()["batchPredicateRows"] == (len(values) if batch else 0)
