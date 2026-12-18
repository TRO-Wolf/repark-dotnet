import pyarrow as pa
import pytest

from tools.benchmarks.join_partition_keys import EXPECTED_SCHEMA, keys, verify


def test_join_probe_permutation_keeps_both_key_components() -> None:
    ids = [3, 4, 11, 4]
    pair = keys(ids, True)
    assert pair["k"].type == pa.int64() and pair["s"].type == pa.int32()
    assert [4 * a + b for a, b in zip(pair["k"].to_pylist(), pair["s"].to_pylist(), strict=True)] == ids
    assert keys(ids, False)["k"].to_pylist() == ids


def test_join_oracle_checks_both_sums_count_and_schema() -> None:
    expected = (4, -20, 6)
    table = pa.Table.from_arrays([pa.array([n]) for n in expected], schema=EXPECTED_SCHEMA)
    verify(table, expected)
    for bad in (table.slice(1), pa.concat_tables([table, table]), table.rename_columns(["n", "x", "y"])):
        with pytest.raises(ValueError):
            verify(bad, expected)
    for i, field in enumerate(EXPECTED_SCHEMA):
        with pytest.raises(ValueError):
            verify(table.set_column(i, field, pa.array([expected[i] + 1])), expected)
