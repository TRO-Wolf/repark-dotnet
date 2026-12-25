"""Exercise public local SQL MERGE recovery with installed 0.85 and 0.86 wheels."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID, uuid4

from qualify_merge_reservation import _runtime
from repark_dotnet import QueryError
from repark_dotnet.iceberg import CommitUnknown, IcebergConflict, NativeCatalog
from repark_dotnet.spark.sql import SparkSession

NAME = "lab.orders"
TABLE = "local." + NAME
SQL = f"MERGE INTO {TABLE} t USING changes s ON t.id=s.id WHEN MATCHED THEN UPDATE SET amount=s.amount"


def _local(root: Path) -> NativeCatalog:
    return NativeCatalog.local(root / "catalog", write_namespaces=["lab"])


def _stage(root: Path, action: str, operation: UUID, table_uuid: UUID, key: int) -> str:
    assert root.name.startswith("repark-upgrade-") and (root / "owner").read_text() == str(os.getppid())
    assert root == root.resolve(strict=True) and root.stat().st_uid == os.getuid()
    assert os.getpid() == os.getsid(0)
    catalog = _local(root)
    with SparkSession.builder.create() as spark:
        spark.register_catalog("local", catalog)
        try:
            if action == "reserve":
                return catalog.reserve_merge(NAME, operation, expected_table_uuid=table_uuid).status
            if action == "lookup":
                return catalog.lookup_merge(NAME, operation, expected_table_uuid=table_uuid).status
            amount = 99 if action == "changed-input" else 42
            data = spark.createDataFrame([(key, amount)], "id bigint, amount int")
            if action == "append":
                data.writeTo(TABLE).option("repark.commit-id", str(operation)).append()
            else:
                data.createOrReplaceTempView("changes")
                sql = SQL.replace("amount=s.amount", "amount=t.amount") if action == "changed-sql" else SQL
                spark.sql(sql, commit_id=operation, expected_table_uuid=table_uuid)
        except CommitUnknown:
            return "unknown"
        except IcebergConflict:
            return "conflict"
        except QueryError as error:
            if "operation ID is reserved for SQL MERGE" in str(error):
                return "guard-rejected"
            raise
    return "success"


def run(previous: Path, key: int) -> dict[str, object]:
    with TemporaryDirectory(prefix="repark-upgrade-") as folder, SparkSession.builder.create() as spark:
        root = Path(folder).resolve()
        (root / "owner").write_text(str(os.getpid()))
        catalog = _local(root)
        catalog.create_namespace("lab")
        spark.register_catalog("local", catalog)
        spark.createDataFrame([(1, 10)], "id bigint, amount int").writeTo(TABLE).create()
        initial = catalog.inspect(NAME)
        pinned = spark.table(TABLE)
        current = Path(sys.executable)
        actions: list[dict[str, str]] = []

        def check(exe: Path, action: str, operation: UUID, outcome: str, *, changes: bool = False) -> None:
            before = catalog.inspect(NAME)
            command = [
                str(exe),
                str(Path(__file__).resolve()),
                "--stage",
                str(root),
                action,
                str(operation),
                initial["uuid"],
                str(key),
            ]
            result = json.loads(subprocess.check_output(command, start_new_session=True, timeout=45))
            assert result["version"] == ("0.85.0" if exe == previous else "0.86.0")
            assert result["outcome"] == outcome, (action, result, outcome)
            actions.append(dict(action=action, **result))
            if not changes:
                assert catalog.inspect(NAME) == before

        operation = uuid4()
        check(current, "reserve", operation, "reserved")
        check(previous, "append", operation, "guard-rejected")
        check(current, "lookup", operation, "reserved")
        check(current, "merge", operation, "success", changes=key == 1)
        check(previous, "lookup", operation, "committed")
        after = catalog.inspect(NAME)
        check(current, "merge", operation, "conflict" if key == 1 else "success")
        check(current, "changed-sql", operation, "conflict")
        check(current, "changed-input", operation, "conflict")
        # A new reader may still serve history without guessing the old receipt's family.
        legacy = uuid4()
        check(previous, "merge", legacy, "success", changes=key == 1)
        check(current, "lookup", legacy, "unknown")
        check(current, "reserve", legacy, "unknown")
        spark.createDataFrame([(2, 20)], "id bigint, amount int").writeTo(TABLE).append()
        check(current, "merge", operation, "conflict")
        check(current, "lookup", operation, "committed")
        head = catalog.inspect(NAME)
        catalog.evolve_schema(
            NAME,
            [{"op": "add", "column": "label", "type": "string"}],
            expected_table_uuid=head["uuid"],
            expected_snapshot_id=head["snapshot_id"],
            expected_schema_id=head["schema_id"],
            commit_id=uuid4(),
        )
        check(current, "merge", operation, "conflict")
        check(current, "lookup", operation, "committed")
        assert catalog.reconcile(NAME, operation).snapshot_id == after["snapshot_id"]
        assert pinned.collect() == [(1, 10)]
        assert sorted(map(tuple, spark.table(TABLE).select("id", "amount").collect())) == [
            (1, 42 if key == 1 else 10),
            (2, 20),
        ]
        return {"effect": "mutation" if key == 1 else "noop", "history_verified": True, "actions": actions}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--previous-python", type=Path)
    parser.add_argument("--stage", nargs=5, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if not __debug__:
        raise RuntimeError("Qualification requires assertions")
    runtime = _runtime(require_wheel=True)
    if args.stage:
        folder_arg, action_arg, op, identity, key_arg = args.stage
        result = _stage(Path(folder_arg), action_arg, UUID(op), UUID(identity), int(key_arg))
        print(json.dumps({"version": runtime["version"], "outcome": result}))
    else:
        if not args.previous_python:
            parser.error("Specify --previous-python with the installed 0.85 interpreter")
        print(json.dumps({"cases": [run(args.previous_python, key) for key in (1, 5)]}))
