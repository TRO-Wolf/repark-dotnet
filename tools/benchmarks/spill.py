"""Exercise native Parquet pruning and a sort larger than the retained-state budget."""

from __future__ import annotations

import argparse
import json
import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from repark_dotnet import Session


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=262144)
    parser.add_argument("--group-rows", type=int, default=8192)
    parser.add_argument("--memory-bytes", type=int, default=512 * 1024)
    args = parser.parse_args()
    if args.group_rows < 1 or args.rows < 2 * args.group_rows or args.rows % (2 * args.group_rows):
        parser.error("--rows must be a positive multiple of twice --group-rows")
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        file = root / "events.parquet"
        work = root / "spill"
        work.mkdir()
        schema = pa.schema([("id", pa.int64()), ("value", pa.int64()), ("extra", pa.string())])
        with pq.ParquetWriter(file, schema) as writer:
            for start in range(0, args.rows, args.group_rows):
                ids = range(start + args.group_rows - 1, start - 1, -1)
                table = pa.table(
                    {"id": ids, "value": [i ^ 31 for i in ids], "extra": ["unselected payload"] * len(ids)},
                    schema=schema,
                )
                writer.write_table(table)
        floor = args.rows // 2
        with Session(batch_size=512, spill_directory=work, max_memory_bytes=args.memory_bytes) as session:
            session.read.parquet(file).createOrReplaceTempView("events")
            query = session.sql(f"SELECT value, id FROM events WHERE id >= {floor} ORDER BY id DESC")
            profile = query.profile()
            count = 0
            with query.iter_batches() as stream:
                for batch in stream:
                    expected_ids = list(range(args.rows - 1 - count, args.rows - 1 - count - batch.num_rows, -1))
                    if batch.column("id").to_pylist() != expected_ids or batch.column("value").to_pylist() != [
                        i ^ 31 for i in expected_ids
                    ]:
                        raise ValueError("Ordered output differs from the reference sequence.")
                    count += batch.num_rows
            if count != args.rows - floor or list(work.iterdir()):
                raise ValueError("Incorrect output count or leaked spill files.")
        print(json.dumps({"fileRows": args.rows, "budgetBytes": args.memory_bytes, **profile}, indent=2))


if __name__ == "__main__":
    main()
