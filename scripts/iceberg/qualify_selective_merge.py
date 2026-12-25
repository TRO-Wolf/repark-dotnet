"""One opt-in SQL MERGE case per fresh process, with Java Iceberg and versioned loopback S3."""

from __future__ import annotations

import argparse
import json
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from hashlib import sha256
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from uuid import uuid4

from qualify_java_sql_merge import Evidence, Rows, _control, _versions, run_sql_merge
from repark_dotnet.iceberg import WriteReceipt
from repark_dotnet.spark.sql import SparkSession
from rest_fixture import IDENTIFIER, NAME, SCHEMA, host_grant

_PREFIX = f"MERGE INTO {IDENTIFIER} AS t USING changes AS s ON t.id = s.id "
_CASES = {
    "single": ([7], "WHEN MATCHED THEN UPDATE SET item = s.item"),
    "scattered": ([7, 258, 514, 1019], "WHEN MATCHED THEN UPDATE SET item = s.item"),
    "insert": ([1024], "WHEN NOT MATCHED THEN INSERT (id, item) VALUES (s.id, s.item)"),
    "delete": ([7], "WHEN MATCHED THEN DELETE"),
    "no-match": ([1024], "WHEN MATCHED THEN DELETE"),
    "no-metrics": ([7], "WHEN MATCHED THEN UPDATE SET item = s.item"),
    "moves": ([0, 1, 2], "WHEN MATCHED THEN UPDATE SET item = s.item"),
}
_BUCKET = "repark-lab"


def _hashes(evidence: Evidence) -> dict[str, str]:
    hashes = {}
    for key, vid, _, latest in _versions(evidence.s3):
        assert latest
        if "/data/seed-" in key:
            with closing(evidence.s3.get_object(Bucket=_BUCKET, Key=key, VersionId=vid)["Body"]) as stream:
                hashes[key] = sha256(stream.read()).hexdigest()
    return hashes


def _sizes(directory: Path, pattern: str = "*") -> int:
    return sum(path.stat().st_size for path in directory.rglob(pattern) if path.is_file())


def _seed(root: Path, evidence: Evidence, initial: Rows) -> tuple[str, dict[str, str]]:
    seed = (root / "seed-id").read_text()
    expected = "|".join(sorted(f"{k}={v if v is not None else 'null'}" for k, v in initial))
    evidence.expectations.append(f"{seed}\tappend\tjava\t{expected}\tseed")
    return seed, _hashes(evidence)


def _exercise(root: Path, endpoint: str, evidence: Evidence, identity: str) -> dict[str, object]:
    case, count_text, mode = (root / "selective").read_text().split()
    count = int(count_text)
    keys, clause = _CASES[case]
    initial: Rows = [(i, f"v{i}") for i in range(1024)]
    changes: Rows = [(i, "changed") for i in keys]
    if case == "moves":
        initial = [(0, "A"), (1, "B"), (2, None), (3, "keep")]
        changes = [(0, None), (1, "C"), (2, "C")]
    result = dict(initial)
    if case == "delete":
        del result[7]
    elif case != "no-match":
        result.update(changes)
    changed = 0 if case == "no-match" else len(changes)
    seed, originals = _seed(root, evidence, initial)
    assert len(originals) == count
    removed = {key // (len(initial) // count) for key in keys if key < len(initial)}
    if (mode == "baseline" or case == "no-metrics") and changed:
        removed = set(range(count))
    prefix = "s3://repark-lab/warehouse/lab/orders/data/seed-"
    (root / "removed").write_text("".join(f"{prefix}{i}.parquet\n" for i in sorted(removed)))

    metrics: Counter[str] = Counter()
    reads: set[str] = set()

    stop = Event()

    def sample_scratch() -> int:
        peak = 0
        while not stop.wait(0.005):
            try:
                peak = max(peak, _sizes(root / "stage") + _sizes(evidence.staging.root))
            except FileNotFoundError:
                # A scan can release its staged input between enumeration and stat.
                continue
        return peak

    def observe(method: str, path: str, size: int) -> None:
        kind = "data" if path.endswith(".parquet") else "metadata"
        key = f"{kind}_{method.lower()}"
        metrics[key + "s"] += 1
        metrics[key + "_bytes"] += size
        if kind == "data" and method == "GET":
            reads.add(Path(path).name)
        if method == "PUT" and not metrics["peak_publication_bytes"]:
            # The first PUT is issued only after all local files and metadata are complete.
            (publication,) = evidence.staging.root.glob("iceberg-publication-*")
            metrics["peak_publication_bytes"] = _sizes(publication)
            metrics["staged_parquet_bytes"] = _sizes(publication, "*.parquet")

    with host_grant(root, endpoint, evidence.uri, identity, evidence.staging.root, max_staged_files=128) as connect:
        catalog = connect()
        with SparkSession.builder.config("repark.maxMemoryBytes", 64 << 20).create() as spark:
            spark.register_catalog("remote", catalog)
            spark.createDataFrame(changes, SCHEMA).createOrReplaceTempView("changes")
            operation = uuid4()
            with ThreadPoolExecutor(max_workers=1) as pool:
                sampler = pool.submit(sample_scratch)
                evidence.uploads.observe = observe
                try:
                    started = time.perf_counter()
                    spark.sql(_PREFIX + clause, commit_id=operation, expected_table_uuid=identity).collect()
                    elapsed = time.perf_counter() - started
                finally:
                    evidence.uploads.observe = None
                    stop.set()
                metrics["sampled_scratch_bytes"] = max(sampler.result(), metrics["peak_publication_bytes"])
            receipt = catalog.reconcile(NAME, operation)
            assert isinstance(receipt, WriteReceipt) and receipt.rows == changed
            evidence.retain(receipt, operation, list(result.items()), noop=changed == 0)
            current = spark.table(IDENTIFIER)
            # Insert-only can yield 129 live files, beyond the per-scan staging limit.
            rows = current.filter(current.id < 512).collect() + current.filter(current.id >= 512).collect()
            assert Counter(map(tuple, rows)) == Counter(result.items())
            assert Counter(map(tuple, spark.read.iceberg(IDENTIFIER, snapshot_id=int(seed)).collect())) == Counter(
                initial
            )
    assert _hashes(evidence) == originals
    assert _sizes(evidence.staging.root) == _sizes(root / "stage") == 0
    state = _control(evidence.uri, "state")
    assert state["posts"] == 1 and state["conflicts"] == 0
    expected_reads = set(range(count)) if mode == "baseline" else removed
    assert reads == {f"seed-{i}.parquet" for i in expected_reads}, (reads, expected_reads)
    assert metrics["data_gets"] == len(reads)
    assert metrics["staged_parquet_bytes"] == metrics["data_put_bytes"] or (not changed and mode == "baseline")
    assert metrics["metadata_puts"] > 0 and metrics["peak_publication_bytes"] > 0
    assert (metrics["data_puts"] == 0) == (changed == 0)
    (root / "expectations.tsv").write_text("\n".join(evidence.expectations) + "\n")
    return {
        **state,
        "version": version("repark-dotnet"),
        "files": count,
        "case": case,
        "changed_rows": changed,
        "removed_files": len(removed),
        "files_read": len(reads),
        "elapsed_seconds": round(elapsed, 4),
        "staged_parquet_bytes_per_change": metrics["staged_parquet_bytes"] / changed if changed else None,
        "upload_bytes_per_change": (metrics["data_put_bytes"] + metrics["metadata_put_bytes"]) / changed
        if changed
        else None,
        "parquet_bytes_per_change": metrics["data_put_bytes"] / changed if changed else None,
        **{
            f"{kind}_{measure}": metrics[f"{kind}_{measure}"]
            for kind in ("data", "metadata")
            for measure in ("gets", "get_bytes", "puts", "put_bytes")
        },
        **metrics,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jars", required=True, type=Path)
    parser.add_argument("--files", required=True, type=int, choices=[1, 8, 128, 4])
    parser.add_argument("--case", required=True, choices=_CASES)
    parser.add_argument("--baseline", action="store_true", help="Expect full rewrites on the 0.87 wheel")
    args = parser.parse_args()
    if (args.case == "moves") != (args.files == 4) or (args.baseline and args.case == "moves"):
        parser.error("The four-file fixture is reserved for identity moves on the candidate wheel")
    with TemporaryDirectory() as temp:
        root = Path(temp)
        (root / "selective").write_text(f"{args.case} {args.files} {'baseline' if args.baseline else 'selective'}")
        print(json.dumps(run_sql_merge(root, args.jars, _exercise), sort_keys=True))
