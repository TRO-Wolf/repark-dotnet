"""Bidirectional Apache Iceberg Java 1.11.0 <-> QEngine .NET Iceberg V3 binary interop verifier."""

from __future__ import annotations

import glob
import json
import os
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pyarrow as pa
import qengine as qe
from qengine.iceberg import Catalog

JAVA_SOURCE = r"""
import java.io.File;
import java.io.RandomAccessFile;
import java.util.ArrayList;
import java.util.List;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Files;
import org.apache.iceberg.LocationProviders;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.deletes.BaseDVFileWriter;
import org.apache.iceberg.deletes.PositionDeleteIndex;
import org.apache.iceberg.io.DeleteWriteResult;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.puffin.BlobMetadata;
import org.apache.iceberg.puffin.Puffin;
import org.apache.iceberg.puffin.PuffinReader;

public final class VerifyIcebergV3 {
    public static void main(String[] args) throws Exception {
        String mode = args[0];
        if ("verify-qengine".equals(mode)) {
            verifyQEngine(args[1], args[2]);
        } else if ("commit-java-dv".equals(mode)) {
            commitJavaDv(args[1], args[2], args[3], args[4]);
        } else {
            throw new IllegalArgumentException("Unknown mode: " + mode);
        }
    }

    private static void verifyQEngine(String metaPath, String expectedPositionsCsv) throws Exception {
        InputFile metaInput = Files.localInput(new File(metaPath));
        TableMetadata meta = TableMetadataParser.read(metaInput);
        if (meta.formatVersion() != 3) {
            throw new AssertionError("Expected formatVersion 3, got " + meta.formatVersion());
        }
        if (meta.nextRowId() != 200L) {
            throw new AssertionError("Expected nextRowId 200, got " + meta.nextRowId());
        }
        Snapshot snap = meta.currentSnapshot();
        if (snap == null) {
            throw new AssertionError("Expected non-null current snapshot");
        }

        List<ManifestFile> dataManifests = snap.dataManifests(new LocalFileIO());
        List<ManifestFile> deleteManifests = snap.deleteManifests(new LocalFileIO());
        if (dataManifests.size() != 1 || deleteManifests.size() != 1) {
            throw new AssertionError("Expected 1 data and 1 delete manifest, got "
                + dataManifests.size() + " / " + deleteManifests.size());
        }

        long dataRows = 0;
        try (ManifestReader<DataFile> reader = ManifestFiles.read(dataManifests.get(0), new LocalFileIO(), meta.specsById())) {
            for (DataFile df : reader) {
                dataRows += df.recordCount();
                if (df.firstRowId() == null || df.firstRowId() != 0L) {
                    throw new AssertionError("Expected dataFile firstRowId=0, got " + df.firstRowId());
                }
            }
        }
        if (dataRows != 200L) {
            throw new AssertionError("Expected 200 data rows, got " + dataRows);
        }

        List<Long> actualDeleted = new ArrayList<>();
        try (ManifestReader<DeleteFile> reader = ManifestFiles.readDeleteManifest(deleteManifests.get(0), new LocalFileIO(), meta.specsById())) {
            for (DeleteFile df : reader) {
                if (df.format() != FileFormat.PUFFIN) {
                    throw new AssertionError("Expected PUFFIN delete file, got " + df.format());
                }
                if (df.referencedDataFile() == null || df.contentOffset() == null || df.contentSizeInBytes() == null) {
                    throw new AssertionError("Missing DV descriptor fields");
                }
                String localPuffin = df.location().startsWith("file://")
                    ? java.net.URI.create(df.location()).getPath()
                    : df.location();

                // Verify Puffin footer structure via Apache Iceberg's official PuffinReader.
                try (PuffinReader pr = Puffin.read(Files.localInput(new File(localPuffin))).build()) {
                    List<BlobMetadata> blobs = pr.fileMetadata().blobs();
                    if (blobs.size() != 1 || !"deletion-vector-v1".equals(blobs.get(0).type())) {
                        throw new AssertionError("Unexpected Puffin blob metadata: " + blobs);
                    }
                    if (blobs.get(0).offset() != df.contentOffset() || blobs.get(0).length() != df.contentSizeInBytes()) {
                        throw new AssertionError("Puffin blob offset/length mismatch with manifest entry");
                    }
                }

                // Read exact DV slice and decode via official Apache Iceberg 1.11 PositionDeleteIndex.deserialize!
                byte[] slice = new byte[Math.toIntExact(df.contentSizeInBytes())];
                try (RandomAccessFile raf = new RandomAccessFile(localPuffin, "r")) {
                    raf.seek(df.contentOffset());
                    raf.readFully(slice);
                }
                PositionDeleteIndex idx = PositionDeleteIndex.deserialize(slice, df);
                idx.forEach(actualDeleted::add);
            }
        }

        List<Long> expected = new ArrayList<>();
        for (String part : expectedPositionsCsv.split(",")) {
            if (!part.isEmpty()) expected.add(Long.parseLong(part));
        }
        if (!actualDeleted.equals(expected)) {
            throw new AssertionError("DV mismatch! Java read " + actualDeleted + " vs expected " + expected);
        }
        System.out.println("JAVA_1_11_VERIFIED_QENGINE_V3_ROWS=" + dataRows + " DELETED=" + actualDeleted.size());
    }

    private static String toFileUri(File f) {
        return "file://" + f.getAbsolutePath();
    }

    private static String fromFileUri(String path) {
        return path.startsWith("file:") ? java.net.URI.create(path).getPath() : path;
    }

    private static void commitJavaDv(String metaPath, String targetDataUri, String outPuffinPath, String outMetaPath) throws Exception {
        File outFile = new File(outPuffinPath);
        BaseDVFileWriter writer = new BaseDVFileWriter(
            () -> new LocalFileIO().newOutputFile(toFileUri(outFile)),
            path -> PositionDeleteIndex.empty());
        // Include sparse positions and a contiguous range (Roaring64 run container!)
        writer.delete(targetDataUri, 0L, PartitionSpec.unpartitioned(), null);
        writer.delete(targetDataUri, 3L, PartitionSpec.unpartitioned(), null);
        for (long p = 10; p <= 19; p++) {
            writer.delete(targetDataUri, p, PartitionSpec.unpartitioned(), null);
        }
        writer.close();
        DeleteWriteResult result = writer.result();
        DeleteFile dv = result.deleteFiles().get(0);

        LocalTableOps ops = new LocalTableOps(metaPath, outMetaPath);
        BaseTable table = new BaseTable(ops, "j2q.from_java");
        table.newRowDelta().addDeletes(dv).commit();

        System.out.println("{\"offset\":" + dv.contentOffset()
            + ",\"size\":" + dv.contentSizeInBytes()
            + ",\"cardinality\":" + dv.recordCount()
            + ",\"fileSize\":" + dv.fileSizeInBytes()
            + ",\"metadataUri\":\"" + toFileUri(new File(outMetaPath)) + "\"}");
    }

    private static final class LocalTableOps implements TableOperations {
        private final FileIO io = new LocalFileIO();
        private final String outMetaPath;
        private TableMetadata current;

        LocalTableOps(String initialMetaPath, String outMetaPath) {
            this.outMetaPath = outMetaPath;
            this.current = TableMetadataParser.read(io.newInputFile(initialMetaPath));
        }

        @Override
        public TableMetadata current() { return current; }

        @Override
        public TableMetadata refresh() { return current; }

        @Override
        public void commit(TableMetadata base, TableMetadata metadata) {
            TableMetadataParser.write(metadata, io.newOutputFile(toFileUri(new File(outMetaPath))));
            this.current = metadata;
        }

        @Override
        public FileIO io() { return io; }

        @Override
        public String metadataFileLocation(String fileName) {
            return toFileUri(new File(new File(outMetaPath).getParentFile(), fileName));
        }

        @Override
        public LocationProvider locationProvider() {
            return LocationProviders.locationsFor(current.location(), current.properties());
        }
    }

    private static final class LocalFileIO implements FileIO {
        @Override
        public InputFile newInputFile(String path) {
            return Files.localInput(new File(fromFileUri(path)));
        }

        @Override
        public org.apache.iceberg.io.OutputFile newOutputFile(String path) {
            File file = new File(fromFileUri(path));
            return new UriOutputFile(file, toFileUri(file));
        }

        @Override
        public void deleteFile(String path) {
            new File(fromFileUri(path)).delete();
        }
    }

    private static final class UriOutputFile implements org.apache.iceberg.io.OutputFile {
        private final org.apache.iceberg.io.OutputFile inner;
        private final String uri;

        UriOutputFile(File file, String uri) {
            this.inner = Files.localOutput(file);
            this.uri = uri;
        }

        @Override public org.apache.iceberg.io.PositionOutputStream create() { return inner.create(); }
        @Override public org.apache.iceberg.io.PositionOutputStream createOrOverwrite() { return inner.createOrOverwrite(); }
        @Override public String location() { return uri; }
        @Override public InputFile toInputFile() { return inner.toInputFile(); }
    }
}
"""


def _java_classpath() -> str:
    m2 = Path(os.environ.get("ICEBERG_M2_REPO", str(Path.home() / ".m2/repository")))
    globs = [
        "org/apache/iceberg/iceberg-api/1.11.0/iceberg-api-1.11.0.jar",
        "org/apache/iceberg/iceberg-common/1.11.0/iceberg-common-1.11.0.jar",
        "org/apache/iceberg/iceberg-core/1.11.0/iceberg-core-1.11.0.jar",
        "org/apache/iceberg/iceberg-bundled-guava/1.11.0/iceberg-bundled-guava-1.11.0.jar",
        "org/roaringbitmap/RoaringBitmap/1.6.14/RoaringBitmap-1.6.14.jar",
        "org/apache/avro/avro/1.12.1/avro-1.12.1.jar",
        "com/fasterxml/jackson/core/jackson-core/2.21.3/jackson-core-2.21.3.jar",
        "com/fasterxml/jackson/core/jackson-databind/2.21.3/jackson-databind-2.21.3.jar",
        "com/fasterxml/jackson/core/jackson-annotations/2.21*/jackson-annotations-*.jar",
        "org/slf4j/slf4j-api/2.0.17/slf4j-api-2.0.17.jar",
        "org/apache/commons/commons-compress/1.28.0/commons-compress-1.28.0.jar",
        "com/github/ben-manes/caffeine/caffeine/*/*.jar",
        "io/airlift/aircompressor/*/*.jar",
    ]
    jars: list[str] = []
    for pattern in globs:
        matches = sorted(glob.glob(str(m2 / pattern)))
        if not matches:
            raise FileNotFoundError(f"Missing required Iceberg 1.11 jar matching {pattern}")
        jars.append(matches[-1])
    return os.pathsep.join(jars)


def run_interop() -> dict[str, object]:
    cp = _java_classpath()
    with TemporaryDirectory(prefix="iceberg-v3-java-interop-") as tmp:
        root = Path(tmp)
        java_dir = root / "java"
        java_dir.mkdir()
        java_src = java_dir / "VerifyIcebergV3.java"
        java_src.write_text(JAVA_SOURCE, encoding="utf-8")
        subprocess.run(["javac", "-cp", cp, str(java_src)], check=True)
        run_cp = f"{java_dir}{os.pathsep}{cp}"

        # Direction 1: QEngine .NET writes Iceberg V3 table (timestamp_ns, timestamptz_ns, 200 rows, Puffin DV)
        # -> Official Apache Iceberg Java 1.11.0 parses metadata, manifests, Puffin footer, and DV Roaring64 + CRC-32!
        cat = Catalog.local(root / "cat", name="cat", write_namespaces=("v3",))
        cat.create_namespace("v3")
        table_data = pa.table(
            {
                "id": pa.array(list(range(200)), pa.int64()),
                "ts_ns": pa.array([1_734_480_000_000_000_000 + i for i in range(200)], pa.timestamp("ns")),
                "tz_ns": pa.array([1_734_480_000_000_000_500 + i for i in range(200)], pa.timestamp("ns", tz="UTC")),
            }
        )
        deleted_positions = [1, 4, 7, *range(20, 45), 199]
        with qe.Session() as session:
            session.register_catalog("cat", cat)
            r1 = session.createDataFrame(table_data).write_iceberg(
                "cat.v3.interop",
                mode="create",
                expected_snapshot_id=None,
                commit_id=uuid4(),
                format_version=3,
            )
            data_file = cat.metadata_table("v3.interop", "data_files").column("file_path")[0].as_py()
            cat.delete_positions(
                "v3.interop",
                [(data_file, p) for p in deleted_positions],
                expected_table_uuid=r1.table_uuid,
                expected_snapshot_id=r1.snapshot_id,
            )

        meta_log = cat.metadata_table("v3.interop", "metadata_log_entries")
        latest_meta_uri = meta_log.column("file")[meta_log.num_rows - 1].as_py()
        latest_meta_path = latest_meta_uri.removeprefix("file://")

        res1 = subprocess.run(
            [
                "java",
                "-cp",
                run_cp,
                "VerifyIcebergV3",
                "verify-qengine",
                latest_meta_path,
                ",".join(str(p) for p in deleted_positions),
            ],
            capture_output=True,
            text=True,
        )
        if res1.returncode != 0:
            raise RuntimeError(f"Java 1.11 verify-qengine failed:\nSTDOUT:\n{res1.stdout}\nSTDERR:\n{res1.stderr}")
        assert "JAVA_1_11_VERIFIED_QENGINE_V3_ROWS=200 DELETED=29" in res1.stdout, res1.stdout + res1.stderr

        # Direction 2: Official Apache Iceberg Java 1.11.0 commits a V3 Puffin Deletion Vector (with Roaring64 run container!)
        # via BaseDVFileWriter + BaseTable.newRowDelta() -> QEngine .NET reads Java's V3 metadata, manifest-list,
        # delete manifest, and Puffin DV and asserts exact surviving rows!
        cat2 = Catalog.local(root / "cat2", name="cat2", write_namespaces=("j2q",))
        cat2.create_namespace("j2q")
        t2_data = pa.table({"id": pa.array(list(range(25)), pa.int64())})
        with qe.Session() as s2:
            s2.register_catalog("cat2", cat2)
            s2.createDataFrame(t2_data).write_iceberg(
                "cat2.j2q.from_java",
                mode="create",
                expected_snapshot_id=None,
                commit_id=uuid4(),
                format_version=3,
            )
            df2 = cat2.metadata_table("j2q.from_java", "data_files").column("file_path")[0].as_py()
            meta2_uri = cat2.metadata_table("j2q.from_java", "metadata_log_entries").column("file")[0].as_py()
            meta2_path = Path(meta2_uri.removeprefix("file://"))
            table2_dir = meta2_path.parent.parent
            java_puffin = table2_dir / "data" / "java-dv.puffin"
            java_meta_out = table2_dir / "metadata" / "v2-from-java.metadata.json"

            res2 = subprocess.run(
                [
                    "java",
                    "-cp",
                    run_cp,
                    "VerifyIcebergV3",
                    "commit-java-dv",
                    str(meta2_path),
                    df2,
                    str(java_puffin),
                    str(java_meta_out),
                ],
                capture_output=True,
                text=True,
            )
            if res2.returncode != 0:
                raise RuntimeError(f"Java 1.11 commit-java-dv failed:\nSTDOUT:\n{res2.stdout}\nSTDERR:\n{res2.stderr}")
            java_dv_info = json.loads(res2.stdout.strip().splitlines()[-1])
            assert java_dv_info["cardinality"] == 12

            # Point SQLite catalog at Java 1.11's freshly committed V3 metadata and scan with QEngine .NET!
            import sqlite3

            with sqlite3.connect(root / "cat2" / "catalog.db") as conn:
                conn.execute(
                    "UPDATE iceberg_tables SET previous_metadata_location = metadata_location, metadata_location = ? "
                    "WHERE table_namespace = 'j2q' AND table_name = 'from_java'",
                    (java_dv_info["metadataUri"],),
                )
                conn.commit()

            surviving = qe.read_iceberg("cat2.j2q.from_java", session=s2, columns=["id", "_pos", "_row_id"]).to_pylist()
            surviving.sort(key=lambda r: r["id"])
            expected_surviving = [i for i in range(25) if i not in {0, 3, *range(10, 20)}]
            assert [r["id"] for r in surviving] == expected_surviving
            assert [r["_pos"] for r in surviving] == expected_surviving
            assert [r["_row_id"] for r in surviving] == expected_surviving

        return {
            "status": "passed",
            "iceberg_java_version": "1.11.0",
            "qengine_to_java_verified": True,
            "java_to_qengine_verified": True,
            "qengine_rows_read_by_java": 200,
            "qengine_dv_positions_verified_by_java": len(deleted_positions),
            "java_dv_cardinality": java_dv_info["cardinality"],
            "java_dv_surviving_rows_verified_by_qengine": len(expected_surviving),
        }


if __name__ == "__main__":
    print(json.dumps(run_interop(), indent=2))
