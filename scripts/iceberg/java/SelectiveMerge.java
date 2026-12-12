// Synthetic input and independent snapshot checks for the opt-in REST rewrite matrix.
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.parquet.Parquet;

final class SelectiveMerge {
    static final Path CONFIG = Path.of("selective");
    private static final int ROWS = 1024;

    static void seed(Table table) throws IOException {
        String[] config = Files.readString(CONFIG).strip().split(" ");
        boolean moves = config[0].equals("moves");
        int count = Integer.parseInt(config[1]);
        String[] items = {"A", "B", null, "keep"};
        int size = moves ? 1 : ROWS / count;
        var factory = new GenericAppenderFactory(table.schema(), table.spec());
        var append = table.newAppend();
        for (int i = 0; i < count; i++) {
            var output = table.io().newOutputFile(table.location() + "/data/seed-" + i + ".parquet");
            var key = new PartitionKey(table.spec(), table.schema());
            if (moves) key.set(0, items[i]);
            var writer = factory.newDataWriter(table.encryption().encrypt(output), FileFormat.PARQUET, key);
            try (writer) {
                for (long j = i * size; j < (i + 1) * size; j++) {
                    var row = GenericRecord.create(table.schema());
                    row.setField("id", j);
                    row.setField("item", moves ? items[i] : "v" + j);
                    writer.write(row);
                }
            }
            DataFile data = writer.toDataFile();
            append.appendFile(config[0].equals("no-metrics") ? data.copyWithoutStats() : data);
        }
        append.commit();
        Files.writeString(Path.of("seed-id"), Long.toString(table.currentSnapshot().snapshotId()));
    }

    private static void check(boolean valid, String message) {
        if (!valid) throw new IllegalStateException(message);
    }

    // A table reader may supply identity values from metadata. Inspect the physical column too.
    private static void verifyPartition(Table table, DataFile file) throws IOException {
        var input = table.io().newInputFile(file.location());
        long count = 0;
        String tuple = file.partition().get(0, String.class);
        try (var rows = Parquet.read(input).project(table.schema())
                .createReaderFunc(schema -> GenericParquetReaders.buildReader(table.schema(), schema)).<org.apache.iceberg.data.Record>build()) {
            for (var row : rows) {
                check(java.util.Objects.equals(tuple, row.getField("item")), "Physical row has wrong partition");
                count++;
            }
        }
        check(count == file.recordCount(), "Physical partition record count differs");
    }

    private static Map<String, DataFile> inventory(Table table, Snapshot snapshot) throws IOException {
        Map<String, DataFile> files = new HashMap<>();
        try (var tasks = table.newScan().useSnapshot(snapshot.snapshotId()).planFiles()) {
            for (var task : tasks) {
                var file = task.file();
                check(task.deletes().isEmpty() && file.specId() == table.spec().specId(), "Unexpected deletes or spec");
                if (!table.spec().isUnpartitioned()) verifyPartition(table, file);
                check(files.put(file.location(), file.copy()) == null, "Duplicate live file");
            }
        }
        return files;
    }

    private static void totals(Snapshot snapshot, String prefix, String sizeKey, Iterable<DataFile> files) {
        long count = 0, bytes = 0, rows = 0;
        for (var file : files) {
            count++;
            rows += file.recordCount();
            bytes += file.fileSizeInBytes();
        }
        Map.of(prefix + "-data-files", count, prefix + "-records", rows, sizeKey, bytes).forEach((key, value) ->
            check(Long.toString(value).equals(snapshot.summary().get(key)), "Wrong summary: " + key));
    }

    private static void same(DataFile before, DataFile after) {
        check(before != null && after != null && before.dataSequenceNumber().equals(after.dataSequenceNumber())
            && before.fileSequenceNumber().equals(after.fileSequenceNumber()) && before.specId() == after.specId()
            && before.partition().equals(after.partition()) && before.recordCount() == after.recordCount()
            && before.fileSizeInBytes() == after.fileSizeInBytes(), "Changed file metadata or sequence");
    }

    static void verify(Table table) throws IOException {
        Snapshot snapshot = table.currentSnapshot();
        var prior = inventory(table, table.snapshot(snapshot.parentId()));
        var current = inventory(table, snapshot);
        var removed = snapshot.removedDataFiles(table.io());
        var added = snapshot.addedDataFiles(table.io());
        totals(snapshot, "total", "total-files-size", current.values());
        totals(snapshot, "deleted", "removed-files-size", removed);
        totals(snapshot, "added", "added-files-size", added);
        Set<String> expected = new HashSet<>(Files.readAllLines(Path.of("removed")));
        for (var file : removed) {
            check(expected.remove(file.location()), "Unexpected removal: " + file.location());
            same(prior.remove(file.location()), file);
            check(!current.containsKey(file.location()), "Deleted file still live");
        }
        check(expected.isEmpty(), "Missing removals: " + expected);
        for (var file : added) {
            check(file.dataSequenceNumber() == snapshot.sequenceNumber()
                && file.fileSequenceNumber() == snapshot.sequenceNumber(), "Incorrect added sequence");
            same(current.remove(file.location()), file);
        }
        check(prior.keySet().equals(current.keySet()), "Unexpected retained files");
        prior.forEach((path, file) -> same(file, current.get(path)));
    }
}
