import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;
import org.apache.iceberg.*;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Projections;
import org.apache.iceberg.io.*;
import org.apache.iceberg.shaded.com.fasterxml.jackson.databind.JsonNode;
import org.apache.iceberg.shaded.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.iceberg.types.Types;

/** Independent mixed-writer-spec fixture. No native .NET writer or Python implementation is used. */
public final class GeneratePartitionFixtures {
  static final String PREFIX = "iceberg-fixture://partition-evolution/";
  static final String UUID = "dddddddd-1234-4321-8765-123456789abc";
  static final long EPOCH = 1710000000000L;
  static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
      Types.NestedField.optional(2, "event", Types.DateType.get()), Types.NestedField.optional(3, "label", Types.StringType.get()));
  static final Map<String, String> PROPERTIES = new TreeMap<>(Map.of("format-version", "2",
      "write.parquet.compression-codec", "uncompressed", "write.parquet.row-group-size-bytes", "1024",
      "commit.manifest-merge.enabled", "false"));

  public static void main(String[] args) throws Exception {
    Path root = Paths.get(args[0]).toAbsolutePath().resolve("partition-evolution");
    if (args.length > 1 && args[1].equals("--verify")) { verify(root); return; }
    if (Files.exists(root)) try (var paths = Files.walk(root)) {
      for (Path path : paths.sorted(Comparator.reverseOrder()).collect(Collectors.toList())) Files.delete(path);
    }
    Files.createDirectories(root);
    FixtureIO io = new FixtureIO(root);
    Operations ops = new Operations(io);
    ObjectNode initial = (ObjectNode) GenerateFixtures.JSON.readTree(TableMetadataParser.toJson(
        TableMetadata.newTableMetadata(SCHEMA, PartitionSpec.unpartitioned(), PREFIX.substring(0, PREFIX.length() - 1), PROPERTIES)));
    initial.put("table-uuid", UUID);
    ops.commit(null, TableMetadataParser.fromJson(initial));
    Table table = new BaseTable(ops, "independent.partition_evolution");
    append(table, io, new Object[][] {{1L, "1969-12-31"}, {2L, "2024-02-29"}});
    long historical = table.currentSnapshot().snapshotId();
    table.updateSpec().addField("event_day", Expressions.day("event")).commit();
    append(table, io, new Object[][] {{3L, "2024-02-29"}, {4L, "2024-03-01"}, {5L, null}});
    table.updateSpec().removeField("event_day").addField("event_month", Expressions.month("event")).commit();
    append(table, io, new Object[][] {{6L, "2024-02-28"}, {7L, "2024-03-02"}, {8L, null}});
    table.updateSpec().removeField("event_month").addField("id_bucket", Expressions.bucket("id", 4)).commit();
    append(table, io, new Object[][] {{9L, "2024-02-29"}, {10L, "2024-04-01"}});
    long current = table.currentSnapshot().snapshotId();
    Map<String, Object> expected = new LinkedHashMap<>();
    expected.put("producer", "Apache Iceberg Java 1.6.1");
    expected.put("prefix", PREFIX); expected.put("tableUuid", UUID); expected.put("schema", GenerateFixtures.JSON.readTree(SchemaParser.toJson(SCHEMA)));
    expected.put("historicalMetadata", PREFIX + "metadata/v2.metadata.json");
    expected.put("currentMetadata", PREFIX + "metadata/v8.metadata.json");
    expected.put("historical", describe(table, historical)); expected.put("current", describe(table, current));
    expected.put("filtered", query(table, current, Expressions.equal("event", "2024-02-29")));
    expected.put("partitionOnlyPaths", partitionOnly(table, current, Expressions.equal("event", "2024-02-29")));
    expected.put("bucketPartitionOnlyPaths", partitionOnly(table, current, Expressions.equal("id", 9L)));
    expected.put("nulls", query(table, current, Expressions.isNull("event")));
    expected.put("negative", query(table, current, Expressions.lessThan("event", "1970-01-01")));
    table.updateSpec().renameField("id_bucket", "bucket_renamed").commit();
    expected.put("specOnlyMetadata", PREFIX + "metadata/v9.metadata.json");
    append(table, io, new Object[][] {{11L, "2024-02-29"}});
    expected.put("appendedMetadata", PREFIX + "metadata/v10.metadata.json");
    expected.put("appended", describe(table, table.currentSnapshot().snapshotId()));
    GenerateFixtures.writeJson(root.resolve("expected.json"), expected);
    verify(root);
    GenerateFixtures.writeChecksums(root);
  }

  static void append(Table table, FixtureIO io, Object[][] input) throws IOException {
    Map<String, List<Record>> groups = new LinkedHashMap<>();
    Map<String, PartitionKey> keys = new LinkedHashMap<>();
    for (Object[] values : input) {
      GenericRecord row = GenericRecord.create(SCHEMA);
      row.set(0, values[0]); row.set(1, values[1] == null ? null : LocalDate.parse(values[1].toString())); row.set(2, "r" + values[0]);
      PartitionKey key = new PartitionKey(table.spec(), SCHEMA);
      key.partition(new InternalRecordWrapper(SCHEMA.asStruct()).wrap(row));
      String partition = key.toPath();
      groups.computeIfAbsent(partition, ignored -> new ArrayList<>()).add(row); keys.put(partition, key.copy());
    }
    AppendFiles append = table.newAppend();
    int index = 0;
    for (var group : groups.entrySet()) {
      String location = PREFIX + "data/spec" + table.spec().specId() + "-batch" + input[0][0] + "-" + index++ + ".parquet";
      DataWriter<Record> writer = new GenericAppenderFactory(SCHEMA, table.spec()).setAll(PROPERTIES).newDataWriter(
          EncryptedFiles.plainAsEncryptedOutput(io.newOutputFile(location)), FileFormat.PARQUET, keys.get(group.getKey()));
      for (Record row : group.getValue()) writer.write(row);
      writer.close(); append.appendFile(writer.toDataFile());
    }
    append.commit();
  }

  static Map<String, Object> describe(Table table, long snapshot) throws IOException {
    return GenerateFixtures.map("snapshotId", snapshot, "orderedRows", rows(table, snapshot, Expressions.alwaysTrue()),
        "tasks", tasks(table, snapshot, Expressions.alwaysTrue()));
  }
  static Map<String, Object> query(Table table, long snapshot, Expression filter) throws IOException {
    return GenerateFixtures.map("orderedRows", rows(table, snapshot, filter), "tasks", tasks(table, snapshot, filter));
  }
  static List<List<Object>> rows(Table table, long snapshot, Expression filter) throws IOException {
    List<List<Object>> rows = new ArrayList<>();
    try (CloseableIterable<Record> input = IcebergGenerics.read(table).useSnapshot(snapshot).where(filter).build()) {
      for (Record row : input) rows.add(Arrays.asList(row.get(0), row.get(1) == null ? null : row.get(1).toString(), row.get(2).toString()));
    }
    rows.sort(Comparator.comparingLong(row -> ((Number)row.get(0)).longValue())); return rows;
  }
  static List<Object> tasks(Table table, long snapshot, Expression filter) throws IOException {
    List<Object> result = new ArrayList<>();
    try (CloseableIterable<FileScanTask> input = table.newScan().useSnapshot(snapshot).filter(filter).planFiles()) {
      for (FileScanTask task : input) {
        Map<Integer, Object> partition = new LinkedHashMap<>();
        for (int i = 0; i < task.spec().fields().size(); i++) partition.put(task.spec().fields().get(i).fieldId(), task.file().partition().get(i, Object.class));
        result.add(GenerateFixtures.map("path", task.file().path().toString(), "specId", task.spec().specId(),
            "recordCount", task.file().recordCount(), "fileSizeInBytes", task.file().fileSizeInBytes(), "partition", partition));
      }
    }
    result.sort(Comparator.comparing(task -> ((Map<?, ?>)task).get("path").toString())); return result;
  }
  static List<String> partitionOnly(Table table, long snapshot, Expression filter) throws IOException {
    List<String> paths = new ArrayList<>();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().useSnapshot(snapshot).planFiles()) {
      for (FileScanTask task : tasks)
        if (new Evaluator(task.spec().partitionType(), Projections.inclusive(task.spec()).project(filter)).eval(task.file().partition()))
          paths.add(task.file().path().toString());
    }
    paths.sort(String::compareTo); return paths;
  }
  static void verify(Path root) throws Exception {
    FixtureIO io = new FixtureIO(root);
    JsonNode expected = GenerateFixtures.JSON.readTree(root.resolve("expected.json").toFile());
    Operations ops = new Operations(io);
    ops.current = TableMetadataParser.read(io, expected.get("currentMetadata").asText());
    Table table = new BaseTable(ops, "verify.partition_evolution");
    List<List<Object>> all = rows(table, 7004, Expressions.alwaysTrue());
    if (all.size() != 10) throw new AssertionError("Expected ten independently read Java rows");
    if (!rows(table, 7004, Expressions.equal("event", "2024-02-29")).stream().map(row -> row.get(0)).collect(Collectors.toList()).equals(Arrays.asList(2L, 3L, 9L)))
      throw new AssertionError("Java filtered rows differ from explicit [2,3,9]");
    if (!GenerateFixtures.JSON.readTree(GenerateFixtures.JSON.writeValueAsString(describe(table, 7004))).equals(expected.get("current")))
      throw new AssertionError("Java reopen metadata/tasks differ");
  }

  static final class Operations implements TableOperations {
    final FixtureIO io; TableMetadata current; int version; long snapshot = 7000;
    Operations(FixtureIO io) { this.io = io; }
    public TableMetadata current() { return current; } public TableMetadata refresh() { return current; }
    public FileIO io() { return io; } public long newSnapshotId() { return ++snapshot; }
    public String metadataFileLocation(String name) {
      String stable = name.startsWith("snap-") ? name.replaceFirst("(snap-[0-9]+-[0-9]+)-.*\\.avro", "$1.avro") : "manifest-" + snapshot + name.substring(name.lastIndexOf("-m"));
      return PREFIX + "metadata/" + stable;
    }
    public LocationProvider locationProvider() { return LocationProviders.locationsFor(PREFIX.substring(0, PREFIX.length()-1), PROPERTIES); }
    public void commit(TableMetadata base, TableMetadata update) {
      if (base != current) throw new IllegalStateException("Fixture head changed");
      try {
        ObjectNode json = (ObjectNode) GenerateFixtures.JSON.readTree(TableMetadataParser.toJson(update));
        json.put("last-updated-ms", EPOCH + ++version * 1000);
        for (JsonNode value : json.path("snapshots")) ((ObjectNode)value).put("timestamp-ms", EPOCH + (value.path("snapshot-id").asLong() - 7000) * 1000);
        for (JsonNode value : json.path("snapshot-log")) ((ObjectNode)value).put("timestamp-ms", EPOCH + (value.path("snapshot-id").asLong() - 7000) * 1000);
        for (JsonNode value : json.path("metadata-log")) {
          String old = value.path("metadata-file").asText();
          int revision = Integer.parseInt(old.substring(old.lastIndexOf("/v") + 2, old.indexOf(".metadata.json")));
          ((ObjectNode)value).put("timestamp-ms", EPOCH + revision * 1000);
        }
        String location = PREFIX + "metadata/v" + version + ".metadata.json";
        current = TableMetadataParser.fromJson(location, json); TableMetadataParser.write(current, io.newOutputFile(location));
      } catch (IOException error) { throw new RuntimeException(error); }
    }
  }
  static final class FixtureIO implements FileIO {
    final Path root; FixtureIO(Path root) { this.root = root; }
    Path path(String location) {
      if (!location.startsWith(PREFIX)) throw new IllegalArgumentException("Unexpected fixture URI");
      Path path = root.resolve(location.substring(PREFIX.length())).normalize();
      if (!path.startsWith(root)) throw new IllegalArgumentException("Escaping fixture URI"); return path;
    }
    public InputFile newInputFile(String location) {
      InputFile local = org.apache.iceberg.Files.localInput(path(location).toFile());
      return new InputFile() { public long getLength() { return local.getLength(); } public SeekableInputStream newStream() { return local.newStream(); }
        public String location() { return location; } public boolean exists() { return local.exists(); } };
    }
    public OutputFile newOutputFile(String location) {
      Path path = path(location); try { Files.createDirectories(path.getParent()); } catch (IOException error) { throw new RuntimeException(error); }
      OutputFile local = org.apache.iceberg.Files.localOutput(path.toFile());
      return new OutputFile() {
        public String location() { return location; } public InputFile toInputFile() { return newInputFile(location); }
        public PositionOutputStream create() { return stream(local.create()); } public PositionOutputStream createOrOverwrite() { return stream(local.createOrOverwrite()); }
        PositionOutputStream stream(PositionOutputStream output) {
          return new PositionOutputStream() {
            boolean closed; public long getPos() throws IOException { return output.getPos(); }
            public void write(int value) throws IOException { output.write(value); } public void write(byte[] value,int offset,int length) throws IOException { output.write(value,offset,length); }
            public void flush() throws IOException { output.flush(); }
            public void close() throws IOException { if (closed) return; closed=true; output.close();
              if (location.endsWith(".avro")) GenerateFixtures.canonicalSync(path,location);
              if (location.endsWith(".parquet")) GenerateFixtures.canonicalParquetFooter(path); }
          };
        }
      };
    }
    public void deleteFile(String location) { try { Files.deleteIfExists(path(location)); } catch (IOException error) { throw new RuntimeException(error); } }
  }
}
