import java.io.IOException;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.LocationProviders;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestWriter;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.shaded.com.fasterxml.jackson.databind.JsonNode;
import org.apache.iceberg.shaded.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.iceberg.shaded.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.iceberg.shaded.org.apache.avro.file.DataFileReader;
import org.apache.iceberg.shaded.org.apache.avro.file.DataFileWriter;
import org.apache.iceberg.shaded.org.apache.avro.file.CodecFactory;
import org.apache.iceberg.shaded.org.apache.avro.generic.GenericDatumReader;
import org.apache.iceberg.shaded.org.apache.avro.generic.GenericDatumWriter;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.util.BucketUtil;

/** Apache Iceberg is both the producer and the independent scan/visible-row oracle. */
public final class GenerateFixtures {
  static final String PREFIX = "iceberg-fixture://v2-deletes/";
  static final String UUID = "12345678-1234-4321-8765-123456789abc";
  static final long EPOCH = 1710000000000L;
  static final ObjectMapper JSON = new ObjectMapper();
  static final Schema SCHEMA = new Schema(
      Types.NestedField.required(1, "id", Types.IntegerType.get()),
      Types.NestedField.optional(2, "value", Types.StringType.get()));
  static final Schema EQUALITY_SCHEMA = SCHEMA.select("id");
  static final PartitionSpec SPEC = PartitionSpec.unpartitioned();
  static final Map<String, String> PROPERTIES = new TreeMap<>(Map.of(
      "format-version", "2", "write.parquet.compression-codec", "uncompressed",
      "write.parquet.row-group-size-bytes", "1024", "commit.manifest-merge.enabled", "false"));

  public static void main(String[] args) throws Exception {
    Path root = Paths.get(args[0]).toAbsolutePath();
    Files.createDirectories(root);
    Path tableRoot = root.resolve("v2-deletes");
    if (args.length > 1 && args[1].equals("--vectors-only")) {
      generateVectors(root.resolve("transforms"));
      verifyVectors(root.resolve("transforms"));
      return;
    }
    if (args.length > 1 && args[1].equals("--verify")) {
      verify(tableRoot);
      verifyVectors(root.resolve("transforms"));
      return;
    }
    if (Files.exists(tableRoot)) {
      // Never delete outside this generator's one explicitly owned fixture directory.
      try (var paths = Files.walk(tableRoot)) {
        for (Path p : paths.sorted(Comparator.reverseOrder()).collect(Collectors.toList())) Files.delete(p);
      }
    }
    FixtureIO io = new FixtureIO(tableRoot);
    Operations ops = new Operations(io);
    TableMetadata empty = TableMetadata.newTableMetadata(SCHEMA, SPEC, PREFIX.substring(0, PREFIX.length() - 1), PROPERTIES);
    // Creation normally chooses a random UUID; pin it before producing any snapshot.
    ObjectNode initial = (ObjectNode) JSON.readTree(TableMetadataParser.toJson(empty));
    initial.put("table-uuid", UUID);
    ops.commit(null, TableMetadataParser.fromJson(initial));
    Table table = new BaseTable(ops, "independent.v2_deletes");
    DataFile a = data(io, "data/a.parquet", new Object[][] {{1, "one"}, {2, "two"}, {3, null}, {4, "four"}});
    DataFile b = data(io, "data/b.parquet", new Object[][] {{5, "five"}, {6, "six"}, {7, "seven"}, {7, "seven"}});
    table.newFastAppend().appendFile(a).appendFile(b).commit();
    long historical = table.currentSnapshot().snapshotId();
    DataFile c = data(io, "data/c.parquet", new Object[][] {{3, "reinserted"}, {8, "eight"}});
    GenericAppenderFactory factory = new GenericAppenderFactory(SCHEMA, SPEC, new int[] {1}, EQUALITY_SCHEMA, null).setAll(PROPERTIES);
    EqualityDeleteWriter<Record> eq = factory.newEqDeleteWriter(
        EncryptedFiles.plainAsEncryptedOutput(io.newOutputFile(PREFIX + "delete/equality.parquet")), FileFormat.PARQUET, null);
    for (int id : new int[] {3, 6, 9}) eq.write(record(EQUALITY_SCHEMA, id));
    eq.close();
    PositionDeleteWriter<Record> pos = factory.newPosDeleteWriter(
        EncryptedFiles.plainAsEncryptedOutput(io.newOutputFile(PREFIX + "delete/position.parquet")), FileFormat.PARQUET, null);
    pos.write(PositionDelete.<Record>create().set(a.path(), 1, null));
    pos.write(PositionDelete.<Record>create().set(b.path(), 3, null));
    pos.close();
    table.newRowDelta().addRows(c).addDeletes(eq.toDeleteFile()).addDeletes(pos.toDeleteFile()).commit();
    long current = table.currentSnapshot().snapshotId();
    // Reopen the persisted JSON, manifests and Parquet files for oracle reads.
    table = reopen(io);
    List<List<Object>> oldRows = visibleRows(table, historical);
    List<List<Object>> newRows = visibleRows(table, current);
    assertRows(oldRows, new Object[][] {{1,"one"},{2,"two"},{3,null},{4,"four"},{5,"five"},{6,"six"},{7,"seven"},{7,"seven"}});
    assertRows(newRows, new Object[][] {{1,"one"},{3,"reinserted"},{4,"four"},{5,"five"},{7,"seven"},{8,"eight"}});
    Map<String, Object> expected = map(
        "producer", "Apache Iceberg Java 1.6.1 (no Spark process)",
        "uriPrefix", PREFIX, "tableUuid", UUID, "formatVersion", 2,
        "schema", JSON.readTree(SchemaParser.toJson(SCHEMA)),
        "emptyMetadata", PREFIX + "metadata/v1.metadata.json",
        "historicalMetadata", PREFIX + "metadata/v2.metadata.json",
        "currentMetadata", PREFIX + "metadata/v3.metadata.json",
        "historical", snapshot(table, historical, oldRows), "current", snapshot(table, current, newRows));
    writeJson(tableRoot.resolve("expected.json"), expected);
    contracts(io, table.snapshot(historical).manifestListLocation());
    appendContracts(io, a, b, c);
    rangeContracts(io);
    writeChecksums(tableRoot);
    verify(tableRoot);
    generateVectors(root.resolve("transforms"));
    verifyVectors(root.resolve("transforms"));
    System.out.println("Generated and independently read Java fixture: " + tableRoot);
    System.out.println("Historical snapshot " + historical + ": " + oldRows.size() + " rows; current " + current + ": " + newRows.size() + " rows");
  }

  static void rangeContracts(FixtureIO io) throws Exception {
    Schema schema = new Schema(Types.NestedField.optional(1, "id", Types.LongType.get()),
        Types.NestedField.optional(2, "day", Types.DateType.get()), Types.NestedField.optional(3, "value", Types.StringType.get()),
        Types.NestedField.optional(4, "large", Types.StringType.get()));
    Map<String, String> properties = new TreeMap<>(PROPERTIES);
    properties.put("write.parquet.row-group-size-bytes", "1");
    properties.put("write.parquet.row-group-check-min-record-count", "1024");
    properties.put("write.parquet.row-group-check-max-record-count", "1024");
    properties.put("write.parquet.dict-size-bytes", "1");
    var writer = new GenericAppenderFactory(schema, SPEC).setAll(properties).newDataWriter(
        EncryptedFiles.plainAsEncryptedOutput(io.newOutputFile(PREFIX + "contracts/ranges/data.parquet")), FileFormat.PARQUET, null);
    for (int i = 0; i < 8192; i++) writer.write(record(schema, (long)i, java.time.LocalDate.of(2020, 1, 1).plusDays(i), Integer.toString(i), String.format(java.util.Locale.ROOT, "%0512d", i)));
    writer.close();
    Operations ops = new Operations(io, "contracts/ranges", 3000);
    ObjectNode initial = (ObjectNode)JSON.readTree(TableMetadataParser.toJson(TableMetadata.newTableMetadata(schema, SPEC,
        PREFIX.substring(0, PREFIX.length() - 1), properties)));
    initial.put("table-uuid", "cccccccc-1234-4321-8765-123456789abc");
    ops.commit(null, TableMetadataParser.fromJson(initial));
    Table table = new BaseTable(ops, "independent.range_projection");
    table.newFastAppend().appendFile(writer.toDataFile()).commit();
    int count = 0;
    try (CloseableIterable<Record> rows = IcebergGenerics.read(table).build()) {
      for (Record row : rows) {
        if (((Long)row.get(0)) != count || !row.get(2).toString().equals(Integer.toString(count))) throw new AssertionError("Range fixture Java row mismatch");
        count++;
      }
    }
    if (count != 8192) throw new AssertionError("Range fixture Java row count differs");
    byte[] bytes = Files.readAllBytes(io.path(PREFIX + "contracts/ranges/data.parquet"));
    int end = bytes.length - 8;
    int length = (bytes[end] & 255) | ((bytes[end+1] & 255) << 8) | ((bytes[end+2] & 255) << 16) | ((bytes[end+3] & 255) << 24);
    var footer = org.apache.iceberg.shaded.org.apache.parquet.format.Util.readFileMetaData(new ByteArrayInputStream(bytes, end-length, length));
    if (footer.getRow_groupsSize() != 8 || footer.getRow_groups().stream().anyMatch(group -> group.getNum_rows() != 1024))
      throw new AssertionError("Range fixture requires exactly eight 1024-row groups");
    writeJson(io.root.resolve("contracts/ranges/expected.json"), map("producer", "Apache Iceberg Java 1.6.1", "schema", JSON.readTree(SchemaParser.toJson(schema)),
        "currentMetadata", PREFIX + "contracts/ranges/v2.metadata.json", "snapshotId", 3001, "rowCount", 8192, "rowGroups", 8,
        "rowGroupRows", 1024, "file", file(writer.toDataFile()), "filteredFirstId", 7168, "filteredRowCount", 1024));
  }

  static void appendContracts(FixtureIO io, DataFile a, DataFile b, DataFile c) throws Exception {
    Operations ops = new Operations(io, "contracts/append-only", 2000);
    ObjectNode initial = (ObjectNode)JSON.readTree(TableMetadataParser.toJson(TableMetadata.newTableMetadata(SCHEMA, SPEC,
        PREFIX.substring(0, PREFIX.length() - 1), PROPERTIES)));
    initial.put("table-uuid", "bbbbbbbb-1234-4321-8765-123456789abc");
    ops.commit(null, TableMetadataParser.fromJson(initial));
    Table table = new BaseTable(ops, "independent.append_only");
    List<Object> snapshots = new ArrayList<>();
    for (DataFile file : new DataFile[] {a, b, c}) {
      table.newFastAppend().appendFile(file).commit();
      long id = table.currentSnapshot().snapshotId();
      snapshots.add(snapshot(table, id, visibleRows(table, id)));
    }
    writeJson(io.root.resolve("contracts/append-only/expected.json"), map("producer", "Apache Iceberg Java 1.6.1",
        "currentMetadata", PREFIX + "contracts/append-only/v4.metadata.json", "snapshots", snapshots));
  }

  static void generateVectors(Path root) throws Exception {
    List<Object> vectors = new ArrayList<>();
    for (String[] inputs : new String[][] {
        {"int", "0", "34", "-1", "-34", "-2147483648", "2147483647"},
        {"long", "0", "34", "-1", "-34", "-9223372036854775808", "9223372036854775807"},
        {"string", "", "iceberg", "é水😀", "a😀bc", "e\u0301"},
        {"binary", "", "00017fff80", "ff0080"},
        {"fixed[3]", "00017f", "ff0080"},
        {"uuid", "f79c3e09-677c-4bbd-a479-3f349cb785e7", "00000000-0000-0000-0000-000000000000"},
        {"decimal(9,2)", "0.00", "12.34", "-12.34", "1234567.89", "-0.01"},
        {"decimal(38,9)", "12345678901234567890123456789.123456789", "-12345678901234567890123456789.123456789"},
        {"date", "-25567", "-1", "0", "11016"},
        {"time", "0", "1", "86399999999"},
        {"timestamp", "-2208988800000000", "-1", "0", "951782400000000", "1710000000123456"},
        {"timestamptz", "-1", "0", "1710000000123456"}}) {
      String type = inputs[0];
      for (int i = 1; i < inputs.length; i++) {
        vector(vectors, type, inputs[i], "encode", null);
        vector(vectors, type, inputs[i], "hash", null);
        vector(vectors, type, inputs[i], "bucket", 16);
        if (type.equals("int") || type.equals("long") || type.equals("string") || type.equals("binary") || type.startsWith("decimal"))
          vector(vectors, type, inputs[i], "truncate", type.equals("string") ? 2 : type.equals("binary") ? 3 : 10);
        if (type.equals("date") || type.startsWith("timestamp")) {
          for (String operation : new String[] {"year", "month", "day"}) vector(vectors, type, inputs[i], operation, null);
          if (!type.equals("date")) vector(vectors, type, inputs[i], "hour", null);
        }
      }
    }
    for (String type : new String[] {"boolean", "float", "double"}) {
      String[] inputs = type.equals("boolean") ? new String[] {"false", "true"} : new String[] {"0.0", "-0.0", "1.5", "NaN", "Infinity", "-Infinity"};
      for (String input : inputs) vector(vectors, type, input, "encode", null);
    }
    for (String operation : new String[] {"bucket", "truncate", "year", "month", "day", "hour", "identity", "void"})
      vector(vectors, operation.equals("hour") || operation.equals("year") || operation.equals("month") || operation.equals("day") ? "timestamp" : "int",
          null, operation, operation.equals("bucket") ? Integer.valueOf(16) : operation.equals("truncate") ? Integer.valueOf(10) : null);
    vector(vectors, "string", "iceberg", "identity", null);
    vector(vectors, "int", "34", "void", null);
    Files.createDirectories(root);
    writeJson(root.resolve("expected.json"), map("producer", "Apache Iceberg Java 1.6.1", "inputEncoding",
        "All non-null inputs are strings. Integers/date/time/timestamps use signed decimal; timestamps and time use microseconds, date uses epoch days; binary/fixed use lowercase hex; decimal uses fixed-scale text; float/double use Java spellings.",
        "vectors", vectors));
    writeChecksums(root);
    System.out.println("Generated " + vectors.size() + " independent Java transform/encoding vectors");
  }

  static void vector(List<Object> vectors, String type, String input, String operation, Integer parameter) {
    vectors.add(map("type", type, "input", input, "operation", operation, "parameter", parameter, "result", evaluate(type, input, operation, parameter)));
  }

  static Object evaluate(String name, String input, String operation, Integer parameter) {
    Type type = vectorType(name);
    Object value = vectorValue(name, input);
    if (operation.equals("encode")) return hex(Conversions.toByteBuffer(type, value));
    if (operation.equals("hash")) {
      switch (type.typeId()) {
        case INTEGER: case DATE: return BucketUtil.hash((Integer)value);
        case LONG: case TIME: case TIMESTAMP: return BucketUtil.hash((Long)value);
        case STRING: return BucketUtil.hash((String)value);
        case BINARY: case FIXED: return BucketUtil.hash((ByteBuffer)value);
        case UUID: return BucketUtil.hash((java.util.UUID)value);
        case DECIMAL: return BucketUtil.hash((BigDecimal)value);
        default: throw new IllegalArgumentException("Unsupported vector hash: " + name);
      }
    }
    Object result;
    switch (operation) {
      case "bucket": result = Transforms.bucket(parameter).bind(type).apply(value); break;
      case "truncate": result = Transforms.truncate(parameter).bind(type).apply(value); break;
      case "year": result = Transforms.year().bind(type).apply(value); break;
      case "month": result = Transforms.month().bind(type).apply(value); break;
      case "day": result = Transforms.day().bind(type).apply(value); break;
      case "hour": result = Transforms.hour().bind(type).apply(value); break;
      case "identity": result = Transforms.identity().bind(type).apply(value); break;
      case "void": result = Transforms.alwaysNull().bind(type).apply(value); break;
      default: throw new IllegalArgumentException("Unknown operation " + operation);
    }
    if (result == null) return null;
    if (operation.equals("truncate") || operation.equals("identity")) {
      if (result instanceof ByteBuffer) return hex((ByteBuffer)result);
      if (result instanceof BigDecimal) return ((BigDecimal)result).toPlainString();
      return result.toString();
    }
    return result;
  }

  static Type vectorType(String name) {
    if (name.startsWith("decimal(")) {
      String[] parts = name.substring(8, name.length() - 1).split(",");
      return Types.DecimalType.of(Integer.parseInt(parts[0]), Integer.parseInt(parts[1]));
    }
    switch (name) {
      case "boolean": return Types.BooleanType.get();
      case "int": return Types.IntegerType.get();
      case "long": return Types.LongType.get();
      case "float": return Types.FloatType.get();
      case "double": return Types.DoubleType.get();
      case "string": return Types.StringType.get();
      case "binary": return Types.BinaryType.get();
      case "fixed[3]": return Types.FixedType.ofLength(3);
      case "uuid": return Types.UUIDType.get();
      case "date": return Types.DateType.get();
      case "time": return Types.TimeType.get();
      case "timestamp": return Types.TimestampType.withoutZone();
      case "timestamptz": return Types.TimestampType.withZone();
      default: throw new IllegalArgumentException("Unknown vector type " + name);
    }
  }

  static Object vectorValue(String name, String value) {
    if (value == null) return null;
    if (name.startsWith("decimal(")) return new BigDecimal(value);
    switch (name) {
      case "boolean": return Boolean.valueOf(value);
      case "int": case "date": return Integer.valueOf(value);
      case "long": case "time": case "timestamp": case "timestamptz": return Long.valueOf(value);
      case "float": return Float.valueOf(value);
      case "double": return Double.valueOf(value);
      case "binary": case "fixed[3]":
        byte[] bytes = new byte[value.length() / 2];
        for (int i = 0; i < bytes.length; i++) bytes[i] = (byte)Integer.parseInt(value.substring(i * 2, i * 2 + 2), 16);
        return ByteBuffer.wrap(bytes);
      case "uuid": return java.util.UUID.fromString(value);
      default: return value;
    }
  }

  static String hex(ByteBuffer value) {
    if (value == null) return null;
    ByteBuffer bytes = value.duplicate();
    StringBuilder result = new StringBuilder();
    while (bytes.hasRemaining()) result.append(String.format("%02x", bytes.get()));
    return result.toString();
  }

  static void verifyVectors(Path root) throws Exception {
    verifyChecksums(root);
    JsonNode document = JSON.readTree(root.resolve("expected.json").toFile());
    for (JsonNode vector : document.path("vectors")) {
      String input = vector.path("input").isNull() ? null : vector.path("input").asText();
      Integer parameter = vector.path("parameter").isNull() ? null : vector.path("parameter").asInt();
      JsonNode actual = JSON.readTree(JSON.writeValueAsString(evaluate(vector.path("type").asText(), input, vector.path("operation").asText(), parameter)));
      if (!actual.equals(vector.path("result"))) throw new AssertionError("Transform vector differs: " + vector);
    }
  }

  static Table reopen(FixtureIO io) {
    Operations fresh = new Operations(io);
    fresh.current = TableMetadataParser.read(io, PREFIX + "metadata/v3.metadata.json");
    return new BaseTable(fresh, "independent.reopened_v2_deletes");
  }

  static void verify(Path tableRoot) throws Exception {
    verifyChecksums(tableRoot);
    Table table = reopen(new FixtureIO(tableRoot));
    JsonNode expected = JSON.readTree(tableRoot.resolve("expected.json").toFile());
    for (String name : new String[] {"historical", "current"}) {
      JsonNode oracle = expected.path(name);
      long id = oracle.path("snapshotId").asLong();
      JsonNode actual = JSON.readTree(JSON.writeValueAsString(snapshot(table, id, visibleRows(table, id))));
      if (!actual.equals(oracle)) throw new AssertionError("Persisted Java oracle differs for " + name);
    }
    System.out.println("Verified persisted fixture digests, Java plans and visible rows");
  }

  static void verifyChecksums(Path tableRoot) throws Exception {
    for (String line : Files.readAllLines(tableRoot.resolve("SHA256SUMS"))) {
      String relative = line.substring(66);
      byte[] digest = MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(tableRoot.resolve(relative)));
      StringBuilder actual = new StringBuilder();
      for (byte b : digest) actual.append(String.format("%02x", b));
      if (!line.substring(0, 64).contentEquals(actual)) throw new AssertionError("Fixture checksum differs: " + relative);
    }
  }

  static void contracts(FixtureIO io, String historicalList) throws Exception {
    PartitionSpec evolved = PartitionSpec.builderFor(SCHEMA).withSpecId(1).identity("id").build();
    String deflate = PREFIX + "contracts/mixed-status-spec1.deflate.avro";
    try (ManifestWriter<DataFile> writer = ManifestFiles.write(2, evolved, io.newOutputFile(deflate), 1003L)) {
      DataFile added = contractData(evolved, "added", 10);
      DataFile existing = contractData(evolved, "existing", 20);
      DataFile deleted = contractData(evolved, "deleted", 30);
      writer.add(added);
      writer.existing(existing, 1001, 1, 1L);
      writer.delete(deleted, 1, 1L);
    }
    String plain = PREFIX + "contracts/mixed-status-spec1.null.avro";
    transcodeNull(io, deflate, plain);
    String plainList = PREFIX + "contracts/historical-list.null.avro";
    transcodeNull(io, historicalList, plainList);
    List<Object> descriptions = new ArrayList<>();
    for (String location : new String[] {deflate, plain, plainList}) {
      boolean list = location.equals(plainList);
      try (DataFileReader<org.apache.iceberg.shaded.org.apache.avro.generic.GenericRecord> reader =
          new DataFileReader<>(io.path(location).toFile(), new GenericDatumReader<>())) {
        List<Object> records = new ArrayList<>();
        while (reader.hasNext()) {
          var row = reader.next();
          if (list) records.add(map("manifestPath", row.get("manifest_path").toString(), "partitionSpecId", row.get("partition_spec_id"),
              "sequenceNumber", row.get("sequence_number"), "minSequenceNumber", row.get("min_sequence_number")));
          else {
            var content = (org.apache.iceberg.shaded.org.apache.avro.generic.GenericRecord) row.get("data_file");
            var partition = (org.apache.iceberg.shaded.org.apache.avro.generic.GenericRecord) content.get("partition");
            records.add(map("status", row.get("status"), "snapshotId", row.get("snapshot_id"), "sequenceNumber", row.get("sequence_number"),
                "fileSequenceNumber", row.get("file_sequence_number"), "path", content.get("file_path").toString(), "partitionId", partition.get("id")));
          }
        }
        descriptions.add(map("path", location, "kind", list ? "manifest-list" : "manifest", "codec", reader.getMetaString("avro.codec"),
            "partitionSpecId", list ? null : 1, "records", records));
      }
    }
    writeJson(io.root.resolve("contracts/expected.json"), map("producer", "Apache Iceberg Java 1.6.1 and Apache Avro", "fixtures", descriptions));
  }

  static DataFile contractData(PartitionSpec spec, String name, int id) {
    // Parser-only descriptors: deliberately excluded from every table snapshot.
    return DataFiles.builder(spec).withPath(PREFIX + "contracts/not-opened-" + name + ".parquet").withFormat(FileFormat.PARQUET)
        .withPartitionPath("id=" + id).withRecordCount(1).withFileSizeInBytes(128).build();
  }

  static void transcodeNull(FixtureIO io, String source, String target) throws IOException {
    try (DataFileReader<org.apache.iceberg.shaded.org.apache.avro.generic.GenericRecord> reader =
        new DataFileReader<>(io.path(source).toFile(), new GenericDatumReader<>());
        DataFileWriter<org.apache.iceberg.shaded.org.apache.avro.generic.GenericRecord> writer = new DataFileWriter<>(new GenericDatumWriter<>())) {
      for (String key : reader.getMetaKeys()) if (!DataFileWriter.isReservedMeta(key)) writer.setMeta(key, reader.getMeta(key));
      writer.setCodec(CodecFactory.nullCodec());
      writer.create(reader.getSchema(), io.newOutputFile(target).create());
      while (reader.hasNext()) writer.append(reader.next());
    }
  }

  static GenericRecord record(Schema schema, Object... values) {
    GenericRecord row = GenericRecord.create(schema);
    for (int i = 0; i < values.length; i++) row.set(i, values[i]);
    return row;
  }

  static DataFile data(FixtureIO io, String relative, Object[][] rows) throws IOException {
    DataWriter<Record> writer = new GenericAppenderFactory(SCHEMA, SPEC).setAll(PROPERTIES).newDataWriter(
        EncryptedFiles.plainAsEncryptedOutput(io.newOutputFile(PREFIX + relative)), FileFormat.PARQUET, null);
    for (Object[] values : rows) writer.write(record(SCHEMA, values));
    writer.close();
    return writer.toDataFile();
  }

  static List<List<Object>> visibleRows(Table table, long snapshot) throws IOException {
    List<List<Object>> result = new ArrayList<>();
    try (CloseableIterable<Record> rows = IcebergGenerics.read(table).useSnapshot(snapshot).build()) {
      for (Record row : rows) result.add(Arrays.asList(row.get(0), row.get(1) == null ? null : row.get(1).toString()));
    }
    result.sort(Comparator.<List<Object>, Integer>comparing(row -> (Integer) row.get(0))
        .thenComparing(row -> row.get(1) == null ? "" : row.get(1).toString()));
    return result;
  }

  static void assertRows(List<List<Object>> actual, Object[][] expected) {
    List<List<Object>> wanted = Arrays.stream(expected).map(Arrays::asList).collect(Collectors.toList());
    if (!actual.equals(wanted)) throw new AssertionError("Java visible rows differ: " + actual + " expected " + wanted);
  }

  static Map<String, Object> snapshot(Table table, long id, List<List<Object>> rows) throws IOException {
    Snapshot snap = table.snapshot(id);
    List<Object> tasks = new ArrayList<>();
    try (CloseableIterable<FileScanTask> scan = table.newScan().useSnapshot(id).planFiles()) {
      for (FileScanTask task : scan) {
        List<Object> deletes = task.deletes().stream().sorted(Comparator.comparing(d -> d.path().toString()))
            .map(GenerateFixtures::file).collect(Collectors.toList());
        tasks.add(map("file", file(task.file()), "start", task.start(), "length", task.length(), "deletes", deletes));
      }
    }
    tasks.sort(Comparator.comparing(t -> ((Map<?, ?>)((Map<?, ?>)t).get("file")).get("path").toString()));
    List<Object> manifests = new ArrayList<>();
    for (ManifestFile m : snap.allManifests(table.io()).stream().sorted(Comparator.comparing(ManifestFile::path)).collect(Collectors.toList())) {
      Map<String, Object> description = map("path", m.path(), "length", m.length(), "partitionSpecId", m.partitionSpecId(),
          "content", m.content().id(), "sequenceNumber", m.sequenceNumber(), "minSequenceNumber", m.minSequenceNumber(),
          "snapshotId", m.snapshotId(), "addedFilesCount", m.addedFilesCount(), "existingFilesCount", m.existingFilesCount(),
          "deletedFilesCount", m.deletedFilesCount());
      // Raw nullable sequence fields complement the inherited values in Java's planned tasks.
      List<Object> entries = new ArrayList<>();
      FixtureIO fixtureIO = (FixtureIO) table.io();
      try (DataFileReader<org.apache.iceberg.shaded.org.apache.avro.generic.GenericRecord> reader = new DataFileReader<>(
          fixtureIO.path(m.path()).toFile(), new GenericDatumReader<>())) {
        description.put("codec", reader.getMetaString("avro.codec"));
        while (reader.hasNext()) {
          var entry = reader.next();
          var content = (org.apache.iceberg.shaded.org.apache.avro.generic.GenericRecord) entry.get("data_file");
          entries.add(map("status", entry.get("status"), "snapshotId", entry.get("snapshot_id"),
              "sequenceNumber", entry.get("sequence_number"), "fileSequenceNumber", entry.get("file_sequence_number"),
              "path", content.get("file_path").toString(), "content", content.get("content")));
        }
      }
      description.put("entries", entries);
      manifests.add(description);
    }
    return map("snapshotId", id, "sequenceNumber", snap.sequenceNumber(), "parentSnapshotId", snap.parentId(),
        "manifestList", snap.manifestListLocation(), "orderedRows", rows, "tasks", tasks, "manifests", manifests);
  }

  static Map<String, Object> file(ContentFile<?> f) {
    return map("path", f.path().toString(), "content", f.content().id(), "format", f.format().name(), "specId", f.specId(),
        "recordCount", f.recordCount(), "fileSizeInBytes", f.fileSizeInBytes(), "dataSequenceNumber", f.dataSequenceNumber(),
        "fileSequenceNumber", f.fileSequenceNumber(), "equalityFieldIds", f.equalityFieldIds());
  }

  static Map<String, Object> map(Object... pairs) {
    Map<String, Object> result = new LinkedHashMap<>();
    for (int i = 0; i < pairs.length; i += 2) result.put((String) pairs[i], pairs[i + 1]);
    return result;
  }

  static void writeJson(Path path, Object object) throws IOException {
    Files.createDirectories(path.getParent());
    Files.writeString(path, JSON.writerWithDefaultPrettyPrinter().writeValueAsString(object) + "\n", StandardCharsets.UTF_8);
  }

  static void writeChecksums(Path root) throws Exception {
    StringBuilder checksums = new StringBuilder();
    try (var paths = Files.walk(root)) {
      for (Path p : paths.filter(Files::isRegularFile).sorted().collect(Collectors.toList())) {
        if (p.getFileName().toString().equals("SHA256SUMS")) continue;
        byte[] digest = MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(p));
        for (byte b : digest) checksums.append(String.format("%02x", b));
        checksums.append("  ").append(root.relativize(p).toString().replace('\\', '/')).append('\n');
      }
    }
    Files.writeString(root.resolve("SHA256SUMS"), checksums.toString(), StandardCharsets.UTF_8);
  }

  static final class Operations implements TableOperations {
    final FixtureIO io;
    final String metadataDirectory;
    final long snapshotBase;
    TableMetadata current;
    int version;
    long snapshot;
    Operations(FixtureIO io) { this(io, "metadata", 1000); }
    Operations(FixtureIO io, String metadataDirectory, long snapshotBase) {
      this.io = io; this.metadataDirectory = metadataDirectory; this.snapshotBase = snapshotBase; this.snapshot = snapshotBase;
    }
    public TableMetadata current() { return current; }
    public TableMetadata refresh() { return current; }
    public FileIO io() { return io; }
    public long newSnapshotId() { return ++snapshot; }
    public String metadataFileLocation(String name) {
      String deterministic;
      if (name.startsWith("snap-")) deterministic = name.replaceFirst("(snap-[0-9]+-[0-9]+)-.*\\.avro", "$1.avro");
      else deterministic = "manifest-" + snapshot + name.substring(name.lastIndexOf("-m"));
      return PREFIX + metadataDirectory + "/" + deterministic;
    }
    public LocationProvider locationProvider() { return LocationProviders.locationsFor(PREFIX.substring(0, PREFIX.length() - 1), PROPERTIES); }
    public void commit(TableMetadata base, TableMetadata metadata) {
      if (base != current) throw new IllegalStateException("Fixture commit base changed");
      try {
        ObjectNode json = (ObjectNode) JSON.readTree(TableMetadataParser.toJson(metadata));
        json.put("last-updated-ms", EPOCH + (++version) * 1000);
        for (JsonNode s : json.path("snapshots")) ((ObjectNode)s).put("timestamp-ms", EPOCH + (s.path("snapshot-id").asLong() - snapshotBase) * 1000);
        for (JsonNode s : json.path("snapshot-log")) ((ObjectNode)s).put("timestamp-ms", EPOCH + (s.path("snapshot-id").asLong() - snapshotBase) * 1000);
        for (JsonNode s : json.path("metadata-log")) {
          String old = s.path("metadata-file").asText();
          int v = Integer.parseInt(old.substring(old.lastIndexOf("/v") + 2, old.indexOf(".metadata.json")));
          ((ObjectNode)s).put("timestamp-ms", EPOCH + v * 1000);
        }
        String location = PREFIX + metadataDirectory + "/v" + version + ".metadata.json";
        current = TableMetadataParser.fromJson(location, json);
        TableMetadataParser.write(current, io.newOutputFile(location));
      } catch (IOException e) { throw new RuntimeException(e); }
    }
  }

  /** Keeps persisted Iceberg identities stable while using ordinary local streams. */
  static final class FixtureIO implements FileIO {
    final Path root;
    FixtureIO(Path root) { this.root = root; }
    Path path(String location) {
      if (!location.startsWith(PREFIX)) throw new IllegalArgumentException("Unexpected fixture URI: " + location);
      Path resolved = root.resolve(location.substring(PREFIX.length())).normalize();
      if (!resolved.startsWith(root)) throw new IllegalArgumentException("Escaping fixture URI");
      return resolved;
    }
    public InputFile newInputFile(String location) {
      InputFile local = org.apache.iceberg.Files.localInput(path(location).toFile());
      return new InputFile() {
        public long getLength() { return local.getLength(); }
        public SeekableInputStream newStream() { return local.newStream(); }
        public String location() { return location; }
        public boolean exists() { return local.exists(); }
      };
    }
    public OutputFile newOutputFile(String location) {
      Path path = path(location);
      try { Files.createDirectories(path.getParent()); } catch (IOException e) { throw new RuntimeException(e); }
      OutputFile local = org.apache.iceberg.Files.localOutput(path.toFile());
      return new OutputFile() {
        public String location() { return location; }
        public InputFile toInputFile() { return newInputFile(location); }
        public PositionOutputStream create() { return stream(local.create()); }
        public PositionOutputStream createOrOverwrite() { return stream(local.createOrOverwrite()); }
        PositionOutputStream stream(PositionOutputStream out) {
          return new PositionOutputStream() {
            boolean closed;
            public long getPos() throws IOException { return out.getPos(); }
            public void write(int b) throws IOException { out.write(b); }
            public void write(byte[] b, int off, int len) throws IOException { out.write(b, off, len); }
            public void flush() throws IOException { out.flush(); }
            public void close() throws IOException {
              if (closed) return;
              closed = true;
              out.close();
              if (location.endsWith(".avro")) canonicalSync(path, location);
              if (location.endsWith(".parquet")) canonicalParquetFooter(path);
            }
          };
        }
      };
    }
    public void deleteFile(String location) {
      try { Files.deleteIfExists(path(location)); } catch (IOException e) { throw new RuntimeException(e); }
    }
  }

  /** parquet-mr emits an unordered encoding set; pin its footer order, preserving data pages. */
  static void canonicalParquetFooter(Path path) throws IOException {
    byte[] bytes = Files.readAllBytes(path);
    int end = bytes.length - 8;
    int length = (bytes[end] & 255) | ((bytes[end + 1] & 255) << 8) |
        ((bytes[end + 2] & 255) << 16) | ((bytes[end + 3] & 255) << 24);
    int start = end - length;
    var footer = org.apache.iceberg.shaded.org.apache.parquet.format.Util.readFileMetaData(new ByteArrayInputStream(bytes, start, length));
    for (var group : footer.getRow_groups()) for (var column : group.getColumns()) {
      var metadata = column.getMeta_data();
      metadata.getEncodings().sort(Comparator.comparingInt(encoding -> encoding.getValue()));
      if (metadata.getEncoding_stats() != null)
        metadata.getEncoding_stats().sort(Comparator.comparingInt((org.apache.iceberg.shaded.org.apache.parquet.format.PageEncodingStats stat) -> stat.getPage_type().getValue())
            .thenComparingInt(stat -> stat.getEncoding().getValue()));
    }
    ByteArrayOutputStream encoded = new ByteArrayOutputStream();
    org.apache.iceberg.shaded.org.apache.parquet.format.Util.writeFileMetaData(footer, encoded);
    byte[] stable = encoded.toByteArray();
    if (stable.length != length) throw new IOException("Canonical Parquet footer unexpectedly changed length");
    System.arraycopy(stable, 0, bytes, start, length);
    Files.write(path, bytes);
  }

  /** Avro's random sync bytes are framing only. Replace them without re-encoding records. */
  static void canonicalSync(Path path, String location) throws IOException {
    try {
      byte[] bytes = Files.readAllBytes(path);
      if (bytes.length < 4 || bytes[0] != 'O' || bytes[1] != 'b' || bytes[2] != 'j' || bytes[3] != 1) throw new IOException("Not Avro OCF");
      int[] cursor = {4};
      for (long count = avroLong(bytes, cursor); count != 0; count = avroLong(bytes, cursor)) {
        if (count < 0) { count = -count; avroLong(bytes, cursor); }
        for (long i = 0; i < count; i++) {
          long keyLength = avroLong(bytes, cursor); cursor[0] += Math.toIntExact(keyLength);
          long valueLength = avroLong(bytes, cursor); cursor[0] += Math.toIntExact(valueLength);
        }
      }
      byte[] original = Arrays.copyOfRange(bytes, cursor[0], cursor[0] + 16);
      byte[] fixed = Arrays.copyOf(MessageDigest.getInstance("SHA-256").digest(location.getBytes(StandardCharsets.UTF_8)), 16);
      System.arraycopy(fixed, 0, bytes, cursor[0], 16); cursor[0] += 16;
      while (cursor[0] < bytes.length) {
        avroLong(bytes, cursor);
        long blockSize = avroLong(bytes, cursor); cursor[0] += Math.toIntExact(blockSize);
        if (!Arrays.equals(original, Arrays.copyOfRange(bytes, cursor[0], cursor[0] + 16))) throw new IOException("Invalid Avro sync");
        System.arraycopy(fixed, 0, bytes, cursor[0], 16); cursor[0] += 16;
      }
      if (cursor[0] != bytes.length) throw new IOException("Invalid Avro framing length");
      Files.write(path, bytes);
    } catch (java.security.NoSuchAlgorithmException e) { throw new AssertionError(e); }
  }

  static long avroLong(byte[] bytes, int[] cursor) throws IOException {
    long value = 0;
    for (int shift = 0; shift < 64; shift += 7) {
      if (cursor[0] >= bytes.length) throw new IOException("Truncated Avro framing");
      int b = bytes[cursor[0]++] & 255;
      value |= (long)(b & 127) << shift;
      if ((b & 128) == 0) return (value >>> 1) ^ -(value & 1);
    }
    throw new IOException("Invalid Avro long");
  }
}
