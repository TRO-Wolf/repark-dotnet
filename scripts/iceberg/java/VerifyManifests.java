/*
 * Independent native-writer read-back with the pinned Iceberg 1.6.1 runtime.
 *
 * Generate inputs:
 * QENGINE_ICEBERG_MANIFEST_INTEROP_DIR=/tmp/native-manifests .tools/dotnet/dotnet test \
 *   tests/QEngine.Iceberg.Tests/QEngine.Iceberg.Tests.csproj --filter FullyQualifiedName~ManifestWriterTests
 *
 * Compile using the checksum-pinned dependencies downloaded by generate.sh:
 * cp=$(find "$HOME/.cache/qengine-iceberg-fixtures" -maxdepth 1 -name '*.jar' -printf '%p:' | sed 's/:$//')
 * javac -J-Xmx192m --release 11 -cp "$cp" -d /tmp/native-manifest-verify VerifyManifests.java
 * java -Xmx384m -XX:MaxDirectMemorySize=128m -XX:ActiveProcessorCount=2 \
 *   -cp "/tmp/native-manifest-verify:$cp" org.apache.iceberg.VerifyManifests \
 *   /tmp/native-manifests/java-rewrite-deflate-list.avro /tmp/native-manifests/java-rewrite-deflate-expected.json
 *
 * The package grants access to Iceberg's package-private entry/list readers, so status
 * and resolved inheritance are checked through Iceberg itself rather than a custom oracle.
 */
package org.apache.iceberg;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.shaded.com.fasterxml.jackson.databind.JsonNode;
import org.apache.iceberg.shaded.com.fasterxml.jackson.databind.ObjectMapper;

public final class VerifyManifests {
  public static void main(String[] args) throws Exception {
    if (args.length != 2) throw new IllegalArgumentException("Expected manifest-list.avro and expected.json");
    JsonNode expected = new ObjectMapper().readTree(Files.readString(Path.of(args[1])));
    List<ManifestFile> manifests = ManifestLists.read(org.apache.iceberg.Files.localInput(new File(args[0])));
    require(manifests.size() == expected.size(), "manifest count");
    int entries = 0;
    try (FileIO io = new LocalIO()) {
      for (int i = 0; i < manifests.size(); ++i) {
        ManifestFile manifest = manifests.get(i);
        JsonNode oracle = expected.get(i);
        equal(manifest.path(), oracle.path("path").asText(), "manifest path");
        equal(manifest.length(), oracle.path("length").asLong(), "manifest length");
        equal(manifest.partitionSpecId(), oracle.path("specId").asInt(), "writer spec ID");
        equal(manifest.content().id(), oracle.path("content").asInt(), "manifest content");
        equal(manifest.snapshotId(), oracle.path("snapshotId").asLong(), "manifest snapshot");
        equal(manifest.sequenceNumber(), oracle.path("sequence").asLong(), "manifest sequence");
        equal(manifest.minSequenceNumber(), oracle.path("minSequence").asLong(), "minimum live data sequence");
        try (ManifestReader<?> reader = manifest.content() == ManifestContent.DATA
            ? ManifestFiles.read(manifest, io) : ManifestFiles.readDeleteManifest(manifest, io, null)) {
          Iterator<JsonNode> expectedEntries = oracle.path("entries").elements();
          int added = 0, existing = 0, deleted = 0;
          long addedRows = 0, existingRows = 0, deletedRows = 0;
          for (ManifestEntry<?> entry : reader.entries()) {
            require(expectedEntries.hasNext(), "unexpected entry");
            JsonNode fileOracle = expectedEntries.next();
            ContentFile<?> file = entry.file();
            equal(entry.status().id(), fileOracle.path("status").asInt(), "entry status");
            equal(entry.snapshotId(), fileOracle.path("snapshotId").asLong(), "inherited snapshot");
            equal(entry.dataSequenceNumber(), fileOracle.path("sequence").asLong(), "inherited data sequence");
            equal(entry.fileSequenceNumber(), fileOracle.path("fileSequence").asLong(), "inherited file sequence");
            equal(file.path().toString(), fileOracle.path("path").asText(), "file path");
            equal(file.content().id(), fileOracle.path("content").asInt(), "file content");
            equal(file.recordCount(), fileOracle.path("records").asLong(), "record count");
            equal(file.fileSizeInBytes(), fileOracle.path("size").asLong(), "file size");
            equal(file.partition().size(), fileOracle.path("partitionCount").asInt(), "typed partition field count");
            if (fileOracle.path("equalityIds").isNull()) require(file.equalityFieldIds() == null, "unexpected equality IDs");
            else {
              require(file.equalityFieldIds().size() == fileOracle.path("equalityIds").size(), "equality ID count");
              for (int j = 0; j < file.equalityFieldIds().size(); ++j)
                equal(file.equalityFieldIds().get(j), fileOracle.path("equalityIds").get(j).asInt(), "equality ID");
            }
            checkCounts(file.valueCounts(), fileOracle.path("valueCounts"));
            checkBounds(file.lowerBounds(), fileOracle.path("lowerBounds"));
            switch (entry.status()) {
              case ADDED: ++added; addedRows += file.recordCount(); break;
              case EXISTING: ++existing; existingRows += file.recordCount(); break;
              case DELETED: ++deleted; deletedRows += file.recordCount(); break;
              default: throw new AssertionError("Unexpected status");
            }
            ++entries;
          }
          require(!expectedEntries.hasNext(), "missing entries");
          equal(manifest.addedFilesCount(), added, "added count");
          equal(manifest.existingFilesCount(), existing, "existing count");
          equal(manifest.deletedFilesCount(), deleted, "deleted count");
          equal(manifest.addedRowsCount(), addedRows, "added rows");
          equal(manifest.existingRowsCount(), existingRows, "existing rows");
          equal(manifest.deletedRowsCount(), deletedRows, "deleted rows");
        }
      }
    }
    System.out.println("Verified " + manifests.size() + " native manifests and " + entries + " entries with Apache Iceberg Java 1.6.1: " + args[0]);
  }

  static void checkCounts(Map<Integer, Long> actual, JsonNode expected) {
    if (expected.isNull()) { require(actual == null, "unexpected value counts"); return; }
    equal(actual.size(), expected.size(), "value-count field count");
    expected.fields().forEachRemaining(field -> equal(actual.get(Integer.valueOf(field.getKey())), field.getValue().asLong(), "value-count metric"));
  }

  static void checkBounds(Map<Integer, ByteBuffer> actual, JsonNode expected) {
    if (expected.isNull()) { require(actual == null, "unexpected lower bounds"); return; }
    equal(actual.size(), expected.size(), "bound field count");
    expected.fields().forEachRemaining(field -> {
      ByteBuffer bound = actual.get(Integer.valueOf(field.getKey())).duplicate();
      byte[] bytes = new byte[bound.remaining()]; bound.get(bytes);
      equal(Base64.getEncoder().encodeToString(bytes), field.getValue().asText(), "lower bound bytes");
    });
  }

  static void equal(Object actual, Object expected, String label) {
    if (!Objects.equals(actual, expected)) throw new AssertionError(label + ": expected=" + expected + ", actual=" + actual);
  }
  static void require(boolean condition, String label) { if (!condition) throw new AssertionError(label); }

  static final class LocalIO implements FileIO {
    public InputFile newInputFile(String location) { return org.apache.iceberg.Files.localInput(new File(location)); }
    public OutputFile newOutputFile(String location) { throw new UnsupportedOperationException("Read-only verifier"); }
    public void deleteFile(String location) { throw new UnsupportedOperationException("Read-only verifier"); }
  }
}
