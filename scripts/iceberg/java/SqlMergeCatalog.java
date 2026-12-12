// Disposable transport only: Apache Iceberg validates and commits every REST update.
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.rest.CatalogHandlers;
import org.apache.iceberg.rest.requests.UpdateTableRequestParser;
import org.apache.iceberg.rest.responses.LoadTableResponseParser;
import org.apache.iceberg.types.Types;

public final class SqlMergeCatalog {
    private static final TableIdentifier ID = TableIdentifier.of("lab", "orders");
    private static final String WAREHOUSE = "s3://qengine-lab/warehouse";
    private static final String TABLE = "/v1/namespaces/lab/tables/orders";
    private final AtomicInteger posts = new AtomicInteger();
    private final AtomicInteger loads = new AtomicInteger();
    private final AtomicInteger conflicts = new AtomicInteger();
    private final AtomicInteger dropped = new AtomicInteger();
    private final AtomicInteger maxRequestBytes = new AtomicInteger();
    private final AtomicBoolean loseAck = new AtomicBoolean();
    private final AtomicBoolean raceSchema = new AtomicBoolean();

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }

    private static void reply(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    // Only the disposable crash drill creates these files. Never block a production client.
    private static boolean interrupt(String phase) throws IOException {
        Path gate = Path.of(phase);
        if (!Files.exists(gate)) return false;
        Files.writeString(Path.of("paused"), phase);
        long until = System.nanoTime() + 30_000_000_000L;
        while (Files.exists(gate)) {
            require(System.nanoTime() < until, "Controller did not release the publication gate");
            try { Thread.sleep(5); }
            catch (InterruptedException e) { throw new IOException(e); }
        }
        Files.delete(Path.of("paused"));
        return true;
    }

    private void serve(JdbcCatalog catalog, HttpExchange exchange) throws IOException {
        try (exchange) {
            String path = exchange.getRequestURI().getPath();
            String method = exchange.getRequestMethod();
            if (method.equals("GET") && path.equals("/v1/config")) {
                reply(exchange, 200, """
                    {"defaults":{},"overrides":{},"endpoints":[
                     "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                     "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}"]}
                    """);
            } else if (method.equals("GET") && path.equals(TABLE)) {
                loads.incrementAndGet();
                reply(exchange, 200, LoadTableResponseParser.toJson(CatalogHandlers.loadTable(catalog, ID)));
            } else if (method.equals("POST") && path.equals(TABLE)) {
                posts.incrementAndGet();
                byte[] bytes = exchange.getRequestBody().readNBytes(65_537);
                require(bytes.length <= 65_536, "Oversized fixture REST commit");
                maxRequestBytes.accumulateAndGet(bytes.length, Math::max);
                var request = UpdateTableRequestParser.fromJson(new String(bytes, StandardCharsets.UTF_8));
                Files.writeString(Path.of("requests.jsonl"), UpdateTableRequestParser.toJson(request) + "\n",
                    java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND);
                if (raceSchema.getAndSet(false)) {
                    // Independent real Java catalog writer wins after the native client staged its commit.
                    catalog.loadTable(ID).updateSchema().updateColumnDoc("item", "Concurrent Java qualification writer").commit();
                }
                try {
                    if (interrupt("before-commit")) return;
                    var response = CatalogHandlers.updateTable(catalog, ID, request);
                    if (interrupt("after-commit")) return;
                    if (loseAck.getAndSet(false)) {
                        dropped.incrementAndGet(); // The JDBC pointer and S3 metadata are already durable.
                    } else {
                        reply(exchange, 200, LoadTableResponseParser.toJson(response));
                    }
                } catch (CommitFailedException conflict) {
                    conflicts.incrementAndGet();
                    reply(exchange, 409, """
                        {"error":{"type":"CommitFailedException","code":409,"message":"Java precondition rejected"}}
                        """);
                }
            } else if (method.equals("POST") && path.equals("/fixture/expire") && Files.exists(Path.of("crash-drill"))) {
                Table table = catalog.loadTable(ID);
                verify(table);
                long id = Long.parseLong(Files.readString(Path.of("expire-id")).trim());
                require(table.currentSnapshot().snapshotId() != id, "Cannot expire the current snapshot");
                table.expireSnapshots().expireSnapshotId(id).cleanExpiredFiles(false).commit();
                table.refresh();
                require(table.snapshot(id) == null, "Proof was not expired");
                Files.writeString(Path.of("expired"), Long.toString(id));
                reply(exchange, 200, "{}");
            } else if (method.equals("POST") && path.equals("/fixture/lose-ack")) {
                loseAck.set(true);
                reply(exchange, 200, "{}");
            } else if (method.equals("POST") && path.equals("/fixture/race-schema")) {
                raceSchema.set(true);
                reply(exchange, 200, "{}");
            } else if (method.equals("GET") && path.equals("/fixture/state")) {
                reply(exchange, 200, "{\"posts\":" + posts.get() + ",\"loads\":" + loads.get()
                    + ",\"conflicts\":" + conflicts.get() + ",\"dropped\":" + dropped.get()
                    + ",\"max_request_bytes\":" + maxRequestBytes.get() + "}");
            } else {
                reply(exchange, 404, "{}");
            }
        }
    }

    private static JdbcCatalog open(String endpoint) {
        JdbcCatalog catalog = new JdbcCatalog();
        catalog.initialize("qualification", Map.of(
            "uri", "jdbc:sqlite:catalog.db", "jdbc.schema-version", "V1", "warehouse", WAREHOUSE,
            "io-impl", "org.apache.iceberg.aws.s3.S3FileIO", "s3.endpoint", endpoint,
            "s3.path-style-access", "true", "s3.access-key-id", "test", "s3.secret-access-key", "test",
            "client.region", "us-east-1"));
        return catalog;
    }

    private static Set<String> files(Table table, long snapshotId) throws IOException {
        Set<String> result = new HashSet<>();
        try (var tasks = table.newScan().useSnapshot(snapshotId).planFiles()) {
            for (var task : tasks) {
                require(task.deletes().isEmpty(), "SQL MERGE emitted delete files");
                var file = task.file();
                result.add(file.path() + ":" + file.dataSequenceNumber() + ":" + file.fileSequenceNumber());
            }
        }
        return result;
    }

    private static void verify(Table table) throws IOException {
        List<String> expectations = Files.readAllLines(Path.of("expectations.tsv"));
        int count = 0;
        for (var ignored : table.snapshots()) {
            count++;
        }
        long expired = Files.exists(Path.of("expired")) ? Long.parseLong(Files.readString(Path.of("expired"))) : -1;
        require(count == expectations.size() - (expired == -1 ? 0 : 1), "Unexpected retained snapshot count");
        Long parent = null;
        long sequence = 0;
        Set<String> previousFiles = null;
        for (String line : expectations) {
            String[] fields = line.split("\t", -1);
            long snapshotId = Long.parseLong(fields[0]);
            var snapshot = table.snapshot(snapshotId);
            if (snapshotId == expired) {
                require(snapshot == null, "Expired snapshot reappeared");
                parent = snapshotId;
                sequence++;
                continue;
            }
            require(snapshot != null && java.util.Objects.equals(parent, snapshot.parentId()), "Broken snapshot lineage");
            require(snapshot.sequenceNumber() == ++sequence, "Broken sequence numbering");
            require(snapshot.operation().equals(fields[1]), "Wrong snapshot operation");
            if (fields[4].equals("seed")) {
                require(Files.exists(SelectiveMerge.CONFIG) && previousFiles == null, "Invalid fixture seed");
            } else {
                require(fields[2].equals(snapshot.summary().get("qengine.commit-id")), "Lost operation receipt identity");
                require(snapshot.summary().getOrDefault("qengine.input-sha256", "").matches("[a-f0-9]{64}"),
                    "Missing durable input fingerprint");
            }
            List<String> actual = new ArrayList<>();
            try (var rows = IcebergGenerics.read(table).useSnapshot(snapshotId).build()) {
                for (var row : rows) {
                    actual.add(row.getField("id") + "=" + row.getField("item"));
                }
            }
            Collections.sort(actual);
            require(actual.equals(List.of(fields[3].split("\\|", -1))), "Wrong historical rows: " + actual);
            Set<String> currentFiles = files(table, snapshotId);
            if (fields[4].equals("noop")) {
                require(currentFiles.equals(previousFiles), "No-op changed data files");
                require(snapshot.addedDataFiles(table.io()).iterator().hasNext() == false, "No-op added data files");
                require(snapshot.removedDataFiles(table.io()).iterator().hasNext() == false, "No-op removed data files");
            }
            previousFiles = currentFiles;
            parent = snapshotId;
        }
        require(table.currentSnapshot().snapshotId() == parent, "Wrong current snapshot");
        boolean moves = Files.exists(SelectiveMerge.CONFIG) && Files.readString(SelectiveMerge.CONFIG).startsWith("moves ");
        require(table.sortOrder().isUnsorted() && table.specs().size() == 1, "Unexpected table layout");
        if (moves) {
            var fields = table.spec().fields();
            require(fields.size() == 1 && fields.get(0).sourceId() == 2 && fields.get(0).transform().isIdentity(),
                "Unexpected partition spec");
        } else {
            require(table.spec().isUnpartitioned(), "Unexpected partition fields");
        }
    }

    private void run(String endpoint) throws Exception {
        require(endpoint.matches("http://127\\.0\\.0\\.1:[0-9]+") && !Files.exists(Path.of("catalog.db")),
            "Expected isolated loopback S3 and a fresh working directory");
        try (var catalog = open(endpoint)) {
            catalog.createNamespace(Namespace.of("lab"));
            Schema schema = new Schema(Types.NestedField.optional(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "item", Types.StringType.get()));
            var builder = catalog.buildTable(ID, schema).withLocation(WAREHOUSE + "/lab/orders")
                .withProperty("format-version", "2");
            boolean matrix = Files.exists(SelectiveMerge.CONFIG);
            if (matrix && Files.readString(SelectiveMerge.CONFIG).startsWith("moves ")) {
                builder.withPartitionSpec(org.apache.iceberg.PartitionSpec.builderFor(schema).identity("item").build());
            }
            Table table = builder.create();
            if (matrix) SelectiveMerge.seed(table);
            HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/", exchange -> serve(catalog, exchange));
            server.start();
            try {
                Files.writeString(Path.of("startup"), server.getAddress().getPort() + " " + table.uuid());
                Files.move(Path.of("startup"), Path.of("ready"));
                require(System.in.read() == 'V', "Controller did not request independent verification");
            } finally {
                server.stop(0);
            }
        }
        try (var fresh = open(endpoint)) {
            Table table = fresh.loadTable(ID);
            verify(table);
            if (Files.exists(SelectiveMerge.CONFIG)) {
                SelectiveMerge.verify(table);
            } else if (Files.exists(Path.of("crash-drill"))) {
                require(posts.get() == 4 && conflicts.get() == 0 && dropped.get() == 0 && Files.exists(Path.of("expired")),
                    "Unexpected crash drill outcome");
            } else {
                require(posts.get() == 6 && conflicts.get() == 1 && dropped.get() == 1, "Unexpected request side effects");
            }
            Files.writeString(Path.of("verified"), table.uuid() + " " + table.currentSnapshot().snapshotId());
        }
    }

    public static void main(String[] args) throws Exception {
        new SqlMergeCatalog().run(args[0]);
    }
}
