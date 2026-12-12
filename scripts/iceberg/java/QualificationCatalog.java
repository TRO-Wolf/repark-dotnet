// Test-only transport. Apache Iceberg parses, validates, persists and reloads all table changes.
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.rest.CatalogHandlers;
import org.apache.iceberg.rest.requests.UpdateTableRequestParser;
import org.apache.iceberg.rest.responses.LoadTableResponseParser;
import org.apache.iceberg.types.Types;

public final class QualificationCatalog {
    private static final TableIdentifier ID = TableIdentifier.of("lab", "orders");
    private static final String WAREHOUSE = "s3://qengine-lab/warehouse";
    private static final String TABLE = "/v1/namespaces/lab/tables/orders";
    private final AtomicInteger posts = new AtomicInteger();

    private static void reply(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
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
                reply(exchange, 200, LoadTableResponseParser.toJson(CatalogHandlers.loadTable(catalog, ID)));
            } else if (method.equals("POST") && path.equals(TABLE)) {
                int attempt = posts.incrementAndGet();
                String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                var request = UpdateTableRequestParser.fromJson(body);
                var response = CatalogHandlers.updateTable(catalog, ID, request);
                // Lose the first acknowledgement only after the JDBC commit has returned.
                if (attempt != 1) {
                    reply(exchange, 200, LoadTableResponseParser.toJson(response));
                }
            } else {
                reply(exchange, 404, "{}");
            }
        } catch (RuntimeException failure) {
            failure.printStackTrace(System.err);
            throw failure;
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

    private static void checkRows(Table table, long snapshotId, List<String> expected) throws IOException {
        List<String> actual = new ArrayList<>();
        try (var rows = IcebergGenerics.read(table).useSnapshot(snapshotId).build()) {
            for (var row : rows) {
                actual.add(row.getField("id") + "=" + row.getField("item"));
            }
        }
        Collections.sort(actual);
        if (!expected.equals(actual)) {
            throw new IllegalStateException("Snapshot " + snapshotId + " contained " + actual);
        }
    }

    private void run(String endpoint) throws Exception {
        if (!endpoint.matches("http://127\\.0\\.0\\.1:[0-9]+") || Files.exists(Path.of("catalog.db"))) {
            throw new IllegalArgumentException("Expected isolated loopback S3 and a fresh working directory");
        }
        try (var catalog = open(endpoint)) {
            catalog.createNamespace(Namespace.of("lab"));
            Schema schema = new Schema(Types.NestedField.optional(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "item", Types.StringType.get()));
            Table table = catalog.buildTable(ID, schema).withLocation(WAREHOUSE + "/lab/orders")
                .withProperty("format-version", "2").create();
            HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/", exchange -> serve(catalog, exchange));
            server.start();
            try {
                Files.writeString(Path.of("startup"), server.getAddress().getPort() + " " + table.uuid());
                Files.move(Path.of("startup"), Path.of("ready"));
                if (System.in.read() != 'V') {
                    return;
                }
            } finally {
                server.stop(0);
            }
        }
        try (var fresh = open(endpoint)) {
            Table table = fresh.loadTable(ID);
            var last = table.currentSnapshot();
            var first = table.snapshot(last.parentId());
            int count = 0;
            for (var ignored : table.snapshots()) {
                count++;
            }
            if (count != 2 || posts.get() != 2 || first.parentId() != null
                    || !first.operation().equals("append") || !last.operation().equals("overwrite")) {
                throw new IllegalStateException("Unexpected catalog history or duplicate publication");
            }
            checkRows(table, first.snapshotId(), List.of("1=café", "1=café", "2=null"));
            checkRows(table, last.snapshotId(), List.of("3=東京"));
            Files.writeString(Path.of("verified"), table.uuid() + " " + first.snapshotId() + " " + last.snapshotId());
        }
    }

    public static void main(String[] args) throws Exception {
        new QualificationCatalog().run(args[0]);
    }
}
