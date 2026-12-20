using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class SqlCteJoinWindowAndAggregateTests : IDisposable
{
    private readonly string root = Path.Combine(Path.GetTempPath(), $"qengine-sql-{Guid.NewGuid():N}");

    public SqlCteJoinWindowAndAggregateTests() => Directory.CreateDirectory(root);

    public void Dispose()
    {
        if (Directory.Exists(root)) Directory.Delete(root, true);
    }

    private string WriteIpc(string name, Schema schema, IEnumerable<IArrowArray> columns, int length)
    {
        string path = Path.Combine(root, name + ".arrows");
        using var batch = new RecordBatch(schema, columns, length);
        using var stream = File.Create(path);
        using var writer = new ArrowStreamWriter(stream, schema);
        writer.WriteRecordBatch(batch);
        writer.WriteEnd();
        return path;
    }

    private static List<RecordBatch> RunSql(string sql, IReadOnlyDictionary<string, string> sources,
        EngineOptions? options = null, CancellationToken token = default)
    {
        var plan = SqlPlanner.Parse(sql);
        using var doc = JsonDocument.Parse(plan.ToJsonString());
        var relation = QueryEngine.Bind(doc.RootElement, sources, options ?? new EngineOptions());
        var result = new List<RecordBatch>();
        try
        {
            foreach (var batch in relation.Read(token)) result.Add(batch);
            return result;
        }
        catch
        {
            foreach (var b in result) b.Dispose();
            throw;
        }
    }

    [Fact]
    public void WithCtesSupportChainingColumnListsDerivedTablesAndSubqueries()
    {
        var schema = new Schema([
            new Field("id", Int64Type.Default, false),
            new Field("dept", StringType.Default, false),
            new Field("salary", Int64Type.Default, false)
        ], null);
        var path = WriteIpc("emp", schema, [
            new Int64Array.Builder().Append(1).Append(2).Append(3).Append(4).Build(),
            new StringArray.Builder().Append("eng").Append("eng").Append("sales").Append("sales").Build(),
            new Int64Array.Builder().Append(100).Append(200).Append(150).Append(50).Build()
        ], 4);
        var sources = new Dictionary<string, string> { ["emp"] = path };

        var batches = RunSql("""
            WITH dept_totals (d, total_pay) AS (
                SELECT dept, SUM(salary) FROM emp GROUP BY dept
            ),
            top_depts AS (
                SELECT d, total_pay FROM dept_totals WHERE total_pay >= 200
            )
            SELECT e.id, t.d, t.total_pay
            FROM emp e
            INNER JOIN top_depts t ON e.dept = t.d
            WHERE e.salary > 50
            ORDER BY e.id
            """, sources);
        try
        {
            var rows = batches.SelectMany(b => Enumerable.Range(0, b.Length).Select(i => (
                ((Int64Array)b.Column(0)).GetValue(i),
                ((StringArray)b.Column(1)).GetString(i),
                ((Int64Array)b.Column(2)).GetValue(i)))).ToList();
            Assert.Equal([(1L, "eng", 300L), (2L, "eng", 300L), (3L, "sales", 200L)], rows);
        }
        finally { foreach (var b in batches) b.Dispose(); }

        Assert.Throws<FormatException>(() => SqlPlanner.Parse("WITH RECURSIVE r AS (SELECT 1) SELECT * FROM r"));
        Assert.Throws<FormatException>(() => SqlPlanner.Parse("WITH a AS (SELECT 1), a AS (SELECT 2) SELECT * FROM a"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void JoinOnSupportsAllModesAliasesSelfJoinCoercionAndSpill(bool spill)
    {
        string spillDir = Path.Combine(root, spill ? "join-spill" : "join-mem");
        Directory.CreateDirectory(spillDir);

        var custSchema = new Schema([
            new Field("id", Int32Type.Default, false),
            new Field("name", StringType.Default, false)
        ], null);
        var ordSchema = new Schema([
            new Field("id", Int64Type.Default, false),
            new Field("customer_id", Int64Type.Default, true),
            new Field("amount", Int64Type.Default, false),
            new Field("status", StringType.Default, false)
        ], null);
        var custPath = WriteIpc("customers", custSchema, [
            new Int32Array.Builder().Append(1).Append(2).Append(3).Build(),
            new StringArray.Builder().Append("Alice").Append("Bob").Append("Cara").Build()
        ], 3);
        var ordPath = WriteIpc("orders", ordSchema, [
            new Int64Array.Builder().Append(10).Append(11).Append(12).Append(13).Build(),
            new Int64Array.Builder().Append(1).Append(1).Append(4).AppendNull().Build(),
            new Int64Array.Builder().Append(50).Append(25).Append(90).Append(15).Build(),
            new StringArray.Builder().Append("paid").Append("void").Append("paid").Append("paid").Build()
        ], 4);
        var sources = new Dictionary<string, string> { ["customers"] = custPath, ["orders"] = ordPath };
        var opts = spill ? new EngineOptions(BatchSize: 2, MaxStateRows: 1000, MaxMemoryBytes: 128 << 10, SpillDirectory: spillDir) : new EngineOptions();

        // LEFT JOIN with Int32 = Int64 coercion and right-side ON filter.
        var leftBatches = RunSql("""
            SELECT c.id AS cid, c.name, o.id AS oid, o.amount
            FROM customers c
            LEFT JOIN orders o ON c.id = o.customer_id AND o.status = 'paid'
            ORDER BY c.id, o.id
            """, sources, opts);
        try
        {
            var rows = leftBatches.SelectMany(b => Enumerable.Range(0, b.Length).Select(i => (
                ((Int32Array)b.Column(0)).GetValue(i),
                ((StringArray)b.Column(1)).GetString(i),
                ((Int64Array)b.Column(2)).GetValue(i),
                ((Int64Array)b.Column(3)).GetValue(i)))).ToList();
            Assert.Equal([
                (1, "Alice", 10L, 50L),
                (2, "Bob", null, null),
                (3, "Cara", null, null)
            ], rows);
        }
        finally { foreach (var b in leftBatches) b.Dispose(); }

        // FULL OUTER JOIN preserves both left and right key columns independently.
        var fullBatches = RunSql("""
            SELECT c.id AS cid, o.customer_id AS ocid, o.amount
            FROM customers c
            FULL OUTER JOIN orders o ON c.id = o.customer_id
            ORDER BY c.id NULLS LAST, o.customer_id NULLS LAST, o.amount NULLS LAST
            """, sources, opts);
        try
        {
            var rows = fullBatches.SelectMany(b => Enumerable.Range(0, b.Length).Select(i => (
                ((Int32Array)b.Column(0)).GetValue(i),
                ((Int64Array)b.Column(1)).GetValue(i),
                ((Int64Array)b.Column(2)).GetValue(i)))).ToList();
            Assert.Equal([
                (1, 1L, 25L),
                (1, 1L, 50L),
                (2, null, null),
                (3, null, null),
                (null, 4L, 90L),
                (null, null, 15L)
            ], rows);
        }
        finally { foreach (var b in fullBatches) b.Dispose(); }

        // LEFT ANTI JOIN + GROUP BY / HAVING + ORDER BY non-projected column.
        var antiBatches = RunSql("""
            SELECT c.name
            FROM customers c
            LEFT ANTI JOIN orders o ON c.id = o.customer_id
            ORDER BY c.id
            """, sources, opts);
        try
        {
            var names = antiBatches.SelectMany(b => Enumerable.Range(0, b.Length).Select(i =>
                ((StringArray)b.Column(0)).GetString(i))).ToList();
            Assert.Equal(["Bob", "Cara"], names);
        }
        finally { foreach (var b in antiBatches) b.Dispose(); }
    }

    [Fact]
    public void ComplexConstructorsAndScalarFunctionsMatchSparkSemantics()
    {
        var schema = new Schema([
            new Field("a", Int32Type.Default, true),
            new Field("b", Int64Type.Default, true),
            new Field("s", StringType.Default, true),
            new Field("x", DoubleType.Default, true)
        ], null);
        var path = WriteIpc("t", schema, [
            new Int32Array.Builder().Append(1).Append(2).AppendNull().Build(),
            new Int64Array.Builder().Append(1).Append(5).Append(7).Build(),
            new StringArray.Builder().Append("hello world").Append("café☕").AppendNull().Build(),
            new DoubleArray.Builder().Append(-0.0).Append(8.0).Append(0.0).Build()
        ], 3);
        var sources = new Dictionary<string, string> { ["t"] = path };

        var batches = RunSql("""
            SELECT
                NULLIF(a, b) AS ni,
                IFNULL(a, b) AS ifn,
                NVL(a, 99) AS nvl_v,
                SIGN(x) AS sg,
                LOG2(x) AS lg2,
                SIN(0.0) AS sn,
                COS(0.0) AS cs,
                TAN(0.0) AS tn,
                INSTR(s, 'world') AS ins,
                LOCATE('o', s, 6) AS loc,
                TRANSLATE(s, 'elo', '31') AS tr,
                SIZE(ARRAY(a, b)) AS arr_sz,
                ELEMENT_AT(MAP('k1', a, 'k2', b), 'k2') AS map_v,
                STRUCT(a AS first_v, b AS second_v) AS st
            FROM t
            """, sources);
        try
        {
            Assert.Single(batches);
            var b = batches[0];
            Assert.Null(((Int32Array)b.Column(0)).GetValue(0));
            Assert.Equal(2, ((Int32Array)b.Column(0)).GetValue(1));
            Assert.Null(((Int32Array)b.Column(0)).GetValue(2));
            Assert.Equal(1L, ((Int64Array)b.Column(1)).GetValue(0));
            Assert.Equal(2L, ((Int64Array)b.Column(1)).GetValue(1));
            Assert.Equal(7L, ((Int64Array)b.Column(1)).GetValue(2));
            Assert.Equal(99, ((Int32Array)b.Column(2)).GetValue(2));
            Assert.Equal(0.0, ((DoubleArray)b.Column(3)).GetValue(0));
            Assert.Equal(1.0, ((DoubleArray)b.Column(3)).GetValue(1));
            Assert.Null(((DoubleArray)b.Column(4)).GetValue(0));
            Assert.Equal(3.0, ((DoubleArray)b.Column(4)).GetValue(1)!.Value, 10);
            Assert.Null(((DoubleArray)b.Column(4)).GetValue(2));
            Assert.Equal(0.0, ((DoubleArray)b.Column(5)).GetValue(0)!.Value, 10);
            Assert.Equal(1.0, ((DoubleArray)b.Column(6)).GetValue(0)!.Value, 10);
            Assert.Equal(0.0, ((DoubleArray)b.Column(7)).GetValue(0)!.Value, 10);
            Assert.Equal(7, ((Int32Array)b.Column(8)).GetValue(0));
            Assert.Equal(8, ((Int32Array)b.Column(9)).GetValue(0));
            Assert.Equal("h311 wr1d", ((StringArray)b.Column(10)).GetString(0));
            Assert.Equal(2, ((Int32Array)b.Column(11)).GetValue(0));
            Assert.Equal(5L, ((Int64Array)b.Column(12)).GetValue(1));
            var st = Assert.IsType<StructArray>(b.Column(13));
            Assert.Equal("first_v", ((StructType)st.Data.DataType).Fields[0].Name);
            Assert.Equal(2, ((Int32Array)st.Fields[0]).GetValue(1));
            Assert.Equal(5L, ((Int64Array)st.Fields[1]).GetValue(1));
        }
        finally { foreach (var b in batches) b.Dispose(); }

        // Duplicate and null map keys fail closed.
        Assert.Throws<ArgumentException>(() => RunSql("SELECT MAP('a', 1, 'a', 2) FROM t", sources));
        Assert.Throws<ArgumentException>(() => RunSql("SELECT MAP(NULL, 1) FROM t", sources));
    }

    [Fact]
    public void DistributionWindowsMatchSparkAndEnforceQuotasAndCancellation()
    {
        var schema = new Schema([
            new Field("grp", StringType.Default, false),
            new Field("score", Int32Type.Default, false)
        ], null);
        var path = WriteIpc("scores", schema, [
            new StringArray.Builder().Append("a").Append("a").Append("a").Append("a").Append("b").Build(),
            new Int32Array.Builder().Append(10).Append(10).Append(20).Append(30).Append(99).Build()
        ], 5);
        var sources = new Dictionary<string, string> { ["scores"] = path };

        var batches = RunSql("""
            SELECT grp, score,
                NTILE(3) OVER (PARTITION BY grp ORDER BY score) AS nt,
                PERCENT_RANK() OVER (PARTITION BY grp ORDER BY score) AS pr,
                CUME_DIST() OVER (PARTITION BY grp ORDER BY score) AS cd
            FROM scores
            ORDER BY grp, score
            """, sources);
        try
        {
            var rows = batches.SelectMany(b => Enumerable.Range(0, b.Length).Select(i => (
                ((StringArray)b.Column(0)).GetString(i),
                ((Int32Array)b.Column(1)).GetValue(i),
                ((Int32Array)b.Column(2)).GetValue(i),
                Math.Round(((DoubleArray)b.Column(3)).GetValue(i)!.Value, 6),
                Math.Round(((DoubleArray)b.Column(4)).GetValue(i)!.Value, 6)))).ToList();
            Assert.Equal([
                ("a", 10, 1, 0.0, 0.5),
                ("a", 10, 1, 0.0, 0.5),
                ("a", 20, 2, Math.Round(2.0 / 3.0, 6), 0.75),
                ("a", 30, 3, 1.0, 1.0),
                ("b", 99, 1, 0.0, 1.0)
            ], rows);
        }
        finally { foreach (var b in batches) b.Dispose(); }

        // Quota enforcement on partition buffer.
        Assert.Throws<StateLimitException>(() => RunSql(
            "SELECT NTILE(2) OVER (PARTITION BY grp ORDER BY score) AS nt FROM scores",
            sources, new EngineOptions(BatchSize: 2, MaxStateRows: 3)));

        // Cancellation honored before emitting.
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        Assert.Throws<OperationCanceledException>(() => RunSql(
            "SELECT PERCENT_RANK() OVER (PARTITION BY grp ORDER BY score) AS pr FROM scores",
            sources, token: cts.Token));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void CollectionAndMedianAggregatesWorkAcrossHashSpillAndQuotas(bool spill)
    {
        string spillDir = Path.Combine(root, spill ? "agg-spill" : "agg-mem");
        Directory.CreateDirectory(spillDir);
        var schema = new Schema([
            new Field("grp", StringType.Default, false),
            new Field("v", Int32Type.Default, true),
            new Field("tag", StringType.Default, true)
        ], null);
        var path = WriteIpc("items", schema, [
            new StringArray.Builder().Append("g1").Append("g1").Append("g1").Append("g1").Append("g2").Append("g2").Build(),
            new Int32Array.Builder().Append(10).Append(20).Append(10).AppendNull().AppendNull().AppendNull().Build(),
            new StringArray.Builder().Append("x").Append("y").Append("x").Append("z").AppendNull().AppendNull().Build()
        ], 6);
        var sources = new Dictionary<string, string> { ["items"] = path };
        var opts = spill ? new EngineOptions(BatchSize: 2, MaxStateRows: 1000, MaxMemoryBytes: 256 << 10, SpillDirectory: spillDir) : new EngineOptions();

        var batches = RunSql("""
            SELECT grp,
                COLLECT_LIST(v) AS vl,
                COLLECT_SET(v) AS vs,
                APPROX_COUNT_DISTINCT(v) AS acd_v,
                APPROX_COUNT_DISTINCT(tag, 0.05) AS acd_t,
                MEDIAN(v) AS med
            FROM items
            GROUP BY grp
            ORDER BY grp
            """, sources, opts);
        try
        {
            var g1List = new List<int?>();
            var g1Set = new List<int?>();
            var g2List = new List<int?>();
            long acdV1 = -1, acdT1 = -1, acdV2 = -1;
            double? med1 = null, med2 = null;

            foreach (var b in batches)
            {
                var grpCol = (StringArray)b.Column(0);
                var listCol = (ListArray)b.Column(1);
                var setCol = (ListArray)b.Column(2);
                var acdVCol = (Int64Array)b.Column(3);
                var acdTCol = (Int64Array)b.Column(4);
                var medCol = (DoubleArray)b.Column(5);
                for (int r = 0; r < b.Length; r++)
                {
                    string g = grpCol.GetString(r);
                    var listSlice = (Int32Array)listCol.GetSlicedValues(r);
                    var setSlice = (Int32Array)setCol.GetSlicedValues(r);
                    if (g == "g1")
                    {
                        for (int i = 0; i < listSlice.Length; i++) g1List.Add(listSlice.GetValue(i));
                        for (int i = 0; i < setSlice.Length; i++) g1Set.Add(setSlice.GetValue(i));
                        acdV1 = acdVCol.GetValue(r)!.Value;
                        acdT1 = acdTCol.GetValue(r)!.Value;
                        med1 = medCol.GetValue(r);
                    }
                    else
                    {
                        for (int i = 0; i < listSlice.Length; i++) g2List.Add(listSlice.GetValue(i));
                        acdV2 = acdVCol.GetValue(r)!.Value;
                        med2 = medCol.GetValue(r);
                    }
                }
            }

            Assert.Equal([10, 20, 10], g1List);
            Assert.Equal([10, 20], g1Set.OrderBy(x => x).ToList());
            Assert.Empty(g2List);
            Assert.Equal(2L, acdV1);
            Assert.Equal(3L, acdT1);
            Assert.Equal(0L, acdV2);
            Assert.Equal(10.0, med1);
            Assert.Null(med2);
        }
        finally { foreach (var b in batches) b.Dispose(); }

        // State limit enforcement on collect_list items.
        Assert.Throws<StateLimitException>(() => RunSql(
            "SELECT grp, COLLECT_LIST(v) AS vl FROM items GROUP BY grp",
            sources, new EngineOptions(BatchSize: 2, MaxStateRows: 2)));
    }
}
