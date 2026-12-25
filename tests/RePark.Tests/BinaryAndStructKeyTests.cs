using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class BinaryAndStructKeyTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("qengine-bin-struct-").FullName;

    private string WriteArrow(string name, Schema schema, params RecordBatch[] batches)
    {
        string path = Path.Combine(_root, name);
        using var writer = new ArrowStreamWriter(File.Create(path), schema);
        writer.WriteStart();
        foreach (var batch in batches)
        {
            writer.WriteRecordBatch(batch);
            batch.Dispose();
        }
        writer.WriteEnd();
        return path;
    }

    private static List<object?[]> RunSql(string sql, IReadOnlyDictionary<string, string> sources,
        EngineOptions? options = null, Action<QueryMetrics>? onDone = null)
    {
        var relation = QueryEngine.Bind(JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql)), sources,
            options ?? new EngineOptions(), onDone);
        var rows = new List<object?[]>();
        foreach (var batch in relation.Read(default))
        {
            using (batch)
            {
                for (int r = 0; r < batch.Length; r++)
                {
                    var row = new object?[batch.ColumnCount];
                    for (int c = 0; c < batch.ColumnCount; c++)
                        row[c] = StructColumns.ReadPayload(batch.Column(c), r);
                    rows.Add(row);
                }
            }
        }
        return rows;
    }

    private static string Snapshot(object? value) => value switch
    {
        null => "null",
        byte[] b => "0x" + Convert.ToHexString(b),
        object?[] arr => "[" + string.Join(",", arr.Select(Snapshot)) + "]",
        _ => Convert.ToString(value, System.Globalization.CultureInfo.InvariantCulture) ?? "null"
    };

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void BinaryGroupAggJoinSetAndWindowAgreeResidentAndSpilled(bool spill)
    {
        var leftSchema = new Schema([
            new Field("id", Int32Type.Default, false),
            new Field("k", BinaryType.Default, true),
            new Field("v", Int32Type.Default, false)
        ], null);
        var rightSchema = new Schema([
            new Field("k", BinaryType.Default, true),
            new Field("tag", StringType.Default, false)
        ], null);

        byte[]?[] leftKeys = [null, [], [0x00, 0x01], [0x00, 0xFF], [0x01, 0x00], [0xFF], [0x00, 0xFF], null, []];
        string leftPath = WriteArrow("left_bin.arrows", leftSchema, new RecordBatch(leftSchema, [
            ArrowValues.Build(Int32Type.Default, Enumerable.Range(1, leftKeys.Length).Cast<object?>()),
            ArrowValues.Build(BinaryType.Default, leftKeys),
            ArrowValues.Build(Int32Type.Default, new object?[] { 10, 20, 30, 40, 50, 60, 70, 80, 90 })
        ], leftKeys.Length));

        byte[]?[] rightKeys = [null, [], [0x00, 0xFF], [0xFF], [0xAA]];
        string rightPath = WriteArrow("right_bin.arrows", rightSchema, new RecordBatch(rightSchema, [
            ArrowValues.Build(BinaryType.Default, rightKeys),
            ArrowValues.Build(StringType.Default, new object?[] { "rn", "rempty", "r00ff", "rff", "raa" })
        ], rightKeys.Length));

        var sources = new Dictionary<string, string> { ["l"] = leftPath, ["r"] = rightPath };
        string spillDir = Path.Combine(_root, $"spill-bin-{spill}");
        EngineOptions Opts() => spill
            ? new EngineOptions(BatchSize: 2, MaxStateRows: 5, MaxMemoryBytes: 64 << 10, SpillDirectory: spillDir)
            : new EngineOptions(BatchSize: 3);

        QueryMetrics? metrics = null;
        var grouped = RunSql(
            "SELECT k, COUNT(*) AS cnt, SUM(v) AS sv, MIN(k) AS mk, MAX(k) AS xk, FIRST(v) AS fv, LAST(v) AS lv " +
            "FROM l GROUP BY k ORDER BY k ASC NULLS FIRST",
            sources, Opts(), m => metrics = m);
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Equal(
            ["null|2|90|null|null|10|80", "0x|2|110|0x|0x|20|90", "0x0001|1|30|0x0001|0x0001|30|30",
             "0x00FF|2|110|0x00FF|0x00FF|40|70", "0x0100|1|50|0x0100|0x0100|50|50", "0xFF|1|60|0xFF|0xFF|60|60"],
            grouped.Select(r => string.Join("|", r.Select(Snapshot))));

        var agg = RunSql("SELECT MIN(k), MAX(k), COUNT(DISTINCT k), SIZE(COLLECT_SET(k)), MIN_BY(v, k), MAX_BY(v, k) FROM l",
            sources, Opts(), m => metrics = m);
        Assert.Single(agg);
        Assert.Equal("0x|0xFF|5|5|20|60", string.Join("|", agg[0].Select(Snapshot)));
        Assert.Equal(0, metrics!.CurrentMemoryBytes);

        var inner = RunSql("SELECT l.id, r.tag FROM l INNER JOIN r ON l.k = r.k ORDER BY l.id", sources, Opts());
        Assert.Equal(["2|rempty", "4|r00ff", "6|rff", "7|r00ff", "9|rempty"],
            inner.Select(r => string.Join("|", r.Select(Snapshot))));

        var left = RunSql("SELECT l.id, r.tag FROM l LEFT JOIN r ON l.k = r.k ORDER BY l.id", sources, Opts());
        Assert.Equal(9, left.Count);
        Assert.Null(left[0][1]);
        Assert.Null(left[7][1]);

        var right = RunSql("SELECT l.id, r.tag FROM l RIGHT JOIN r ON l.k = r.k ORDER BY r.tag, l.id NULLS FIRST", sources, Opts());
        Assert.Equal(["4|r00ff", "7|r00ff", "null|raa", "2|rempty", "9|rempty", "6|rff", "null|rn"],
            right.Select(r => string.Join("|", r.Select(Snapshot))));

        var full = RunSql("SELECT l.id, r.tag FROM l FULL OUTER JOIN r ON l.k = r.k ORDER BY l.id NULLS LAST, r.tag NULLS LAST",
            sources, Opts());
        Assert.Equal(11, full.Count);

        var semi = RunSql("SELECT l.id FROM l LEFT SEMI JOIN r ON l.k = r.k ORDER BY l.id", sources, Opts());
        Assert.Equal(["2", "4", "6", "7", "9"], semi.Select(r => Snapshot(r[0])));

        var anti = RunSql("SELECT l.id FROM l LEFT ANTI JOIN r ON l.k = r.k ORDER BY l.id", sources, Opts());
        Assert.Equal(["1", "3", "5", "8"], anti.Select(r => Snapshot(r[0])));

        var distinct = RunSql("SELECT DISTINCT k FROM l ORDER BY k ASC NULLS FIRST", sources, Opts());
        Assert.Equal(["null", "0x", "0x0001", "0x00FF", "0x0100", "0xFF"], distinct.Select(r => Snapshot(r[0])));

        var inter = RunSql("SELECT k FROM l INTERSECT SELECT k FROM r ORDER BY k ASC NULLS FIRST", sources, Opts());
        Assert.Equal(["null", "0x", "0x00FF", "0xFF"], inter.Select(r => Snapshot(r[0])));

        var exc = RunSql("SELECT k FROM l EXCEPT SELECT k FROM r ORDER BY k ASC NULLS FIRST", sources, Opts());
        Assert.Equal(["0x0001", "0x0100"], exc.Select(r => Snapshot(r[0])));

        var win = RunSql(
            "SELECT id, ROW_NUMBER() OVER (PARTITION BY k ORDER BY id) AS rn, " +
            "DENSE_RANK() OVER (ORDER BY k ASC NULLS FIRST) AS dr, " +
            "SUM(v) OVER (PARTITION BY k) AS sv FROM l ORDER BY id",
            sources, Opts());
        Assert.Equal(9, win.Count);
        Assert.Equal("1|1|1|90", string.Join("|", win[0].Select(Snapshot)));
        Assert.Equal("4|1|4|110", string.Join("|", win[3].Select(Snapshot)));
        Assert.Equal("7|2|4|110", string.Join("|", win[6].Select(Snapshot)));
        Assert.Equal("8|2|1|90", string.Join("|", win[7].Select(Snapshot)));

        if (Directory.Exists(spillDir)) Assert.Empty(Directory.EnumerateFileSystemEntries(spillDir));
    }

    [Fact]
    public void BinaryScalarComparisonsLiteralsAndCastsMatchSpark()
    {
        var schema = new Schema([new Field("id", Int32Type.Default, false), new Field("b", BinaryType.Default, true)], null);
        string path = WriteArrow("bin_scalar.arrows", schema, new RecordBatch(schema, [
            ArrowValues.Build(Int32Type.Default, new object?[] { 1, 2, 3, 4 }),
            ArrowValues.Build(BinaryType.Default, new object?[] { null, new byte[] { 0x00, 0xFF }, new byte[] { 0x01, 0x00 }, "abc"u8.ToArray() })
        ], 4));
        var sources = new Dictionary<string, string> { ["t"] = path };

        var rows = RunSql(
            "SELECT id, b < X'0100', b = X'00FF', b IS NOT DISTINCT FROM X'00FF', " +
            "b IN (X'00FF', X'616263'), b BETWEEN X'0000' AND X'0100', " +
            "COALESCE(b, X'AA'), CAST(b AS STRING), CAST('abc' AS BINARY) = b " +
            "FROM t ORDER BY id", sources);

        Assert.Equal("1|null|null|False|null|null|0xAA|null|null", string.Join("|", rows[0].Select(Snapshot)));
        Assert.Equal("2|True|True|True|True|True|0x00FF|\u0000\uFFFD|False", string.Join("|", rows[1].Select(Snapshot)));
        Assert.Equal("3|False|False|False|False|True|0x0100|\u0001\u0000|False", string.Join("|", rows[2].Select(Snapshot)));
        Assert.Equal("4|False|False|False|True|False|0x616263|abc|True", string.Join("|", rows[3].Select(Snapshot)));

        var nullDistinct = RunSql("SELECT id FROM t WHERE b IS NOT DISTINCT FROM NULL", sources);
        Assert.Equal(["1"], nullDistinct.Select(r => Snapshot(r[0])));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void StructKeysMatchSparkOrderingNullSafeFieldEqualityAndAllOperators(bool spill)
    {
        var innerType = new StructType([
            new Field("a", Int32Type.Default, true),
            new Field("b", StringType.Default, true)
        ]);
        var rightStructType = new StructType([
            new Field("x", Int32Type.Default, true),
            new Field("y", StringType.Default, false)
        ]);
        var leftSchema = new Schema([
            new Field("id", Int32Type.Default, false),
            new Field("s", innerType, true),
            new Field("v", Int32Type.Default, false)
        ], null);
        var rightSchema = new Schema([
            new Field("s", innerType, true),
            new Field("s_diff", rightStructType, true),
            new Field("tag", StringType.Default, false)
        ], null);

        object?[] leftStructs = [
            null,
            new object?[] { 2, null },
            new object?[] { 1, "b" },
            new object?[] { 1, null },
            new object?[] { 1, "a" },
            new object?[] { 1, null },
            null
        ];
        string leftPath = WriteArrow("left_struct.arrows", leftSchema, new RecordBatch(leftSchema, [
            ArrowValues.Build(Int32Type.Default, Enumerable.Range(1, leftStructs.Length).Cast<object?>()),
            ArrowValues.Build(innerType, leftStructs),
            ArrowValues.Build(Int32Type.Default, new object?[] { 1, 2, 3, 4, 5, 6, 7 })
        ], leftStructs.Length));

        object?[] rightStructs = [
            null,
            new object?[] { 1, null },
            new object?[] { 1, "a" },
            new object?[] { 3, "z" }
        ];
        object?[] rightDiff = [
            new object?[] { 9, "none" },
            new object?[] { 1, "a" },
            new object?[] { 1, "b" },
            new object?[] { 3, "z" }
        ];
        string rightPath = WriteArrow("right_struct.arrows", rightSchema, new RecordBatch(rightSchema, [
            ArrowValues.Build(innerType, rightStructs),
            ArrowValues.Build(rightStructType, rightDiff),
            ArrowValues.Build(StringType.Default, new object?[] { "rn", "r1null", "r1a", "r3z" })
        ], rightStructs.Length));

        var sources = new Dictionary<string, string> { ["l"] = leftPath, ["r"] = rightPath };
        string spillDir = Path.Combine(_root, $"spill-struct-{spill}");
        EngineOptions Opts() => spill
            ? new EngineOptions(BatchSize: 2, MaxStateRows: 5, MaxMemoryBytes: 64 << 10, SpillDirectory: spillDir)
            : new EngineOptions(BatchSize: 3);

        // Spark 4.3.0 ordering: NULL < (1, NULL) < (1, 'a') < (1, 'b') < (2, NULL)
        QueryMetrics? metrics = null;
        var asc = RunSql("SELECT id, s FROM l ORDER BY s ASC NULLS FIRST, id ASC", sources, Opts(), m => metrics = m);
        Assert.Equal(["1|null", "7|null", "4|[1,null]", "6|[1,null]", "5|[1,a]", "3|[1,b]", "2|[2,null]"],
            asc.Select(r => string.Join("|", r.Select(Snapshot))));
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);

        // Spark 4.3.0 DESC NULLS LAST: (2, NULL) > (1, 'b') > (1, 'a') > (1, NULL) > NULL
        var desc = RunSql("SELECT id, s FROM l ORDER BY s DESC NULLS LAST, id ASC", sources, Opts());
        Assert.Equal(["2|[2,null]", "3|[1,b]", "5|[1,a]", "4|[1,null]", "6|[1,null]", "1|null", "7|null"],
            desc.Select(r => string.Join("|", r.Select(Snapshot))));

        // GROUP BY + MIN/MAX/COUNT(DISTINCT)/COLLECT_SET/MIN_BY/MAX_BY
        var grouped = RunSql("SELECT s, COUNT(*), SUM(v) FROM l GROUP BY s ORDER BY s ASC NULLS FIRST", sources, Opts());
        Assert.Equal(["null|2|8", "[1,null]|2|10", "[1,a]|1|5", "[1,b]|1|3", "[2,null]|1|2"],
            grouped.Select(r => string.Join("|", r.Select(Snapshot))));

        var agg = RunSql("SELECT MIN(s), MAX(s), COUNT(DISTINCT s), SIZE(COLLECT_SET(s)), MIN_BY(v, s), MAX_BY(v, s) FROM l",
            sources, Opts());
        Assert.Equal("[1,null]|[2,null]|4|4|4|2", string.Join("|", agg[0].Select(Snapshot)));

        // JOIN: (1, null) MATCHES (1, null); top-level null does NOT match!
        var inner = RunSql("SELECT l.id, r.tag FROM l INNER JOIN r ON l.s = r.s ORDER BY l.id", sources, Opts());
        Assert.Equal(["4|r1null", "5|r1a", "6|r1null"], inner.Select(r => string.Join("|", r.Select(Snapshot))));

        // JOIN across differing struct field names & field nullability
        var diffNameJoin = RunSql("SELECT l.id, r.tag FROM l INNER JOIN r ON l.s = r.s_diff ORDER BY l.id", sources, Opts());
        Assert.Equal(["3|r1a", "5|r1null"], diffNameJoin.Select(r => string.Join("|", r.Select(Snapshot))));

        var full = RunSql("SELECT l.id, r.tag FROM l FULL OUTER JOIN r ON l.s = r.s ORDER BY l.id NULLS LAST, r.tag NULLS LAST",
            sources, Opts());
        Assert.Equal(9, full.Count);

        var semi = RunSql("SELECT l.id FROM l LEFT SEMI JOIN r ON l.s = r.s ORDER BY l.id", sources, Opts());
        Assert.Equal(["4", "5", "6"], semi.Select(r => Snapshot(r[0])));

        var anti = RunSql("SELECT l.id FROM l LEFT ANTI JOIN r ON l.s = r.s ORDER BY l.id", sources, Opts());
        Assert.Equal(["1", "2", "3", "7"], anti.Select(r => Snapshot(r[0])));

        // DISTINCT, INTERSECT, EXCEPT
        var inter = RunSql("SELECT s FROM l INTERSECT SELECT s FROM r ORDER BY s ASC NULLS FIRST", sources, Opts());
        Assert.Equal(["null", "[1,null]", "[1,a]"], inter.Select(r => Snapshot(r[0])));

        var exc = RunSql("SELECT s FROM l EXCEPT SELECT s FROM r ORDER BY s ASC NULLS FIRST", sources, Opts());
        Assert.Equal(["[1,b]", "[2,null]"], exc.Select(r => Snapshot(r[0])));

        // WINDOW PARTITION BY & ORDER BY struct
        var win = RunSql(
            "SELECT id, ROW_NUMBER() OVER (PARTITION BY s ORDER BY id) AS rn, " +
            "DENSE_RANK() OVER (ORDER BY s ASC NULLS FIRST) AS dr, " +
            "SUM(v) OVER (PARTITION BY s) AS sv FROM l ORDER BY id",
            sources, Opts());
        Assert.Equal("1|1|1|8", string.Join("|", win[0].Select(Snapshot)));
        Assert.Equal("4|1|2|10", string.Join("|", win[3].Select(Snapshot)));
        Assert.Equal("6|2|2|10", string.Join("|", win[5].Select(Snapshot)));
        Assert.Equal("7|2|1|8", string.Join("|", win[6].Select(Snapshot)));

        if (Directory.Exists(spillDir)) Assert.Empty(Directory.EnumerateFileSystemEntries(spillDir));
    }

    [Fact]
    public void StructScalarComparisonsInBetweenCoalesceAndNestedStructsMatchSpark()
    {
        var sType = new StructType([new Field("a", Int32Type.Default, true), new Field("b", StringType.Default, true)]);
        var schema = new Schema([new Field("id", Int32Type.Default, false), new Field("s", sType, true)], null);
        string path = WriteArrow("struct_scalar.arrows", schema, new RecordBatch(schema, [
            ArrowValues.Build(Int32Type.Default, new object?[] { 1, 2, 3, 4 }),
            ArrowValues.Build(sType, new object?[] {
                null,
                new object?[] { 1, null },
                new object?[] { 1, "a" },
                new object?[] { 2, "b" }
            })
        ], 4));
        var sources = new Dictionary<string, string> { ["t"] = path };

        var rows = RunSql(
            "SELECT id, " +
            "s = named_struct('c', 1, 'd', 'a'), " +
            "s = struct(CAST(1 AS BIGINT), CAST(NULL AS STRING)), " +
            "s < struct(1, 'b'), " +
            "s IN (struct(1, 'a'), struct(2, 'b')), " +
            "s BETWEEN struct(1, 'a') AND struct(2, 'z'), " +
            "s IS NOT DISTINCT FROM NULL, " +
            "COALESCE(s, named_struct('a', 0, 'b', 'fallback')) " +
            "FROM t ORDER BY id", sources);

        Assert.Equal("1|null|null|null|null|null|True|[0,fallback]", string.Join("|", rows[0].Select(Snapshot)));
        Assert.Equal("2|False|True|True|False|False|False|[1,null]", string.Join("|", rows[1].Select(Snapshot)));
        Assert.Equal("3|True|False|True|True|True|False|[1,a]", string.Join("|", rows[2].Select(Snapshot)));
        Assert.Equal("4|False|False|False|True|True|False|[2,b]", string.Join("|", rows[3].Select(Snapshot)));

        var nested = RunSql("SELECT struct(1, struct(2, CAST(NULL AS INT))) < struct(1, struct(2, 0)) FROM t LIMIT 1", sources);
        Assert.Equal("True", Snapshot(nested[0][0]));
    }

    [Fact]
    public void StructsContainingListOrMapRemainRejectedForKeyAndScalarComparison()
    {
        var badStruct = new StructType([
            new Field("a", Int32Type.Default, false),
            new Field("items", new ListType(Int32Type.Default), true)
        ]);
        var schema = new Schema([new Field("id", Int32Type.Default, false), new Field("bad", badStruct, true)], null);
        string path = WriteArrow("bad_struct.arrows", schema, new RecordBatch(schema, [
            ArrowValues.Build(Int32Type.Default, new object?[] { 1 }),
            ArrowValues.Build(badStruct, new object?[] { new object?[] { 1, new object?[] { 2 } } })
        ], 1));
        var sources = new Dictionary<string, string> { ["t"] = path };

        foreach (var sql in new[] {
            "SELECT * FROM t ORDER BY bad",
            "SELECT bad, COUNT(*) FROM t GROUP BY bad",
            "SELECT DISTINCT bad FROM t",
            "SELECT l.id FROM t l INNER JOIN t r ON l.bad = r.bad",
            "SELECT * FROM t WHERE bad = bad",
            "SELECT MIN(bad) FROM t"
        })
        {
            Assert.Throws<NotSupportedException>(() => RunSql(sql, sources));
        }
    }

    public void Dispose() => Directory.Delete(_root, recursive: true);
}
