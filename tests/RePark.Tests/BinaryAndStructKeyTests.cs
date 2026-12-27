using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class BinaryAndStructKeyTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("repark-bin-struct-").FullName;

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
            "SELECT l.id FROM t l INNER JOIN t r ON l.bad = r.bad WHERE l.id > 0",
            "SELECT l.id FROM t l WHERE EXISTS (SELECT 1 FROM t r WHERE l.bad = r.bad)",
            "SELECT * FROM t WHERE bad = bad",
            "SELECT MIN(bad) FROM t"
        })
        {
            Assert.Throws<NotSupportedException>(() => RunSql(sql, sources));
        }

        // Spilled TryBindDistinctCount must also reject unsupported nested keys.
        string spillDir = Path.Combine(_root, "spill_bad_distinct");
        Directory.CreateDirectory(spillDir);
        Assert.Throws<NotSupportedException>(() => RunSql(
            "SELECT id, COUNT(*) FROM (SELECT DISTINCT id, bad FROM t) GROUP BY id",
            sources,
            new EngineOptions(SpillDirectory: spillDir)));
    }

    [Fact]
    public void ConstructedNestedProjectionsDoNotDuplicateRowZero()
    {
        var schema = new Schema([new Field("id", Int32Type.Default, false)], null);
        string path = WriteArrow("constructed_nested.arrows", schema, new RecordBatch(schema, [
            ArrowValues.Build(Int32Type.Default, new object?[] { 1, 2, 3 })
        ], 3));
        var sources = new Dictionary<string, string> { ["t"] = path };

        var elemStruct = RunSql("SELECT id, ELEMENT_AT(ARRAY(struct(id, 'a'), struct(id * 10, 'b')), 1) FROM t ORDER BY id", sources);
        Assert.Equal(["1|[1,a]", "2|[2,a]", "3|[3,a]"],
            elemStruct.Select(r => string.Join("|", r.Select(Snapshot))));

        var mapStruct = RunSql("SELECT id, ELEMENT_AT(CREATE_MAP('k', struct(id, 'a')), 'k') FROM t ORDER BY id", sources);
        Assert.Equal(["1|[1,a]", "2|[2,a]", "3|[3,a]"],
            mapStruct.Select(r => string.Join("|", r.Select(Snapshot))));

        var mapKeys = RunSql("SELECT id, MAP_KEYS(CREATE_MAP(id, 'x')) FROM t ORDER BY id", sources);
        Assert.Equal(["1|[1]", "2|[2]", "3|[3]"],
            mapKeys.Select(r => string.Join("|", r.Select(Snapshot))));

        var nestedPlan = JsonSerializer.SerializeToElement(new
        {
            op = "project",
            input = new { op = "scan", name = "t" },
            columns = new object[]
            {
                new { name = "id", expr = new { col = "id" } },
                new
                {
                    name = "inner",
                    expr = new
                    {
                        op = "getField",
                        field = "col2",
                        arg = new
                        {
                            op = "struct",
                            args = new object[]
                            {
                                new { col = "id" },
                                new
                                {
                                    op = "struct",
                                    args = new object[]
                                    {
                                        new { op = "mul", left = new { col = "id" }, right = new { lit = 10 } },
                                        new { lit = "b" }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        });
        var nestedRel = QueryEngine.Bind(nestedPlan, sources, new EngineOptions());
        var nestedRows = new List<string>();
        foreach (var batch in nestedRel.Read(default))
            using (batch)
                for (int r = 0; r < batch.Length; r++)
                    nestedRows.Add($"{Snapshot(StructColumns.ReadPayload(batch.Column(0), r))}|{Snapshot(StructColumns.ReadPayload(batch.Column(1), r))}");
        Assert.Equal(["1|[10,b]", "2|[20,b]", "3|[30,b]"], nestedRows);
    }

    [Fact]
    public void FixedSizeBinaryScalarComparisonsInGreatestAndMapLookupWork()
    {
        var fsb4 = new FixedSizeBinaryType(4);
        var fsb2 = new FixedSizeBinaryType(2);
        var mapType = new MapType(new Field("key", fsb4, false), new Field("value", Int32Type.Default, true), false);
        var schema = new Schema([
            new Field("id", Int32Type.Default, false),
            new Field("u", fsb4, true),
            new Field("v", fsb4, true),
            new Field("w", fsb2, true),
            new Field("m", mapType, true)
        ], null);

        byte[] a = [0x00, 0x01, 0x02, 0x03];
        byte[] b = [0x00, 0x01, 0x02, 0xFF];
        byte[] c = [0x00, 0x01];
        string path = WriteArrow("fsb_scalar.arrows", schema, new RecordBatch(schema, [
            ArrowValues.Build(Int32Type.Default, new object?[] { 1, 2, 3 }),
            ArrowValues.Build(fsb4, new object?[] { a, b, null }),
            ArrowValues.Build(fsb4, new object?[] { a, a, null }),
            ArrowValues.Build(fsb2, new object?[] { c, c, null }),
            ArrowValues.Build(mapType, new object?[] {
                new object?[] { new object?[] { a, 10 }, new object?[] { b, 20 } },
                new object?[] { new object?[] { a, 10 }, new object?[] { b, 20 } },
                null
            })
        ], 3));
        var sources = new Dictionary<string, string> { ["t"] = path };

        var rows = RunSql(
            "SELECT id, u = u, u != u, u = v, u > v, u < v, u <=> v, GREATEST(u, v), LEAST(u, v), ELEMENT_AT(m, u) " +
            "FROM t ORDER BY id", sources);
        Assert.Equal("1|True|False|True|False|False|True|0x00010203|0x00010203|10", string.Join("|", rows[0].Select(Snapshot)));
        Assert.Equal("2|True|False|False|True|False|False|0x000102FF|0x00010203|20", string.Join("|", rows[1].Select(Snapshot)));
        Assert.Equal("3|null|null|null|null|null|True|null|null|null", string.Join("|", rows[2].Select(Snapshot)));

        Assert.Throws<ArgumentException>(() => RunSql("SELECT u = w FROM t", sources));
    }

    [Fact]
    public void CoalesceIfNullIfOnListMapFloatAndStructFieldAccessMatchSpark()
    {
        var listType = new ListType(Int32Type.Default);
        var sType = new StructType([new Field("a", Int32Type.Default, true), new Field("b", StringType.Default, true)]);
        var schema = new Schema([
            new Field("id", Int32Type.Default, false),
            new Field("arr", listType, true),
            new Field("f32", FloatType.Default, true),
            new Field("s", sType, true),
            new Field("bin", BinaryType.Default, true)
        ], null);
        string path = WriteArrow("coalesce_guards.arrows", schema, new RecordBatch(schema, [
            ArrowValues.Build(Int32Type.Default, new object?[] { 1, 2 }),
            ArrowValues.Build(listType, new object?[] { new object?[] { 1 }, null }),
            ArrowValues.Build(FloatType.Default, new object?[] { 1.5f, null }),
            ArrowValues.Build(sType, new object?[] { new object?[] { 1, "x" }, null }),
            ArrowValues.Build(BinaryType.Default, new object?[] { new byte[] { 0x00, 0x01 }, new byte[] { 0x01, 0x00 } })
        ], 2));
        var sources = new Dictionary<string, string> { ["t"] = path };

        // List/Map in COALESCE/IF/NULLIF must throw instead of silently returning wrong IS NULL results.
        Assert.Throws<NotSupportedException>(() => RunSql("SELECT id FROM t WHERE COALESCE(arr, arr) IS NULL", sources));
        Assert.Throws<NotSupportedException>(() => RunSql("SELECT id FROM t WHERE IF(id > 0, arr, arr) IS NOT NULL", sources));
        Assert.Throws<NotSupportedException>(() => RunSql("SELECT COALESCE(arr) FROM t", sources));
        Assert.Throws<NotSupportedException>(() => RunSql("SELECT NULLIF(NULL, arr) FROM t", sources));
        var nullIfF32 = RunSql("SELECT id, NULLIF(f32, 1.5F) FROM t ORDER BY id", sources);
        Assert.Null(nullIfF32[0][1]);
        Assert.Null(nullIfF32[1][1]);

        // GREATEST / LEAST on BinaryType works.
        var binExtremes = RunSql("SELECT id, GREATEST(bin, X'00FF'), LEAST(bin, X'00FF') FROM t ORDER BY id", sources);
        Assert.Equal("1|0x00FF|0x0001", string.Join("|", binExtremes[0].Select(Snapshot)));
        Assert.Equal("2|0x0100|0x00FF", string.Join("|", binExtremes[1].Select(Snapshot)));

        // getField over COALESCE / IF / NULLIF struct expressions works via JSON plan.
        var fallbackStruct = new
        {
            op = "named_struct",
            args = new object[] { new { lit = "a" }, new { lit = 99 }, new { lit = "b" }, new { lit = "z" } }
        };
        var caseStruct = new
        {
            op = "named_struct",
            args = new object[] { new { lit = "a" }, new { lit = 7 }, new { lit = "b" }, new { lit = "q" } }
        };
        var matchStruct = new
        {
            op = "named_struct",
            args = new object[] { new { lit = "a" }, new { lit = 1 }, new { lit = "b" }, new { lit = "x" } }
        };
        var structFieldPlan = JsonSerializer.SerializeToElement(new
        {
            op = "project",
            input = new { op = "scan", name = "t" },
            columns = new object[]
            {
                new { name = "id", expr = new { col = "id" } },
                new
                {
                    name = "coal_a",
                    expr = new { op = "getField", field = "a", arg = new { op = "coalesce", args = new object[] { new { col = "s" }, fallbackStruct } } }
                },
                new
                {
                    name = "if_b",
                    expr = new
                    {
                        op = "getField",
                        field = "b",
                        arg = new
                        {
                            op = "if",
                            arg = new { op = "eq", left = new { col = "id" }, right = new { lit = 1 } },
                            left = new { col = "s" },
                            right = caseStruct
                        }
                    }
                },
                new
                {
                    name = "nullif_a",
                    expr = new { op = "getField", field = "a", arg = new { op = "nullif", args = new object[] { new { col = "s" }, matchStruct } } }
                }
            }
        });
        var sfRel = QueryEngine.Bind(structFieldPlan, sources, new EngineOptions());
        var sfRows = new List<string>();
        foreach (var batch in sfRel.Read(default))
            using (batch)
                for (int r = 0; r < batch.Length; r++)
                    sfRows.Add(string.Join("|", Enumerable.Range(0, batch.ColumnCount).Select(c => Snapshot(StructColumns.ReadPayload(batch.Column(c), r)))));
        Assert.Equal(["1|1|x|null", "2|99|q|null"], sfRows);

        // Hex literal edge cases: empty X'', odd-length X'F', lowercase x'aB', invalid hex offset.
        var hexRows = RunSql("SELECT X'', X'F', x'aB' FROM t LIMIT 1", sources);
        Assert.Equal("0x|0x0F|0xAB", string.Join("|", hexRows[0].Select(Snapshot)));
        var badHex = Assert.Throws<FormatException>(() => RunSql("SELECT 1, X'GG' FROM t", sources));
        Assert.Contains("offset 10", badHex.Message);
    }

    [Fact]
    public void OuterJoinsUnionSetOpsAndSpilledNullFullOuterJoinPreserveStructSchemaAndBounds()
    {
        var leftStruct = new StructType([new Field("a", Int32Type.Default, false), new Field("b", StringType.Default, false)]);
        var rightStruct = new StructType([new Field("x", Int32Type.Default, true), new Field("y", StringType.Default, true)]);
        var leftSchema = new Schema([new Field("id", Int32Type.Default, false), new Field("s", leftStruct, true)], null);
        var rightSchema = new Schema([new Field("rid", Int32Type.Default, false), new Field("s", rightStruct, true)], null);

        string leftPath = WriteArrow("outer_left.arrows", leftSchema, new RecordBatch(leftSchema, [
            ArrowValues.Build(Int32Type.Default, new object?[] { 1, 2, 3, 4 }),
            ArrowValues.Build(leftStruct, new object?[] {
                new object?[] { 1, "a" },
                new object?[] { 2, "b" },
                null,
                null
            })
        ], 4));
        string rightPath = WriteArrow("outer_right.arrows", rightSchema, new RecordBatch(rightSchema, [
            ArrowValues.Build(Int32Type.Default, new object?[] { 10, 20, 30, 40 }),
            ArrowValues.Build(rightStruct, new object?[] {
                new object?[] { 1, "a" },
                new object?[] { 3, null },
                null,
                null
            })
        ], 4));
        var sources = new Dictionary<string, string> { ["l"] = leftPath, ["r"] = rightPath };

        string spillDir = Path.Combine(_root, "spill_outer_struct");
        Directory.CreateDirectory(spillDir);
        var spillOpts = new EngineOptions(BatchSize: 2, MaxStateRows: 2, MaxMemoryBytes: 512 * 1024, SpillDirectory: spillDir);

        // FULL OUTER JOIN USING (s) under tight spill with differing struct field names/nullability & NULL keys.
        var fullPlan = JsonSerializer.SerializeToElement(SqlPlanner.Parse("SELECT s, id, rid FROM l FULL OUTER JOIN r USING (s)"));
        var fullRelation = QueryEngine.Bind(fullPlan, sources, spillOpts);
        int fullRows = 0;
        foreach (var batch in fullRelation.Read(CancellationToken.None))
        {
            using (batch)
            {
                // Every emitted batch's StructArray DataType must match batch.Schema exactly!
                Assert.True(ArrowValues.SameType(batch.Schema["s"].DataType, batch.Column("s").Data.DataType));
                var st = (StructType)batch.Schema["s"].DataType;
                Assert.Equal(["a", "b"], st.Fields.Select(f => f.Name));
                Assert.True(st.Fields[0].IsNullable);
                Assert.True(st.Fields[1].IsNullable);
                fullRows += batch.Length;
            }
        }
        Assert.Equal(7, fullRows); // 1 matched + 1 left-only + 2 left-null + 1 right-only + 2 right-null
        Assert.Empty(Directory.EnumerateFileSystemEntries(spillDir));

        // RIGHT OUTER JOIN USING (s) preserves left struct field names.
        var rightPlan = JsonSerializer.SerializeToElement(SqlPlanner.Parse("SELECT s, id, rid FROM l RIGHT OUTER JOIN r USING (s)"));
        var rightRelation = QueryEngine.Bind(rightPlan, sources, spillOpts);
        int rightRows = 0;
        foreach (var batch in rightRelation.Read(CancellationToken.None))
        {
            using (batch)
            {
                Assert.True(ArrowValues.SameType(batch.Schema["s"].DataType, batch.Column("s").Data.DataType));
                var st = (StructType)batch.Schema["s"].DataType;
                Assert.Equal(["a", "b"], st.Fields.Select(f => f.Name));
                rightRows += batch.Length;
            }
        }
        Assert.Equal(4, rightRows);

        // UNION, INTERSECT, EXCEPT, and ARRAY across structurally compatible structs with differing field names/nullability.
        var unionRows = RunSql("SELECT s FROM l UNION ALL SELECT s FROM r", sources);
        Assert.Equal(8, unionRows.Count);
        var interRows = RunSql("SELECT s FROM l INTERSECT SELECT s FROM r ORDER BY s ASC NULLS FIRST", sources);
        Assert.Equal(["null", "[1,a]"], interRows.Select(r => Snapshot(r[0])));
        var arrRows = RunSql("SELECT ARRAY(struct(1, 'a'), struct(2, CAST(NULL AS STRING))) FROM l LIMIT 1", sources);
        Assert.Equal("[[1,a],[2,null]]", Snapshot(arrRows[0][0]));
    }

    [Fact]
    public void StructsWithDoubleNaNNegZeroAndSlicedArraysWorkCorrectly()
    {
        var sType = new StructType([new Field("d", DoubleType.Default, true), new Field("b", BinaryType.Default, true)]);
        var schema = new Schema([new Field("id", Int32Type.Default, false), new Field("s", sType, true)], null);
        var fullBatch = new RecordBatch(schema, [
            ArrowValues.Build(Int32Type.Default, new object?[] { 0, 1, 2, 3, 4 }),
            ArrowValues.Build(sType, new object?[] {
                new object?[] { 99.0, new byte[] { 0x99 } },
                new object?[] { -0.0, new byte[] { 0x01 } },
                new object?[] { 0.0, new byte[] { 0x01 } },
                new object?[] { double.NaN, new byte[] { 0x02 } },
                new object?[] { double.NaN, new byte[] { 0x02 } }
            })
        ], 5);

        // Verify sliced non-zero Array.Offset gather + comparison directly.
        var slicedStruct = (StructArray)ArrowArrayFactory.SliceShared(fullBatch.Column(1), 1, 4);
        using (slicedStruct)
        {
            Assert.Equal(1, slicedStruct.Offset);
            var gathered = StructColumns.Gather(slicedStruct, [0, 1, 2, 3], CancellationToken.None);
            using (gathered)
            {
                Assert.Equal(4, gathered.Length);
                Assert.True(ArrowValues.ValueEquals(StructColumns.ReadPayload(gathered, 0), StructColumns.ReadPayload(gathered, 1)));
                Assert.True(ArrowValues.ValueEquals(StructColumns.ReadPayload(gathered, 2), StructColumns.ReadPayload(gathered, 3)));
            }
        }

        string path = WriteArrow("struct_nan.arrows", schema, fullBatch);
        var sources = new Dictionary<string, string> { ["t"] = path };
        var grouped = RunSql("SELECT s, COUNT(*) FROM t WHERE id > 0 GROUP BY s ORDER BY s ASC", sources);
        Assert.Equal(2, grouped.Count);
        Assert.Equal("2", Snapshot(grouped[0][1])); // -0.0 and +0.0 group together
        Assert.Equal("2", Snapshot(grouped[1][1])); // NaN and NaN group together
    }

    [Fact]
    public void BinaryLengthOctetLengthAndStructCastToStringMatchSparkSemantics()
    {
        var fsb4 = new FixedSizeBinaryType(4);
        var innerType = new StructType([new Field("flag", BooleanType.Default, true), new Field("tag", StringType.Default, true)]);
        var outerType = new StructType([
            new Field("n", Int32Type.Default, true),
            new Field("txt", StringType.Default, true),
            new Field("inner", innerType, true)
        ]);
        var listStructType = new StructType([new Field("arr", new ListType(new Field("element", Int32Type.Default, true)), true)]);
        var schema = new Schema([
            new Field("id", Int32Type.Default, false),
            new Field("b", BinaryType.Default, true),
            new Field("f", fsb4, true),
            new Field("s", StringType.Default, true),
            new Field("st", outerType, true),
            new Field("bad_st", listStructType, true)
        ], null);

        string path = WriteArrow("binary_struct_str.arrows", schema, new RecordBatch(schema, [
            ArrowValues.Build(Int32Type.Default, new object?[] { 1, 2, 3 }),
            ArrowValues.Build(BinaryType.Default, new object?[] { System.Array.Empty<byte>(), new byte[] { 0x00, 0xFF, 0x10 }, null }),
            ArrowValues.Build(fsb4, new object?[] { new byte[] { 1, 2, 3, 4 }, new byte[] { 9, 8, 7, 6 }, null }),
            ArrowValues.Build(StringType.Default, new object?[] { "café", "🚀", null }),
            ArrowValues.Build(outerType, new object?[] {
                new object?[] { 10, "hi", new object?[] { true, "" } },
                new object?[] { null, "x", null },
                null
            }),
            ArrowValues.Build(listStructType, new object?[] {
                new object?[] { new object?[] { 1, 2 } },
                null,
                null
            })
        ], 3));
        var sources = new Dictionary<string, string> { ["t"] = path };

        var rows = RunSql(
            "SELECT id, LENGTH(b), OCTET_LENGTH(b), LENGTH(f), OCTET_LENGTH(f), LENGTH(s), OCTET_LENGTH(s), " +
            "CAST(st AS STRING), TRY_CAST(st AS STRING), CAST(named_struct('a', id, 'b', b) AS STRING) " +
            "FROM t ORDER BY id",
            sources);

        Assert.Equal(3, rows.Count);
        Assert.Equal(["1", "0", "0", "4", "4", "4", "5", "{10, hi, {true, }}", "{10, hi, {true, }}", "{1, }"],
            rows[0].Select(Snapshot));
        Assert.Equal(["2", "3", "3", "4", "4", "1", "4", "{null, x, null}", "{null, x, null}"],
            rows[1].Take(9).Select(Snapshot));
        Assert.Equal(["3", "null", "null", "null", "null", "null", "null", "null", "null", "{3, null}"],
            rows[2].Select(Snapshot));

        // Struct containing list/map still fails cast to string cleanly.
        Assert.Throws<ArgumentException>(() => RunSql("SELECT CAST(bad_st AS STRING) FROM t", sources));
    }

    public void Dispose() => Directory.Delete(_root, recursive: true);
}
