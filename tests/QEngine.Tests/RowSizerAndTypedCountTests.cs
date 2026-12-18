using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using Xunit;

namespace QEngine.Tests;

public sealed class RowSizerAndTypedCountTests : IDisposable
{
    private readonly string root = Path.Combine(Path.GetTempPath(), $"qengine-sizer-count-{Guid.NewGuid():N}");
    private string Spill => Path.Combine(root, "spill");

    public RowSizerAndTypedCountTests() => Directory.CreateDirectory(root);

    public void Dispose()
    {
        if (Directory.Exists(root)) Directory.Delete(root, true);
    }

    [Fact]
    public void RowSizerMatchesRetainedSizeAcrossMixedNestedSlicedAndWideBatches()
    {
        var decType = new Decimal128Type(12, 2);
        var tsType = new TimestampType(TimeUnit.Microsecond, TimeZoneInfo.Utc);
        var structField = new Field("nested", new StructType([new Field("a", Int32Type.Default, true), new Field("b", StringType.Default, true)]), true);
        var listField = new Field("items", new ListType(Int64Type.Default), true);

        using var i32 = new Int32Array.Builder().Append(1).Append(2).Append(-5).Build();
        using var i64 = new Int64Array.Builder().Append(10).AppendNull().Append(30).Build();
        using var f32 = new FloatArray.Builder().Append(1.5f).Append(2.5f).Append(3.5f).Build();
        using var f64 = new DoubleArray.Builder().Append(1.25).Append(2.25).Append(3.25).Build();
        using var flag = new BooleanArray.Builder().Append(true).Append(false).Append(true).Build();
        using var day = new Date32Array.Builder().Append(new DateOnly(2025, 1, 1)).Append(new DateOnly(2025, 1, 2)).Append(new DateOnly(2025, 1, 3)).Build();
        using var ts = new TimestampArray.Builder(tsType).Append(DateTimeOffset.UnixEpoch).Append(DateTimeOffset.UnixEpoch.AddSeconds(1)).Append(DateTimeOffset.UnixEpoch.AddSeconds(2)).Build();
        var decBuilder = new Decimal128Array.Builder(decType);
        decBuilder.Append(12.34m);
        decBuilder.Append(56.78m);
        decBuilder.Append(-0.01m);
        using var dec = decBuilder.Build();
        using var text = new StringArray.Builder().Append("alpha").Append("βγδ-long-utf8").AppendNull().Build();
        using var bin = new BinaryArray.Builder().Append(new byte[] { 1, 2, 3 }).AppendNull().Append(System.Array.Empty<byte>()).Build();
        using var childA = new Int32Array.Builder().Append(7).AppendNull().Append(9).Build();
        using var childB = new StringArray.Builder().Append("s1").Append("s2").AppendNull().Build();
        var structValid = new ArrowBuffer.BitmapBuilder().Append(true).Append(false).Append(true).Build();
        using var structure = new StructArray(structField.DataType, 3, [childA, childB], structValid, nullCount: 1);
        var listBuilder = new ListArray.Builder(Int64Type.Default);
        var listValues = (Int64Array.Builder)listBuilder.ValueBuilder;
        listBuilder.Append();
        listValues.Append(100);
        listValues.Append(200);
        listBuilder.AppendNull();
        listBuilder.Append();
        using var list = listBuilder.Build();

        var schema = new Schema(
        [
            new Field("i32", Int32Type.Default, false),
            new Field("i64", Int64Type.Default, true),
            new Field("f32", FloatType.Default, false),
            new Field("f64", DoubleType.Default, false),
            new Field("flag", BooleanType.Default, false),
            new Field("day", Date32Type.Default, false),
            new Field("ts", tsType, false),
            new Field("dec", decType, false),
            new Field("text", StringType.Default, true),
            new Field("bin", BinaryType.Default, true),
            structField,
            listField,
        ], null);

        using var batch = new RecordBatch(schema, [i32, i64, f32, f64, flag, day, ts, dec, text, bin, structure, list], 3);
        var sizer = RetainedSize.RowSizer.Create(batch);
        for (int row = 0; row < batch.Length; row++)
            Assert.Equal(RetainedSize.Row(batch, row), sizer.Row(batch, row));

        // Sliced array whose parent contains a null before the slice offset.
        using var parentNullable = new Int64Array.Builder().AppendNull().Append(11).Append(22).Build();
        var sliceSchema = new Schema([new Field("k", Int64Type.Default, true), new Field("s", StringType.Default, true)], null);
        using var sliceNonNull = new RecordBatch(sliceSchema,
            [ArrowArrayFactory.SliceShared(parentNullable, 1, 2), ArrowArrayFactory.SliceShared(text, 0, 2)], 2);
        var sliceSizer = RetainedSize.RowSizer.Create(sliceNonNull);
        for (int row = 0; row < sliceNonNull.Length; row++)
            Assert.Equal(RetainedSize.Row(sliceNonNull, row), sliceSizer.Row(sliceNonNull, row));

        // Exact 64-column boundary (bit 63 variable) and 65-column fallback.
        foreach (int width in new[] { 0, 64, 65 })
        {
            var fields = new List<Field>(width);
            var arrays = new List<IArrowArray>(width);
            for (int c = 0; c < width; c++)
            {
                if (c == width - 1)
                {
                    fields.Add(new Field($"c{c}", StringType.Default, true));
                    arrays.Add(new StringArray.Builder().Append("last-col").AppendNull().Build());
                }
                else
                {
                    fields.Add(new Field($"c{c}", Int32Type.Default, false));
                    arrays.Add(new Int32Array.Builder().Append(c).Append(c + 1).Build());
                }
            }
            using var wide = new RecordBatch(new Schema(fields, null), arrays, 2);
            var wideSizer = RetainedSize.RowSizer.Create(wide);
            for (int row = 0; row < wide.Length; row++)
                Assert.Equal(RetainedSize.Row(wide, row), wideSizer.Row(wide, row));
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void TypedCountSortMatchesExternalSortAcrossAllIntegerWidthsNullsAndSpill(bool wideKey, bool wideArg)
    {
        var path = Path.Combine(root, $"pairs_{wideKey}_{wideArg}.parquet");
        var keyType = wideKey ? (IArrowType)Int64Type.Default : Int32Type.Default;
        var argType = wideArg ? (IArrowType)Int64Type.Default : Int32Type.Default;
        var schema = new Schema([new Field("k", keyType, true), new Field("v", argType, true)], null);

        var rows = new List<(long? Key, long? Arg)>();
        long minK = wideKey ? long.MinValue : int.MinValue;
        long maxK = wideKey ? long.MaxValue : int.MaxValue;
        long minV = wideArg ? long.MinValue : int.MinValue;
        long maxV = wideArg ? long.MaxValue : int.MaxValue;
        rows.Add((null, null));
        rows.Add((null, minV));
        rows.Add((null, maxV));
        rows.Add((minK, null));
        rows.Add((maxK, minV));
        rows.Add((maxK, maxV));
        rows.Add((maxK, maxV));
        // Interleaved keys prevent partial run collapsing so uncombined count sort triggers.
        for (int round = 0; round < 6; round++)
        {
            for (int k = 0; k < 200; k++)
            {
                long? val = (k % 5 == 0) ? null : ((k + round) % 3 == 0 ? null : (long)(k * 10 + (round % 2)));
                rows.Add((k, val));
            }
        }
        // Skewed hot key with duplicates and nulls.
        for (int i = 0; i < 80; i++) rows.Add((42, i % 4 == 0 ? null : 7));

        WritePairs(path, schema, rows, wideKey, wideArg);
        var plan = JsonSerializer.SerializeToElement(new
        {
            op = "aggregate",
            input = new { op = "parquet", name = "t" },
            keys = new[] { "k" },
            metrics = new[] { new { fn = "count", column = "v", name = "c" } }
        });
        var sources = new Dictionary<string, string> { ["t"] = path };

        var expected = rows
            .GroupBy(r => r.Key)
            .OrderBy(g => g.Key.HasValue ? 1 : 0)
            .ThenBy(g => g.Key)
            .Select(g => (g.Key, (long)g.Count(r => r.Arg.HasValue)))
            .ToList();

        QueryMetrics? metrics = null;
        var spillOptions = new EngineOptions(
            BatchSize: 64,
            MaxStateRows: 128,
            MaxMemoryBytes: 4 << 20,
            MaxSpillBytes: 64 << 20,
            SpillDirectory: Spill)
        {
            AdaptiveAggregation = false,
            PartialAggregation = false,
        };

        var actual = ReadCounts(QueryEngine.Bind(plan, sources, spillOptions, m => metrics = m));
        Assert.Equal(expected, actual);
        Assert.NotNull(metrics);
        Assert.True(metrics.IntegerPairSortRows >= rows.Count);
        Assert.True(metrics.SpillRuns > 0);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        if (Directory.Exists(Spill)) Assert.Empty(Directory.EnumerateFileSystemEntries(Spill));

        // Compare against generic ExternalSort fallback (MaxStateRows < 64 disables IntegerPairSort).
        var genericOptions = spillOptions with { MaxStateRows = 32 };
        Assert.Equal(expected, ReadCounts(QueryEngine.Bind(plan, sources, genericOptions)));
    }

    [Fact]
    public void TypedCountSortHonorsQuotaCancellationAndEarlyDisposal()
    {
        var path = Path.Combine(root, "guard.parquet");
        var schema = new Schema([new Field("k", Int64Type.Default, true), new Field("v", Int64Type.Default, true)], null);
        var rows = Enumerable.Range(0, 1000).Select(i => ((long?)(i % 300), (long?)(i % 2 == 0 ? i : null))).ToList();
        WritePairs(path, schema, rows, wideKey: true, wideArg: true);
        var plan = JsonSerializer.SerializeToElement(new
        {
            op = "aggregate",
            input = new { op = "parquet", name = "t" },
            keys = new[] { "k" },
            metrics = new[] { new { fn = "count", column = "v", name = "c" } }
        });
        var sources = new Dictionary<string, string> { ["t"] = path };

        QueryMetrics? quotaMetrics = null;
        var tightSpill = new EngineOptions(
            BatchSize: 64, MaxStateRows: 128, MaxMemoryBytes: 4 << 20, MaxSpillBytes: 512,
            SpillDirectory: Spill)
        {
            AdaptiveAggregation = false,
            PartialAggregation = false,
        };
        Assert.Throws<StateLimitException>(() => ReadCounts(QueryEngine.Bind(plan, sources, tightSpill, m => quotaMetrics = m)));
        Assert.NotNull(quotaMetrics);
        Assert.Equal(0, quotaMetrics.CurrentMemoryBytes);
        Assert.Equal(0, quotaMetrics.CurrentSpillBytes);
        if (Directory.Exists(Spill)) Assert.Empty(Directory.EnumerateFileSystemEntries(Spill));

        QueryMetrics? cancelMetrics = null;
        var normalSpill = tightSpill with { MaxSpillBytes = 64 << 20 };
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        Assert.ThrowsAny<OperationCanceledException>(() =>
        {
            foreach (var batch in QueryEngine.Bind(plan, sources, normalSpill, m => cancelMetrics = m).Read(cts.Token))
                batch.Dispose();
        });
        Assert.NotNull(cancelMetrics);
        Assert.Equal(0, cancelMetrics.CurrentMemoryBytes);
        Assert.Equal(0, cancelMetrics.CurrentSpillBytes);
        if (Directory.Exists(Spill)) Assert.Empty(Directory.EnumerateFileSystemEntries(Spill));

        QueryMetrics? earlyMetrics = null;
        using (var enumerator = QueryEngine.Bind(plan, sources, normalSpill, m => earlyMetrics = m).Read(CancellationToken.None).GetEnumerator())
        {
            Assert.True(enumerator.MoveNext());
            enumerator.Current.Dispose();
        }
        Assert.NotNull(earlyMetrics);
        Assert.Equal(0, earlyMetrics.CurrentMemoryBytes);
        Assert.Equal(0, earlyMetrics.CurrentSpillBytes);
        if (Directory.Exists(Spill)) Assert.Empty(Directory.EnumerateFileSystemEntries(Spill));
    }

    private static void WritePairs(string path, Schema schema, List<(long? Key, long? Arg)> rows, bool wideKey, bool wideArg)
    {
        IArrowArray keys;
        if (wideKey)
        {
            var b = new Int64Array.Builder();
            foreach (var (k, _) in rows) b.Append(k);
            keys = b.Build();
        }
        else
        {
            var b = new Int32Array.Builder();
            foreach (var (k, _) in rows) b.Append(k.HasValue ? checked((int)k.Value) : null);
            keys = b.Build();
        }
        IArrowArray args;
        if (wideArg)
        {
            var b = new Int64Array.Builder();
            foreach (var (_, v) in rows) b.Append(v);
            args = b.Build();
        }
        else
        {
            var b = new Int32Array.Builder();
            foreach (var (_, v) in rows) b.Append(v.HasValue ? checked((int)v.Value) : null);
            args = b.Build();
        }
        using var batch = new RecordBatch(schema, [keys, args], rows.Count);
        using var writer = new FileWriter(path, schema);
        writer.WriteRecordBatch(batch);
        writer.Close();
    }

    private static List<(long? Key, long Count)> ReadCounts(Relation relation)
    {
        var result = new List<(long?, long)>();
        foreach (var batch in relation.Read(CancellationToken.None))
        {
            using (batch)
            {
                var keys = batch.Column(0);
                var counts = (Int64Array)batch.Column(1);
                for (int i = 0; i < batch.Length; i++)
                {
                    long? k = keys is Int64Array longs ? longs.GetValue(i) : ((Int32Array)keys).GetValue(i);
                    result.Add((k, counts.GetValue(i)!.Value));
                }
            }
        }
        return result;
    }
}
