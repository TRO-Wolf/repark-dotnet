using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp;
using ParquetSharp.Arrow;
using Xunit;

namespace QEngine.Tests;

public sealed class ParquetKeyRangeTests : IDisposable
{
    private readonly string directory = Directory.CreateTempSubdirectory("qengine-key-ranges-").FullName;
    private string PathName => Path.Combine(directory, "data.parquet");

    private static void Write(string path, long?[][] groups, bool wide = false, bool stats = true)
    {
        var schema = new Schema([new Field("payload", StringType.Default, false),
            new Field("key", wide ? Int64Type.Default : Int32Type.Default, true)],
            new Dictionary<string, string> { ["owner"] = "range-test" });
        using var builder = new WriterPropertiesBuilder();
        if (!stats) builder.DisableStatistics();
        using var properties = builder.Build();
        using var writer = new FileWriter(path, schema, properties);
        foreach (var values in groups)
        {
            writer.NewRowGroup();
            using var payload = new StringArray.Builder().AppendRange(values.Select(value => $"v-{value}")).Build();
            IArrowArray keys;
            if (wide)
            {
                var numbers = new Int64Array.Builder();
                foreach (var value in values) if (value is { } number) numbers.Append(number); else numbers.AppendNull();
                keys = numbers.Build();
            }
            else
            {
                var numbers = new Int32Array.Builder();
                foreach (var value in values) if (value is { } number) numbers.Append((int)number); else numbers.AppendNull();
                keys = numbers.Build();
            }
            using (keys)
            {
                writer.WriteColumnChunk(payload);
                writer.WriteColumnChunk(keys);
            }
        }
    }

    private static IEnumerable<RecordBatch> Ranges(Relation input, int ordinal, List<List<long?>> values,
        CancellationToken token, Action<int>? next = null)
    {
        foreach (var part in input.KeyRanges!(ordinal, token))
        {
            Assert.True(QueryEngine.SchemaMatches(input.Schema, part.Schema));
            next?.Invoke(values.Count);
            var segment = new List<long?>();
            values.Add(segment);
            foreach (var batch in part.Read(token))
            {
                for (int row = 0; row < batch.Length; row++)
                    segment.Add(batch.Column(ordinal) switch
                    {
                        Int32Array numbers => numbers.GetValue(row),
                        Int64Array numbers => numbers.GetValue(row),
                        _ => throw new InvalidOperationException()
                    });
                yield return batch;
            }
        }
    }

    private static QueryMetrics Drain(Relation input, List<List<long?>> values, int ordinal = 1,
        CancellationToken token = default, Action<int>? next = null, int maxBatch = 2)
    {
        QueryMetrics? metrics = null;
        var plan = new Relation(input.Schema, cancellation => Ranges(input, ordinal, values, cancellation, next));
        foreach (var batch in QueryResources.Execute(plan, new EngineOptions(BatchSize: maxBatch), token, m => metrics = m))
            using (batch) Assert.InRange(batch.Length, 1, maxBatch);
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        return metrics;
    }

    [Theory]
    [InlineData(false, 1, false)]
    [InlineData(false, 3, false)]
    [InlineData(false, 3, true)]
    [InlineData(true, 1, true)]
    public void NullableSignedKeysSplitWithoutAssumingRowsAreSorted(bool wide, int parallelism, bool coalesce)
    {
        long offset = wide ? (long)int.MaxValue * 3 : -50;
        long?[][] groups = [[offset + 3, offset, offset + 2], [offset + 9, offset + 4, offset + 8],
            [offset + 15, offset + 10], [offset + 30, offset + 20]];
        Write(PathName, groups, wide);
        var input = ParquetScan.Bind(PathName, null, null, 2, parallelism: parallelism, coalesce: coalesce);
        var parts = new List<List<long?>>();
        var metrics = Drain(input, parts);
        Assert.Equal(groups.SelectMany(group => group), parts.SelectMany(part => part));
        Assert.Equal(2, parts.Count);
        for (int i = 1; i < parts.Count; i++) Assert.True(parts[i - 1].Max() < parts[i].Min());
        Assert.Equal(4, metrics.ParquetRowGroupsRead);
        Assert.Equal(8, metrics.ParquetColumnChunksRead);
        Assert.Equal(0, metrics.ParquetRowGroupsSkipped);
        Assert.InRange(metrics.MaxParquetReadersPerScan, 1, parallelism);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public void UnsafeProofsUseOneNormalScan(int kind)
    {
        long?[][] groups = kind switch
        {
            0 => [[0, 100], [5, 6], [7, 8]], // adjacent gap hides the first maximum
            1 => [[10, 11], [0, 20], [21, 30]], // minima decrease, although maxima increase
            2 => [[0, 1], [2, null], [4, 5]],
            _ => [[0, 1], [2, 3], [4, 5]]
        };
        Write(PathName, groups, stats: kind != 3);
        var input = ParquetScan.Bind(PathName, null, null, 2, parallelism: 2);
        var parts = new List<List<long?>>();
        var metrics = Drain(input, parts);
        Assert.Single(parts);
        Assert.Equal(groups.SelectMany(group => group), parts[0]);
        Assert.Equal(3, metrics.ParquetRowGroupsRead);
    }

    [Fact]
    public void EqualEdgesStayTogetherAndTheOnlyEarlyGapStillSplits()
    {
        long?[][] groups = [[-10], [0, 2], [2, 3], [3, 4], [4, 5], [5, 6]];
        Write(PathName, groups);
        var parts = new List<List<long?>>();
        Drain(ParquetScan.Bind(PathName, null, null, 2), parts);
        Assert.Equal(2, parts.Count);
        Assert.Equal(new long?[] { -10 }, parts[0]);
        Assert.Equal(groups.Skip(1).SelectMany(group => group), parts[1]);
    }

    [Fact]
    public void PruningAndSelectedOrdinalsKeepPhysicalColumnsAndCounts()
    {
        long?[][] groups = [[0, 1], [2, 3], [4, 5], [6, 7]];
        Write(PathName, groups);
        var predicate = JsonSerializer.SerializeToElement(new
        {
            op = "ge", left = new { col = "key" }, right = new { lit = 4 }
        });
        var input = ParquetScan.Bind(PathName, ["key"], predicate, 2, parallelism: 3);
        var parts = new List<List<long?>>();
        var metrics = Drain(input, parts, ordinal: 0);
        Assert.Equal(new long?[] { 4, 5, 6, 7 }, parts.SelectMany(part => part));
        Assert.Equal(2, metrics.ParquetRowGroupsRead);
        Assert.Equal(2, metrics.ParquetRowGroupsSkipped);
        Assert.Equal(2, metrics.ParquetColumnChunksRead);
    }

    [Fact]
    public void ReplacementAfterFooterProofKeepsOneFileVersionAndReexecutionRefreshesIt()
    {
        if (OperatingSystem.IsWindows()) return;
        long?[][] groups = [[0, 1], [2, 3], [4, 5], [6, 7]];
        Write(PathName, groups);
        string replacement = Path.Combine(directory, "new.parquet");
        Write(replacement, groups.Select(group => group.Select(value => value + 100).ToArray()).ToArray());
        var input = ParquetScan.Bind(PathName, null, null, 2, parallelism: 3);
        var parts = new List<List<long?>>();
        Drain(input, parts, next: index => { if (index == 0) File.Move(replacement, PathName, true); });
        Assert.Equal(groups.SelectMany(group => group), parts.SelectMany(part => part));
        parts.Clear();
        Drain(input, parts);
        Assert.Equal(Enumerable.Range(100, 8).Select(value => (long?)value), parts.SelectMany(part => part));
    }

    [Fact]
    public void CancellationAndEarlyDisposalCloseSegmentReadersAndProofScratch()
    {
        Write(PathName, [[0, 1, 2], [3, 4, 5], [6, 7, 8], [9, 10, 11]]);
        var input = ParquetScan.Bind(PathName, null, null, 2, parallelism: 3);
        var parts = new List<List<long?>>();
        QueryMetrics? metrics = null;
        using var cancel = new CancellationTokenSource();
        var plan = new Relation(input.Schema, token => Ranges(input, 1, parts, token));
        using (var batches = QueryResources.Execute(plan, new EngineOptions(), cancel.Token, m => metrics = m).GetEnumerator())
        {
            Assert.True(batches.MoveNext());
            using var first = batches.Current;
            cancel.Cancel();
            Assert.Throws<OperationCanceledException>(() => batches.MoveNext());
            Assert.Equal(0, ((Int32Array)first.Column(1)).GetValue(0));
        }
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        parts.Clear();
        var early = QueryResources.Execute(plan, new EngineOptions(), default, m => metrics = m).GetEnumerator();
        Assert.True(early.MoveNext());
        using (var first = early.Current)
        {
            early.Dispose();
            Assert.Equal(0, ((Int32Array)first.Column(1)).GetValue(0));
        }
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        parts.Clear();
        Drain(input, parts);
        Assert.Equal(12, parts.Sum(part => part.Count));
    }

    [Fact]
    public void EmptyGroupsDoNotCreateFalseKeyBounds()
    {
        Write(PathName, [[], [1, 0], [], [3, 2], []]);
        var parts = new List<List<long?>>();
        var metrics = Drain(ParquetScan.Bind(PathName, null, null, 2), parts);
        Assert.Equal(new long?[] { 1, 0, 3, 2 }, parts.SelectMany(part => part));
        Assert.Equal(2, parts.Count);
        Assert.Equal(5, metrics.ParquetRowGroupsRead);
    }

    [Fact]
    public void UnselectedNestedFieldsDoNotConfuseTheSelectedPhysicalLeaf()
    {
        var fields = new[] { new Field("a", Int32Type.Default, false), new Field("b", Int32Type.Default, false) };
        var nested = new StructType(fields);
        var schema = new Schema([new Field("nested", nested, false), new Field("key", Int32Type.Default, true)], null);
        const int rows = 12;
        Int32Array Numbers() => new Int32Array.Builder().AppendRange(Enumerable.Range(0, rows)).Build();
        using (var writer = new FileWriter(PathName, schema))
        using (var batch = new RecordBatch(schema, [
            new StructArray(nested, rows, [Numbers(), Numbers()], ArrowBuffer.Empty), Numbers()], rows))
            writer.WriteRecordBatch(batch, 3);
        var parts = new List<List<long?>>();
        var metrics = Drain(ParquetScan.Bind(PathName, ["key"], null, 2), parts, ordinal: 0);
        Assert.Equal(2, parts.Count);
        Assert.Equal(Enumerable.Range(0, rows).Select(value => (long?)value), parts.SelectMany(part => part));
        Assert.Equal(4, metrics.ParquetColumnChunksRead);
    }

    [Fact]
    public void ProofScratchThatDoesNotFitTheBudgetFallsBackAndReleasesItsAccount()
    {
        Write(PathName, [[0, 1], [2, 3], [4, 5], [6, 7]]);
        var input = ParquetScan.Bind(PathName, null, null, 2);
        var values = new List<List<long?>>();
        QueryMetrics? metrics = null;
        var plan = new Relation(input.Schema, token => Ranges(input, 1, values, token));
        foreach (var batch in QueryResources.Execute(plan, new EngineOptions(MaxMemoryBytes: 1), default, m => metrics = m))
            batch.Dispose();
        Assert.Single(values);
        Assert.Equal(8, values[0].Count);
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        Assert.Equal(0, metrics.PeakMemoryBytes);
    }

    [Fact]
    public void SegmentsAreScopedToTheOuterEnumerationAndCanOnlyBeReadOnce()
    {
        Write(PathName, [[0, 1], [2, 3], [4, 5], [6, 7]]);
        var input = ParquetScan.Bind(PathName, null, null, 2);
        Relation? stale = null;
        var plan = new Relation(input.Schema, Read);
        foreach (var batch in QueryResources.Execute(plan, new EngineOptions(), default, null)) batch.Dispose();
        Assert.NotNull(stale);
        using var expired = stale.Read(default).GetEnumerator();
        Assert.Throws<ObjectDisposedException>(() => expired.MoveNext());

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            foreach (var part in input.KeyRanges!(1, token))
            {
                stale = part;
                foreach (var batch in part.Read(token)) yield return batch;
                using var duplicate = part.Read(token).GetEnumerator();
                Assert.Throws<InvalidOperationException>(() => duplicate.MoveNext());
            }
        }
    }

    [Fact]
    public void ManyLegalGroupsFormBoundedUsefulSegments()
    {
        const int groupRows = 32768;
        const int groupCount = 16;
        long?[][] groups = Enumerable.Range(0, groupCount)
            .Select(group => Enumerable.Range(group * groupRows, groupRows).Select(value => (long?)value).ToArray()).ToArray();
        Write(PathName, groups);
        var parts = new List<List<long?>>();
        var metrics = Drain(ParquetScan.Bind(PathName, ["key"], null, 8192, parallelism: 4, coalesce: true),
            parts, ordinal: 0, maxBatch: 8192);
        Assert.Equal(new[] { 196608, 196608, 131072 }, parts.Select(part => part.Count));
        Assert.Equal(groupCount, metrics.ParquetRowGroupsRead);
        Assert.Equal(groupCount, metrics.ParquetColumnChunksRead);
    }

    public void Dispose() => Directory.Delete(directory, true);
}
