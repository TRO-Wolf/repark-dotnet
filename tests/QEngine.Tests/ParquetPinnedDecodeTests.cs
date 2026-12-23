using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using Xunit;

namespace QEngine.Tests;

public sealed class ParquetPinnedDecodeTests : IDisposable
{
    private const int BatchRows = 8192, GroupRows = 32769, Rows = 4 * GroupRows + 11;
    private static readonly Decimal128Type QuantityType = new(38, 2), PriceType = new(20, 2);
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-pinned-decode-");
    private string Source => Path.Combine(root.FullName, "lines.parquet");

    [Theory]
    [InlineData(2, -1)]
    [InlineData(4, -1)]
    [InlineData(2, 0)]
    [InlineData(4, 0)]
    public void ExhaustivePinnedDecimalProjectionsReducePullsAndKeepLogicalOrder(int readers, int ordinal)
    {
        Write(Source);
        var options = Options(readers) with { BufferParquetInput = true };
        var candidate = Drain(Pinned(options, ordinal: ordinal), options);
        var control = Drain(Pinned(options, ordinal: ordinal, verifyRows: true), options);

        Assert.Equal(control.Values, candidate.Values);
        Assert.Equal(Expected(), candidate.Values);
        Assert.Equal(control.Batches, candidate.Batches);
        Assert.All(candidate.Batches, size => Assert.InRange(size, 1, BatchRows));
        Assert.True(candidate.Metrics.ParquetDecoderCalls < control.Metrics.ParquetDecoderCalls);
        Assert.True(candidate.Metrics.ParquetDecoderBatches < control.Metrics.ParquetDecoderBatches);
        Assert.True(candidate.Metrics.MaxParquetDecoderBatchRows > BatchRows);
        Assert.Equal(ParquetParallelScan.InputBufferSize, candidate.Metrics.MaxParquetInputBufferBytes);
        Assert.Equal(0, control.Metrics.MaxParquetInputBufferBytes);
        Assert.Equal(candidate.Metrics.MaxParquetReadersPerScan, candidate.Metrics.ParquetInputProfiledReaders);
        Assert.True(candidate.Metrics.ParquetInputReadCalls > 0);
        Assert.True(candidate.Metrics.ParquetInputReadBytes > 0);
        Assert.True(candidate.Metrics.ParquetReaderPoolAllocations > 0);
        Assert.True(candidate.Metrics.PeakParquetReaderPoolBytes > 0);
        Assert.True(candidate.Metrics.ParquetReaderPoolAllocatedBytes >= candidate.Metrics.PeakParquetReaderPoolBytes);
        Assert.Equal(0, candidate.Metrics.CurrentParquetReaderPoolBytes);
        Assert.True(candidate.Metrics.MaxParquetInputReadBytes > 0);
        Assert.True(candidate.Metrics.MaxParquetInputReadRequestBytes >= candidate.Metrics.MaxParquetInputReadBytes);
        AssertNoInputProfile(control.Metrics);
        Assert.Equal(BatchRows, control.Metrics.MaxParquetDecoderBatchRows);
        Assert.True(candidate.Metrics.ParquetSlicedParents > 0);
        Assert.Equal(1, candidate.Metrics.PeakParquetSlicedParents);
        Assert.True(candidate.Metrics.PeakParquetSlicedParentBytes >= (long)BatchRows * (sizeof(int) + 32));
        Assert.Equal(0, candidate.Metrics.CurrentParquetSlicedParentBytes);
        Assert.Equal(0, control.Metrics.ParquetSlicedParents);
        Assert.Equal(0, control.Metrics.PeakParquetSlicedParentBytes);
        Assert.Equal(candidate.Metrics.ParquetDecoderBatches, candidate.Metrics.ParquetQueuedBatches);
        Assert.True(candidate.Metrics.PeakParquetQueuedBytes > 0);
        Assert.True(candidate.Metrics.ParquetQueuedBytes >= candidate.Metrics.PeakParquetQueuedBytes);
        Assert.InRange(candidate.Metrics.PeakParquetQueuedBatches, 1, readers);
        Assert.Equal(Rows, candidate.Metrics.ParquetDecoderRows);
        Assert.Equal(control.Metrics.ParquetDecoderRows, candidate.Metrics.ParquetDecoderRows);
        Assert.Equal(control.Metrics.ParquetColumnChunksRead, candidate.Metrics.ParquetColumnChunksRead);
        Assert.Equal(15, candidate.Metrics.ParquetColumnChunksRead);
        Assert.Equal(5, candidate.Metrics.ParquetRowGroupsRead);
    }

    [Fact]
    public void RepeatedAggregateProjectionsReachPinnedDecodeAfterAdaptiveCacheRefusal()
    {
        Write(Source, repeatedKeys: true);
        object Aggregate(bool wide) => new
        {
            op = "aggregate", input = new { op = "parquet", name = "lines" }, keys = new[] { "id" },
            metrics = new[]
            {
                new { fn = "sum", column = wide ? "price" : "quantity", name = "total" },
                new { fn = "count", column = "quantity", name = "items" }
            }
        };
        // Align the decimal output types while preserving the two source
        // projections used by Q17: key + quantity, and key + quantity + price.
        object Project(bool wide) => new
        {
            op = "project", input = Aggregate(wide), columns = new[]
            {
                new { name = "id", expr = JsonSerializer.SerializeToElement(new { col = "id" }) },
                new { name = "items", expr = JsonSerializer.SerializeToElement(new { col = "items" }) }
            }
        };
        // Retain total in the aggregate itself; the planner binds its complete
        // input before this projection drops it from the union output.
        var node = JsonSerializer.SerializeToElement(new { op = "union", left = Project(false), right = Project(true) });
        var options = Options(2) with { MaxStateRows = 64 };
        QueryMetrics? metrics = null;
        var relation = QueryEngine.Bind(node, new Dictionary<string, string> { ["lines"] = Source }, options,
            value => metrics = value);
        var actual = new List<(int, long)>();
        foreach (var batch in relation.Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++)
                    actual.Add((((Int32Array)batch.Column(0)).GetValue(row)!.Value,
                        ((Int64Array)batch.Column(1)).GetValue(row)!.Value));

        var expected = Enumerable.Range(0, Rows).GroupBy(row => row % 13)
            .Select(group => (group.Key, group.LongCount(row => Quantity(row) is not null))).OrderBy(row => row.Key).ToArray();
        Assert.Equal(expected.Concat(expected), actual.Take(13).OrderBy(row => row.Item1)
            .Concat(actual.Skip(13).OrderBy(row => row.Item1)));
        Assert.True(metrics!.MaxParquetDecoderBatchRows > BatchRows);
        Assert.Equal(2L * Rows, metrics.ParquetDecoderRows);
        Assert.Equal(0, metrics.ParquetPageReuseRows);
        Assert.True(metrics.ParquetPageCacheBypasses >= 1);
        AssertClean(metrics);
    }

    [Theory]
    [InlineData(0)] // restricted headroom
    [InlineData(1)] // serial reader
    [InlineData(2)] // non-exhaustive consumer
    [InlineData(3)] // variable-width projection
    public void IneligiblePinnedReadsKeepOrdinaryPhysicalBatches(int reason)
    {
        Write(Source);
        var options = Options(reason == 1 ? 1 : 2) with
        {
            MaxMemoryBytes = reason == 0 ? 1L << 20 : 256L << 20
        };
        var actual = Drain(Pinned(options, coalesce: reason != 2, includeTag: reason == 3), options);
        Assert.Equal(Expected(), actual.Values);
        Assert.Equal(BatchRows, actual.Metrics.MaxParquetDecoderBatchRows);
        Assert.Equal(Rows, actual.Metrics.ParquetDecoderRows);
        AssertNoInputProfile(actual.Metrics);
    }

    [Fact]
    public void UnprofiledEnlargedPinnedInputsDoNotCollectInputReads()
    {
        Write(Source);
        var options = Options(2) with { ProfileOperators = false, BufferParquetInput = true };
        var actual = Drain(Pinned(options), options);

        Assert.Equal(Expected(), actual.Values);
        Assert.Equal(ParquetParallelScan.InputBufferSize, actual.Metrics.MaxParquetInputBufferBytes);
        AssertNoInputProfile(actual.Metrics);
        Assert.Equal(0, actual.Metrics.ParquetQueuedBatches);
        Assert.Equal(0, actual.Metrics.ParquetQueuedBytes);
        Assert.Equal(0, actual.Metrics.PeakParquetQueuedBatches);
        Assert.Equal(0, actual.Metrics.PeakParquetQueuedBytes);
    }

    [Fact]
    public void PrunedGroupsAndReplayedSuffixKeepPhysicalOffsets()
    {
        Write(Source);
        var options = Options(2);
        var predicate = JsonSerializer.SerializeToElement(new
        {
            op = "ge", left = new { col = "id" }, right = new { lit = 2 * GroupRows }
        });
        var pruned = Drain(Pinned(options, predicate: predicate), options);
        Assert.Equal(Expected().Skip(2 * GroupRows), pruned.Values);
        Assert.Equal(2, pruned.Metrics.ParquetRowGroupsSkipped);
        Assert.Equal(BatchRows, pruned.Metrics.MaxParquetDecoderBatchRows);

        var suffix = Drain(Pinned(options, skipGroups: 1), options);
        Assert.Equal(Expected().Skip(GroupRows), suffix.Values);
        Assert.Equal(Rows - GroupRows, suffix.Metrics.ParquetDecoderRows);
        Assert.Equal(4, suffix.Metrics.ParquetRowGroupsRead);
        Assert.True(suffix.Metrics.MaxParquetDecoderBatchRows > BatchRows);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void EarlyCloseAndCancellationPreserveReturnedViews(bool cancelRead)
    {
        Write(Source);
        var options = Options(2);
        using var cancel = new CancellationTokenSource();
        QueryMetrics? metrics = null;
        using var reader = QueryResources.Execute(Pinned(options), options, cancel.Token, value => metrics = value).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var retained = reader.Current;
        if (cancelRead)
        {
            cancel.Cancel();
            Assert.Throws<OperationCanceledException>(() => reader.MoveNext());
        }
        else reader.Dispose();

        Assert.Equal(Expected().Take(BatchRows), Values(retained));
        AssertClean(metrics!);
        Assert.True(metrics!.MaxParquetDecoderBatchRows > BatchRows);
        Assert.Equal(2, metrics.ParquetInputProfiledReaders);
        Assert.True(metrics.ParquetInputReadCalls > 0);
        Assert.True(metrics.ParquetInputReadBytes > 0);
        Assert.Equal(1, metrics.ParquetSlicedParents);
        Assert.True(metrics.PeakParquetSlicedParentBytes > 0);
        Assert.Equal(metrics.PeakParquetSlicedParentBytes, metrics.CurrentParquetSlicedParentBytes);
        Assert.True(metrics.ParquetQueuedBatches > 0);
        Assert.Equal(0, metrics.CurrentParquetQueuedBatches);
        Assert.Equal(0, metrics.CurrentParquetQueuedBytes);
    }

    [Fact]
    public void AShortRetainedSliceAccountsForItsWholePhysicalParent()
    {
        Write(Source);
        var options = Options(2);
        QueryMetrics? metrics = null;
        using var reader = QueryResources.Execute(Pinned(options, narrow: true), options, default,
            value => metrics = value).GetEnumerator();
        for (int batch = 0; batch < 4; batch++)
        {
            Assert.True(reader.MoveNext());
            reader.Current.Dispose();
        }
        Assert.True(reader.MoveNext());
        using var retained = reader.Current;
        Assert.Equal(1, retained.Length);
        var source = Assert.IsAssignableFrom<ISourceView>(retained).Source;
        Assert.NotNull(source);
        Assert.Equal(GroupRows, source.Length);
        Assert.True(new RetainedSize.BatchTracker().Add(retained) >= (long)GroupRows * (sizeof(int) + 16));
        long bytes = source.Arrays.Sum(column => column.Data.Buffers.Sum(buffer => (long)buffer.Length));
        // Retain the single-row tail while the driver slices the next group.
        Assert.True(reader.MoveNext());
        using (var next = reader.Current)
        {
            var second = Assert.IsAssignableFrom<ISourceView>(next).Source!;
            Assert.NotSame(source, second);
            long other = second.Arrays.Sum(column => column.Data.Buffers.Sum(buffer => (long)buffer.Length));
            reader.Dispose();
            Assert.Equal(2, metrics!.PeakParquetSlicedParents);
            Assert.Equal(bytes + other, metrics.PeakParquetSlicedParentBytes);
            Assert.Equal(bytes + other, metrics.CurrentParquetSlicedParentBytes);
        }
        Assert.Equal(GroupRows - 1, ((Int32Array)retained.Column(0)).GetValue(0));
        Assert.Equal(Quantity(GroupRows - 1), DecimalMath.Read((Decimal128Array)retained.Column(1), 0));
        AssertClean(metrics!);
    }

    [Fact]
    public async Task ParentProfileDropsBytesOnlyWhenTheLastViewIsReleased()
    {
        var profile = new ParquetParentProfile();
        var column = new Int32Array.Builder().AppendRange([1, 2, 3]).Build();
        var schema = new Schema([new Field("id", Int32Type.Default, false)], null);
        var owner = profile.Own(new RecordBatch(schema, [column], 3));
        var first = owner.Slice(0, 1);
        using var last = owner.Slice(2, 1);
        owner.Dispose();
        await Task.Run(first.Dispose);
        first.Dispose();
        Assert.Equal(1, profile.Batches);
        Assert.True(profile.LiveBytes >= 3 * sizeof(int));
        Assert.Equal(profile.PeakBytes, profile.LiveBytes);
        Assert.Equal(3, ((Int32Array)last.Column(0)).GetValue(0));
        await Task.Run(last.Dispose);
        Assert.Equal(0, profile.LiveBytes);
    }

    [Fact]
    public void EnlargedReadersKeepThePinnedFileWhenThePathIsReplaced()
    {
        if (OperatingSystem.IsWindows()) return;
        Write(Source);
        string replacement = Path.Combine(root.FullName, "replacement.parquet");
        Write(replacement, offset: Rows);
        var options = Options(2);
        var actual = Drain(Pinned(options, beforeRead: () => File.Move(replacement, Source, true)), options);
        Assert.Equal(Expected(), actual.Values);
        Assert.True(actual.Metrics.MaxParquetDecoderBatchRows > BatchRows);
        var refreshed = Drain(Pinned(options), options);
        Assert.Equal(Expected(Rows), refreshed.Values);
    }

    private Relation Pinned(EngineOptions options, int ordinal = -1, bool coalesce = true, bool verifyRows = false,
        bool includeTag = false, bool narrow = false, JsonElement? predicate = null, int skipGroups = 0,
        Action? beforeRead = null)
    {
        var required = new HashSet<string> { "id", "quantity" };
        if (!narrow) required.Add("price");
        if (includeTag) required.Add("tag");
        var input = ParquetScan.Bind(Source, required, null, BatchRows);
        return new Relation(input.Schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            using var handle = File.OpenHandle(Source, FileMode.Open, FileAccess.Read, FileShare.Read, FileOptions.RandomAccess);
            bool started = false;
            foreach (var part in ParquetScan.PinnedRanges(Source, handle, input.Schema, predicate, options, coalesce,
                ordinal, token, skipGroups, verifyRows))
            {
                if (!started) { started = true; beforeRead?.Invoke(); }
                foreach (var batch in part.Read(token)) yield return batch;
            }
        }
    }

    private static EngineOptions Options(int readers) => new(BatchSize: BatchRows)
    {
        ParquetParallelism = readers, ProfileOperators = true
    };

    private static (List<(int, Int128?, Int128?)> Values, List<int> Batches, QueryMetrics Metrics)
        Drain(Relation relation, EngineOptions options)
    {
        QueryMetrics? metrics = null;
        var values = new List<(int, Int128?, Int128?)>();
        var batches = new List<int>();
        foreach (var batch in QueryResources.Execute(relation, options, default, value => metrics = value))
            using (batch)
            {
                batches.Add(batch.Length);
                values.AddRange(Values(batch));
            }
        AssertClean(metrics!);
        return (values, batches, metrics!);
    }

    private static IEnumerable<(int, Int128?, Int128?)> Values(RecordBatch batch)
    {
        for (int row = 0; row < batch.Length; row++)
            yield return (((Int32Array)batch.Column(0)).GetValue(row)!.Value,
                DecimalMath.Read((Decimal128Array)batch.Column(1), row),
                batch.ColumnCount > 2 ? DecimalMath.Read((Decimal128Array)batch.Column(2), row) : null);
    }

    private static IEnumerable<(int, Int128?, Int128?)> Expected(int offset = 0) =>
        Enumerable.Range(offset, Rows).Select(row => (row, Quantity(row), Price(row)));

    private static Int128? Quantity(int row) => row % 7 == 0 ? null : ((Int128)1 << 80) + row;
    private static Int128? Price(int row) => row % 11 == 0 ? null : row * 130L;

    private static void Write(string path, int offset = 0, bool repeatedKeys = false)
    {
        var schema = new Schema([new Field("id", Int32Type.Default, false),
            new Field("quantity", QuantityType, true), new Field("price", PriceType, true),
            new Field("tag", StringType.Default, false)], null);
        var quantities = new Decimal128Array.Builder(QuantityType);
        var prices = new Decimal128Array.Builder(PriceType);
        for (int row = offset; row < offset + Rows; row++)
        {
            if (Quantity(row) is { } quantity) DecimalMath.Append(quantities, quantity); else quantities.AppendNull();
            if (Price(row) is { } price) DecimalMath.Append(prices, price); else prices.AppendNull();
        }
        using var writer = new FileWriter(path, schema);
        using var batch = new RecordBatch(schema, [
            new Int32Array.Builder().AppendRange(Enumerable.Range(offset, Rows).Select(row => repeatedKeys ? row % 13 : row)).Build(),
            quantities.Build(), prices.Build(),
            new StringArray.Builder().AppendRange(Enumerable.Repeat("unprojected", Rows)).Build()], Rows);
        writer.WriteRecordBatch(batch, GroupRows);
    }

    private static void AssertClean(QueryMetrics metrics)
    {
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Equal(0, metrics.CurrentParquetQueuedBatches);
        Assert.Equal(0, metrics.CurrentParquetQueuedBytes);
    }

    private static void AssertNoInputProfile(QueryMetrics metrics)
    {
        Assert.Equal(0, metrics.ParquetReaderPoolAllocations);
        Assert.Equal(0, metrics.ParquetReaderPoolAllocatedBytes);
        Assert.Equal(0, metrics.PeakParquetReaderPoolBytes);
        Assert.Equal(0, metrics.CurrentParquetReaderPoolBytes);
        Assert.Equal(0, metrics.ParquetInputProfiledReaders);
        Assert.Equal(0, metrics.ParquetInputReadCalls);
        Assert.Equal(0, metrics.ParquetInputReadBytes);
        Assert.Equal(0, metrics.MaxParquetInputReadRequestBytes);
        Assert.Equal(0, metrics.MaxParquetInputReadBytes);
    }

    public void Dispose() => root.Delete(recursive: true);
}
