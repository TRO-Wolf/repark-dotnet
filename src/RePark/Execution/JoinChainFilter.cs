using Apache.Arrow;

namespace RePark;

// Intersect a scan's completed predicate selection with membership in place.
// A hit still needs the exact join for collisions and duplicate expansion.
internal readonly record struct ProbeSelection(int Ordinal,
    Func<IArrowArray, int[], int, CancellationToken, int> Select)
{
    // A draining consumer can also test a completed group before it is
    // staged as an Arrow row. This predicate never marks a join match.
    internal Func<long, bool>? ContainsInteger { get; init; }
}

// Each job gets the same read-only view of a completed integer index.
// Only the driver publishes counters. Reader jobs have no ambient query.
internal readonly record struct PayloadProbe(int Ordinal, Func<IArrowArray, int[], CancellationToken, int> Select);

// One physical join borrows a completed index only while pulling its probe.
// Selection can also borrow the spill Bloom filter before partition staging.
// The other chain filters still require a resident build.
internal sealed class JoinChainFilter(int column, int producerInput, int batchSize) : IDisposable
{
    internal int ProducerInput { get; } = producerInput;
    internal bool FiltersBuild { get; private set; }

    internal long? SelectionKeyLimit { get; private set; }
    internal bool CanNarrowBuild { get; private set; }
    private ProbeSelection? probe;
    private PayloadProbe? payload;
    internal long? PayloadLimit { get; private set; }
    internal bool PayloadOnly { get; private set; }

    internal void OfferPayload(long limit, bool only)
    {
        PayloadLimit = limit;
        PayloadOnly = only;
    }

    internal void ActivatePayload<TKey>(Func<PrimitiveArray<TKey>, int[], CancellationToken, int> matches)
        where TKey : struct, IEquatable<TKey> =>
        payload = new(column, (keys, rows, ct) => matches((PrimitiveArray<TKey>)keys, rows, ct));

    internal Relation ApplyToSelection(Relation source, long keyLimit)
    {
        if (source.ReadProbe is not { } readProbe) return source;
        SelectionKeyLimit = keyLimit;
        return source with
        {
            ChainFilter = this,
            Read = ct => probe is { } active ? readProbe(active, ct) : source.Read(ct)
        };
    }

    internal JoinChainFilter ActivateSelection(Func<IArrowArray, int[], int, CancellationToken, int> selectMatches)
    {
        probe = new(column, selectMatches);
        return this;
    }

    private delegate int SelectKeys(IArrowArray keys, int[] rows, CancellationToken token);
    private (SelectKeys Rows, Func<IArrowArray, CancellationToken, bool>? All)? select;

    internal JoinChainFilter ActivateDirect<TKey>(Func<PrimitiveArray<TKey>, int[], CancellationToken, int> selectMatches,
        Func<PrimitiveArray<TKey>, CancellationToken, bool>? containsAll = null) where TKey : struct, IEquatable<TKey>
    {
        select = (Select, containsAll is null ? null : (keys, token) =>
            containsAll((PrimitiveArray<TKey>)keys, token));
        return this;

        int Select(IArrowArray array, int[] rows, CancellationToken token)
        {
            int selected = selectMatches((PrimitiveArray<TKey>)array, rows, token);
            QueryResources.Current.RecordChainFilter(array.Length, array.Length - selected);
            return selected;
        }
    }

    internal JoinChainFilter Activate<TKey>(Func<TKey, bool> contains,
        Func<PrimitiveArray<TKey>, CancellationToken, bool>? containsAll = null) where TKey : struct, IEquatable<TKey>
    {
        select = (Select, containsAll is null ? null : (keys, token) =>
            containsAll((PrimitiveArray<TKey>)keys, token));
        return this;

        int Select(IArrowArray array, int[] rows, CancellationToken token)
        {
            var keys = (PrimitiveArray<TKey>)array;
            var values = keys.Values;
            bool nullable = keys.NullCount != 0;
            int selected = 0;
            for (int i = 0; i < array.Length; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                if ((!nullable || keys.IsValid(i)) && contains(values[i])) rows[selected++] = i;
            }
            QueryResources.Current.RecordChainFilter(array.Length, array.Length - selected);
            return selected;
        }
    }

    internal Relation ApplyToBuild(Relation build, string key)
    {
        FiltersBuild = true;
        return Apply(build, build.Schema.GetFieldIndex(key, StringComparer.Ordinal));
    }

    internal Relation Apply(Relation producer) => Apply(producer, column);

    private Relation Apply(Relation producer, int ordinal)
    {
        // Only an introduced right-side column is eligible. A base filter
        // can also be shared by a different build with a different ordinal.
        CanNarrowBuild = ProducerInput != 0 && producer.ReadProbe is not null;
        // A scan selection runs before any other downstream filters. Keep
        // those filters on both read paths, including when their index is idle.
        return producer with
        {
            // Cached prefixes and late payload reads may bypass selection.
            // Check those rows and all survivors with the existing filter.
            Read = token => ApplyFilter(ReadSource(token), token),
            ReadPayload = producer.ReadPayload is { } selective
                ? (selection, token) => ApplyFilter(selective(selection, token), token) : null,
            ReadProbe = producer.ReadProbe is { } read
                ? (selection, token) => ApplyFilter(read(selection, token), token) : null
        };

        IEnumerable<RecordBatch> ReadSource(CancellationToken token)
        {
            if (payload is { } sparse && producer.ReadPayload is { } readPayload)
                return readPayload(sparse, token);
            if (probe is { } active && producer.ReadProbe is { } readProbe)
                return readProbe(active, token);
            return producer.Read(token);
        }

        IEnumerable<RecordBatch> ApplyFilter(IEnumerable<RecordBatch> batches, CancellationToken token) =>
            select is { } active ? Filter(batches, ordinal, active, token) : batches;
    }

    private IEnumerable<RecordBatch> Filter(IEnumerable<RecordBatch> batches, int ordinal,
        (SelectKeys Rows, Func<IArrowArray, CancellationToken, bool>? All) active, CancellationToken token)
    {
        SelectIndices selectRows = (batch, rows, ct) => active.Rows(batch.Column(ordinal), rows, ct);
        foreach (var batch in batches)
        {
            bool all;
            try
            {
                token.ThrowIfCancellationRequested();
                // Keep short dimension batches on the existing selection path.
                all = batch.Length >= batchSize && active.All?.Invoke(batch.Column(ordinal), token) == true;
            }
            catch
            {
                batch.Dispose();
                throw;
            }
            if (all)
            {
                QueryResources.Current.RecordChainFilter(batch.Length, 0);
                yield return batch;
                continue;
            }
            using var owner = new BatchOwner(batch);
            // A narrowed projection can pin a much larger parent in the
            // build. Full batches cannot have lost rows to this selection.
            bool allowSlice = probe is null || batch.Length >= batchSize || batch is not ISourceView;
            if (QueryEngine.SelectRows(owner, selectRows, token, allowSlice: allowSlice) is { } selected)
                yield return selected;
        }
    }

    public void Dispose()
    {
        payload = null;
        probe = null;
        select = null;
    }
}
