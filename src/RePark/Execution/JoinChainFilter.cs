using Apache.Arrow;

namespace RePark;

// Intersect a scan's completed predicate selection with resident membership
// in place. A hit must still go through the join to expand duplicate rows.
internal readonly record struct ProbeSelection(int Ordinal,
    Func<IArrowArray, int[], int, CancellationToken, int> Select);

// Created afresh for one physical join plan. The downstream join installs
// its existing resident index only while it pulls batches from the probe.
// A swapped or spilled downstream build never activates the filter.
internal sealed class JoinChainFilter(int column, int producerInput, int batchSize) : IDisposable
{
    internal int ProducerInput { get; } = producerInput;
    internal bool FiltersBuild { get; private set; }

    internal long? SelectionKeyLimit { get; private set; }
    private ProbeSelection? probe;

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
        // A scan selection runs before any other downstream filters. Keep
        // those filters on both read paths, including when their index is idle.
        return producer with
        {
            Read = token => ApplyFilter(producer.Read(token), token),
            ReadProbe = producer.ReadProbe is { } read
                ? (selection, token) => ApplyFilter(read(selection, token), token) : null
        };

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
            if (QueryEngine.SelectRows(owner, selectRows, token) is { } selected) yield return selected;
        }
    }

    public void Dispose()
    {
        probe = null;
        select = null;
    }
}
