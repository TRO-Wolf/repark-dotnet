using Apache.Arrow;

namespace QEngine;

// Created afresh for one physical join plan. The downstream join installs
// its existing resident index only while it pulls batches from the probe.
// A swapped or spilled downstream build never activates the filter.
internal sealed class JoinChainFilter(int column, int producerInput, int batchSize) : IDisposable
{
    internal int ProducerInput { get; } = producerInput;
    private (SelectIndices Rows, Func<RecordBatch, CancellationToken, bool>? All)? select;

    internal JoinChainFilter ActivateDirect<TKey>(Func<PrimitiveArray<TKey>, int[], CancellationToken, int> selectMatches,
        Func<PrimitiveArray<TKey>, CancellationToken, bool>? containsAll = null) where TKey : struct, IEquatable<TKey>
    {
        select = (Select, containsAll is null ? null : (batch, token) =>
            containsAll((PrimitiveArray<TKey>)batch.Column(column), token));
        return this;

        int Select(RecordBatch batch, int[] rows, CancellationToken token)
        {
            int selected = selectMatches((PrimitiveArray<TKey>)batch.Column(column), rows, token);
            QueryResources.Current.RecordChainFilter(batch.Length, batch.Length - selected);
            return selected;
        }
    }

    internal JoinChainFilter Activate<TKey>(Func<TKey, bool> contains,
        Func<PrimitiveArray<TKey>, CancellationToken, bool>? containsAll = null) where TKey : struct, IEquatable<TKey>
    {
        select = (Select, containsAll is null ? null : (batch, token) =>
            containsAll((PrimitiveArray<TKey>)batch.Column(column), token));
        return this;

        int Select(RecordBatch batch, int[] rows, CancellationToken token)
        {
            var keys = (PrimitiveArray<TKey>)batch.Column(column);
            var values = keys.Values;
            bool nullable = keys.NullCount != 0;
            int selected = 0;
            for (int i = 0; i < batch.Length; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                if ((!nullable || keys.IsValid(i)) && contains(values[i])) rows[selected++] = i;
            }
            QueryResources.Current.RecordChainFilter(batch.Length, batch.Length - selected);
            return selected;
        }
    }

    internal Relation Apply(Relation producer) =>
        producer with { Read = token => select is { } active ? Filter(producer, active, token) : producer.Read(token) };

    private IEnumerable<RecordBatch> Filter(Relation producer,
        (SelectIndices Rows, Func<RecordBatch, CancellationToken, bool>? All) active, CancellationToken token)
    {
        foreach (var batch in producer.Read(token))
        {
            bool all;
            try
            {
                token.ThrowIfCancellationRequested();
                // Keep short dimension batches on the existing selection path.
                all = batch.Length >= batchSize && active.All?.Invoke(batch, token) == true;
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
            if (QueryEngine.SelectRows(owner, active.Rows, token) is { } selected) yield return selected;
        }
    }

    public void Dispose() => select = null;
}
