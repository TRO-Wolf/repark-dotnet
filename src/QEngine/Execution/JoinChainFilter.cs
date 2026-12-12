using Apache.Arrow;

namespace QEngine;

// Created afresh for one physical join plan. The downstream join installs
// its existing resident index only while it pulls batches from the probe.
// A swapped or spilled downstream build never activates the filter.
internal sealed class JoinChainFilter(int column, int producerInput) : IDisposable
{
    internal int ProducerInput { get; } = producerInput;
    private SelectIndices? select;

    internal JoinChainFilter Activate<TKey>(Func<TKey, bool> contains) where TKey : struct, IEquatable<TKey>
    {
        select = (batch, rows, token) =>
        {
            var keys = (PrimitiveArray<TKey>)batch.Column(column);
            var values = keys.Values;
            int selected = 0;
            for (int i = 0; i < batch.Length; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                if ((keys.NullCount == 0 || keys.IsValid(i)) && contains(values[i])) rows[selected++] = i;
            }
            QueryResources.Current.RecordChainFilter(batch.Length, batch.Length - selected);
            return selected;
        };
        return this;
    }

    internal Relation Apply(Relation producer) =>
        producer with { Read = token => select is { } active ? Filter(producer, active, token) : producer.Read(token) };

    private static IEnumerable<RecordBatch> Filter(Relation producer, SelectIndices active, CancellationToken token)
    {
        foreach (var batch in producer.Read(token))
        {
            using var owner = new BatchOwner(batch);
            token.ThrowIfCancellationRequested();
            if (QueryEngine.SelectRows(owner, active, token) is { } selected) yield return selected;
        }
    }

    public void Dispose() => select = null;
}
