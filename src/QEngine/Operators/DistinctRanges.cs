using Apache.Arrow;

namespace QEngine;

internal static partial class RelationalOps
{
    private static IEnumerable<Relation> DistinctRanges(Relation input, int first, EngineOptions options,
        CancellationToken ct)
    {
        if (!options.RangeDistinctCount || input.KeyRanges is not { } ranges)
        {
            yield return input;
            yield break;
        }

        long segments = 0, rows = 0;
        try
        {
            foreach (var part in ranges(first, ct))
            {
                ct.ThrowIfCancellationRequested();
                segments++;
                yield return new Relation(input.Schema, token => Count(part, token));
            }
        }
        finally
        {
            if (segments > 1) QueryResources.Current.RecordDistinctRanges(segments, rows);
        }

        IEnumerable<RecordBatch> Count(Relation part, CancellationToken token)
        {
            foreach (var batch in part.Read(token))
            {
                rows += batch.Length;
                yield return batch;
            }
        }
    }
}
