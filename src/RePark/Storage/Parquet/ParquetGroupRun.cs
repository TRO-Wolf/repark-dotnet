using Apache.Arrow;
using ParquetSharp.Arrow;

namespace RePark;

internal readonly record struct ParquetGroup(int Index, long Rows);

// Native streaming readers may return batches straddling group boundaries.
// Count attempted groups against the footer so a successful scan reports each
// group once, irrespective of the number of RecordBatches it produced.
internal sealed class ParquetGroupRun(ParquetGroup[] groups)
{
    private int startedGroups;
    private ParquetPayloadRead.Counters? payload;

    internal static IEnumerable<ParquetGroupRun> Plan(IEnumerator<ParquetGroup> selected, int maxGroups,
        long maxRows, CancellationToken token)
    {
        var groups = new List<ParquetGroup>(maxGroups);
        long rows = 0;
        while (selected.MoveNext())
        {
            token.ThrowIfCancellationRequested();
            var group = selected.Current;
            if (groups.Count > 0 && (group.Index != groups[^1].Index + 1 || group.Rows > maxRows - rows))
            {
                yield return new(groups.ToArray());
                groups.Clear();
                rows = 0;
            }
            groups.Add(group);
            rows += group.Rows;
            if (groups.Count == maxGroups || rows >= maxRows)
            {
                yield return new(groups.ToArray());
                groups.Clear();
                rows = 0;
            }
        }
        if (groups.Count > 0) yield return new(groups.ToArray());
    }

    internal IEnumerable<RecordBatch> Read(FileReader reader, int[] columns, ParquetDecoderProfile? profile,
        CancellationToken token, ParquetPayloadRead.Lane? sparse = null, ParquetFixedWidthRead.Lane? fixedWidth = null)
    {
        token.ThrowIfCancellationRequested();
        if (fixedWidth is not null && groups.Length == 1)
        {
            startedGroups = 1;
            foreach (var batch in fixedWidth.Read(reader, groups[0], columns, profile, token)) yield return batch;
            yield break;
        }
        if (sparse is not null)
        {
            if (groups.Length != 1) throw new InvalidOperationException("Expected an individual row group.");
            startedGroups = 1;
            payload = new();
            foreach (var selected in sparse.Read(reader, groups[0], profile, payload, token)) yield return selected;
            if (!payload.ReadAll) yield break;
        }
        int group = 0;
        long consumed = 0;
        startedGroups = 1;
        using var source = reader.GetRecordBatchReader(groups.Select(g => g.Index).ToArray(), columns);
        while (true)
        {
            token.ThrowIfCancellationRequested();
            if (group < groups.Length) startedGroups = group + 1;
            var batch = ParquetDecoderProfile.ReadNext(source, profile, token);
            long remaining = batch?.Length ?? 0;
            while (group < groups.Length && (remaining > 0 || consumed == groups[group].Rows))
            {
                startedGroups = group + 1;
                long count = Math.Min(remaining, groups[group].Rows - consumed);
                consumed += count;
                remaining -= count;
                if (consumed != groups[group].Rows) break;
                group++;
                consumed = 0;
            }
            if (remaining != 0 || batch is null && group != groups.Length)
            {
                batch?.Dispose();
                throw new InvalidDataException("Parquet row-group sizes disagree with the footer.");
            }
            if (batch is null) yield break;
            yield return batch;
        }
    }

    internal void RecordMetrics(QueryResources resources, int columns)
    {
        if (payload is not null)
        {
            payload.Publish(resources);
            return;
        }
        for (int i = 0; i < startedGroups; i++) resources.RecordParquetRead(columns);
        if (startedGroups > 1) resources.RecordParquetDecodeRun(startedGroups);
    }
}
