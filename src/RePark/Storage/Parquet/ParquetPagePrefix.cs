using Apache.Arrow;
using Microsoft.Win32.SafeHandles;
using ParquetSharp.Arrow;

namespace QEngine;

// Keep only the beginning of a filtered stream. A refused append stops
// capture, but complete row groups already stored can still be replayed.
internal sealed class ParquetPagePrefix(ParquetPageBuffer pages) : IDisposable
{
    private bool stopped;
    private int readers;
    internal bool InUse => readers != 0;
    private long selected;
    internal long ObservedRows { get; private set; }
    internal long RawRows { get; private set; }
    internal int Groups { get; private set; }

    internal Relation Capture(Relation source, int[]? projection = null) =>
        source with { Read = token => CaptureBatches(source, projection, token) };

    private IEnumerable<RecordBatch> CaptureBatches(Relation source, int[]? projection, CancellationToken token)
    {
        foreach (var batch in source.Read(token))
        {
            try
            {
                ObservedRows = checked(ObservedRows + batch.Length);
                if (!stopped && !pages.TryAppend(batch, token, projection)) stopped = true;
            }
            catch { batch.Dispose(); throw; }
            yield return batch;
        }
    }

    internal bool Seal(SafeFileHandle handle, ParquetSelectionMask? mask, long rows, int groups, CancellationToken token)
    {
        if (pages.Rows == 0) return false;
        if (pages.Rows == (mask?.SelectedRows ?? rows))
        {
            RawRows = rows;
            Groups = groups;
            selected = pages.Rows;
            return true;
        }

        // The last retained batch may stop inside a physical group. Restart
        // decoding that entire group, excluding its rows from the prefix.
        using var reader = new FileReader(new ParquetInput(handle));
        using var parquet = reader.ParquetReader;
        for (int index = 0; index < groups; index++)
        {
            token.ThrowIfCancellationRequested();
            using var group = parquet.RowGroup(index);
            long length = group.MetaData.NumRows;
            long matches = mask?.CountSelected(RawRows, length, token) ?? length;
            if (matches > pages.Rows - selected) break;
            selected += matches;
            RawRows += length;
            Groups++;
        }
        return selected > 0;
    }

    internal IEnumerable<RecordBatch> Read(CancellationToken token)
    {
        var resources = QueryResources.Current;
        foreach (var batch in ReadUncounted(token))
        {
            resources.RecordParquetPageReuse(batch.Length, 0);
            yield return batch;
        }
        resources.RecordParquetPageReuse(0, Groups);
    }

    internal IEnumerable<RecordBatch> ReadUncounted(CancellationToken token)
    {
        readers++;
        try
        {
            foreach (var batch in pages.Read(selected, token)) yield return batch;
        }
        finally { readers--; }
    }

    public void Dispose()
    {
        stopped = true;
        pages.Dispose();
    }
}
