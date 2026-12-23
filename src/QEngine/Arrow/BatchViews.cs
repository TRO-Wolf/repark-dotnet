using Apache.Arrow;

namespace QEngine;

// An IPC RecordBatch can own a single allocation backing all of its columns.
// Keeping just an Arrow array slice would release that allocation too soon.
internal class BatchOwner(RecordBatch batch) : IDisposable
{
    private int references = 1;
    internal RecordBatch Batch { get; } = batch;

    internal RecordBatch View(Schema schema, List<IArrowArray> arrays, int length)
    {
        var view = new OwnedView(schema, arrays, length, this);
        Interlocked.Increment(ref references);
        return view;
    }

    internal RecordBatch Slice(int offset, int length) =>
        BatchViews.Build(Batch.Schema, length,
            i => ArrowArrayFactory.SliceShared(Batch.Column(i), offset, length), this);

    public void Dispose()
    {
        if (Interlocked.Decrement(ref references) == 0) ReleaseBatch();
    }

    // A profiled scan observes the last view's release without adding a
    // callback field to every owner in the execution engine.
    protected virtual void ReleaseBatch() => Batch.Dispose();

    private sealed class OwnedView(Schema schema, List<IArrowArray> arrays, int length, BatchOwner owner)
        : RecordBatch(schema, arrays, length), ISourceView
    {
        private BatchOwner? source = owner;
        public RecordBatch? Source => source?.Batch;

        protected override void Dispose(bool disposing)
        {
            if (!disposing || Interlocked.Exchange(ref source, null) is not { } previous) return;
            try { base.Dispose(true); }
            finally { previous.Dispose(); }
        }
    }
}

internal static class BatchViews
{
    internal static RecordBatch Build(Schema schema, int length, Func<int, IArrowArray> column, BatchOwner? owner = null,
        Func<List<IArrowArray>, RecordBatch>? create = null)
    {
        var arrays = new List<IArrowArray>(schema.FieldsList.Count);
        try
        {
            for (int i = 0; i < schema.FieldsList.Count; i++) arrays.Add(column(i));
            if (create is not null)
            {
                if (owner is not null) throw new ArgumentException("A custom batch must own its buffers.");
                return create(arrays);
            }
            return owner is null ? new RecordBatch(schema, arrays, length) : owner.View(schema, arrays, length);
        }
        catch
        {
            foreach (var array in arrays) array.Dispose();
            throw;
        }
    }

    // The caller transfers ownership, including if view construction fails.
    internal static RecordBatch Rename(RecordBatch source, Schema schema)
    {
        using var owner = new BatchOwner(source);
        return Build(schema, source.Length, i => ArrowArrayFactory.SliceShared(source.Column(i), 0, source.Length), owner);
    }
}
