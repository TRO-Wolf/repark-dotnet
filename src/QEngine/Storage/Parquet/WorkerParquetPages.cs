using System.Buffers;
using Apache.Arrow;
using Microsoft.Win32.SafeHandles;

namespace QEngine;

// A sequential worker can retain one small file image and its unfiltered Arrow
// pages. A hit requires every byte of the newly opened file to match. Paths,
// timestamps, file length alone and the previous query's answer are never keys.
internal sealed class WorkerParquetPages
{
    private const int MaxFile = 8 << 20;
    private const int Chunk = 128 << 10;
    private const int Overhead = 32 << 10; // up to 1,024 group descriptors plus the projection
    private sealed record Entry(byte[] Image, int BatchSize, int[] Columns, ParquetGroup[] Groups, ParquetPageBuffer Pages)
    {
        internal long Bytes => Overhead + Image.LongLength + Pages.Bytes;
    }

    private Entry? entry;
    private long limit;
    private int maxRows;
    private bool busy;
    internal long Bytes => entry?.Bytes ?? 0;
    internal long ReusedRows { get; private set; }
    internal int ReusedGroups { get; private set; }

    internal void BeginRequest(EngineOptions options)
    {
        ReusedRows = ReusedGroups = 0;
        limit = options.ReuseParquetPages ? Math.Min(32L << 20, options.MaxMemoryBytes / 8) : 0;
        maxRows = options.MaxStateRows;
        if (Bytes > limit || entry?.Pages.Rows > maxRows) Clear();
    }

    private void Clear()
    {
        entry?.Pages.Dispose();
        entry = null;
    }

    internal Scan? TryOpen(SafeFileHandle handle, Schema schema, int batchSize, int parallelism,
        CancellationToken token)
    {
        if (busy || ParquetParallelScan.GroupDecodeSize(schema, batchSize, parallelism, limit * 8) <= batchSize)
            return null;
        long size = RandomAccess.GetLength(handle);
        if (size <= 0 || size > MaxFile || size + Overhead >= limit) return null;
        byte[] image;
        if (entry is not null && entry.Image.Length == size && Matches(handle, entry.Image, parallelism, token))
            image = entry.Image;
        else
        {
            Clear();
            image = GC.AllocateUninitializedArray<byte>((int)size);
            // Decode only this private copy. Reading the live handle again after
            // validation could attach the wrong pages to a concurrently edited file.
            for (int offset = 0; offset < image.Length;)
            {
                token.ThrowIfCancellationRequested();
                int n = RandomAccess.Read(handle, image.AsSpan(offset, Math.Min(Chunk, image.Length - offset)), offset);
                if (n == 0) throw new EndOfStreamException("Parquet file changed during snapshot capture.");
                offset += n;
            }
        }
        if (RandomAccess.GetLength(handle) != size)
            throw new InvalidDataException("Parquet file size changed during scan.");
        busy = true;
        return new(this, image, batchSize);
    }

    private static bool Matches(SafeFileHandle handle, byte[] image, int parallelism, CancellationToken token)
    {
        if (image.Length < (1 << 20)) return Compare(0, image.Length);
        var settings = new ParallelOptions { MaxDegreeOfParallelism = parallelism, CancellationToken = token };
        int stride = (image.Length + parallelism - 1) / parallelism;
        try
        {
            var result = Parallel.For(0, parallelism, settings, (part, loop) =>
            {
                if (!Compare(part * stride, Math.Min((part + 1) * stride, image.Length))) loop.Stop();
            });
            return result.IsCompleted;
        }
        catch (AggregateException error) when (error.InnerExceptions.All(e => e is IOException))
        {
            throw new IOException("Could not validate Parquet input.", error);
        }

        bool Compare(int start, int end)
        {
            byte[] scratch = ArrayPool<byte>.Shared.Rent(Chunk);
            try
            {
                for (int offset = start; offset < end;)
                {
                    token.ThrowIfCancellationRequested();
                    int n = RandomAccess.Read(handle, scratch.AsSpan(0, Math.Min(Chunk, end - offset)), offset);
                    if (n == 0 || !scratch.AsSpan(0, n).SequenceEqual(image.AsSpan(offset, n))) return false;
                    offset += n;
                }
                return true;
            }
            finally { ArrayPool<byte>.Shared.Return(scratch); }
        }
    }

    internal sealed class Scan(WorkerParquetPages owner, byte[] image, int batchSize) : IDisposable
    {
        internal Stream Open() => new MemoryStream(image, writable: false);

        internal IEnumerable<RecordBatch>? Replay(Schema schema, int[] columns, ParquetGroup[] groups, CancellationToken token)
        {
            var saved = owner.entry;
            if (saved is null || saved.Image != image || saved.BatchSize != batchSize ||
                !columns.AsSpan().SequenceEqual(saved.Columns) || !groups.AsSpan().SequenceEqual(saved.Groups))
                return null;
            owner.ReusedRows += saved.Pages.Rows;
            owner.ReusedGroups += groups.Length;
            return saved.Pages.Read(saved.Pages.Rows, token, schema);
        }

        internal IEnumerable<RecordBatch> Capture(Schema schema, int[] columns, ParquetGroup[] groups,
            IEnumerable<RecordBatch> batches, CancellationToken token)
        {
            owner.Clear();
            long remaining = owner.limit - image.Length - Overhead;
            long rows = 0;
            foreach (var group in groups)
            {
                if (group.Rows > owner.maxRows - rows) return batches;
                rows += group.Rows;
            }
            long width = schema.FieldsList.Sum(f => f.DataType is Apache.Arrow.Types.Int64Type ? 8 : 4);
            if (rows == 0 || rows * width > remaining) return batches;
            return Copy();

            IEnumerable<RecordBatch> Copy()
            {
                var pages = ParquetPageBuffer.ForWorker(schema, owner.maxRows, remaining);
                try
                {
                    foreach (var batch in batches)
                    {
                        try
                        {
                            if (pages is not null && !pages.TryAppend(batch, token))
                            {
                                pages.Dispose();
                                pages = null;
                            }
                        }
                        catch { batch.Dispose(); throw; }
                        yield return batch;
                    }
                    token.ThrowIfCancellationRequested();
                    if (pages is null || pages.Rows != rows) yield break;
                    owner.entry = new(image, batchSize, columns, groups, pages);
                    pages = null;
                }
                finally { pages?.Dispose(); }
            }
        }

        public void Dispose() => owner.busy = false;
    }
}
