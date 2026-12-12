using System.Numerics;

namespace QEngine;

// One exact, query-local bit per raw row. Construction and replay can use
// different batch boundaries; no per-batch selection arrays are retained.
internal sealed class ParquetSelectionMask : IDisposable
{
    private const int MaximumBytes = 8 * 1024 * 1024;
    // Includes the mask, resource account and array header, with alignment room.
    private const int OverheadBytes = 192;
    private readonly ResourceAccount memory;
    private readonly long rows;
    private ulong[] bits;
    private long appendedRows, selectedRows;
    private bool valid = true, complete, disposed;

    internal bool IsEmpty => !disposed && valid && complete && selectedRows == 0;

    private ParquetSelectionMask(long rows, ResourceAccount memory, ulong[] bits)
    {
        this.rows = rows;
        this.memory = memory;
        this.bits = bits;
    }

    internal static ParquetSelectionMask? TryCreate(long rows, QueryResources resources)
    {
        ArgumentNullException.ThrowIfNull(resources);
        if (rows < 0) return null;
        long words = rows / 64 + (rows % 64 == 0 ? 0 : 1);
        long bytes = OverheadBytes + words * sizeof(ulong);
        if (bytes > Math.Min(MaximumBytes, resources.AvailableMemoryBytes / 32)) return null;
        var memory = resources.MemoryAccount("Parquet selection mask");
        try
        {
            if (!memory.TryReserve(bytes)) return null;
            var result = new ParquetSelectionMask(rows, memory, new ulong[(int)words]);
            memory = null!;
            return result;
        }
        finally { memory?.Dispose(); }
    }

    // Append the selection for the next contiguous raw batch. A failed append
    // invalidates the whole mask, including any prefix already recorded.
    internal bool Append(int length, ReadOnlySpan<int> positions, CancellationToken token)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        try
        {
            token.ThrowIfCancellationRequested();
            if (!valid || complete || length < 0 || positions.Length > length || length > rows - appendedRows)
                return Invalidate();

            if (positions.Length == length)
            {
                for (int i = 0; i < positions.Length; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    if (positions[i] != i) return Invalidate();
                }
                FillRange(appendedRows, length, token);
            }
            else
            {
                int previous = -1;
                for (int i = 0; i < positions.Length; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    int position = positions[i];
                    if (position <= previous || position >= length) return Invalidate();
                    long absolute = appendedRows + position;
                    bits[(int)(absolute >> 6)] |= 1UL << (int)(absolute & 63);
                    previous = position;
                }
            }
            token.ThrowIfCancellationRequested();
            appendedRows += length;
            selectedRows += positions.Length;
            return true;
        }
        catch
        {
            Invalidate();
            throw;
        }
    }

    internal bool Complete()
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        if (!valid || appendedRows != rows) return Invalidate();
        complete = true;
        return true;
    }

    internal long SelectedRows => selectedRows;
    internal long AppendedRows => appendedRows;

    // Count a physical row group without creating an array of its positions.
    internal long CountSelected(long start, long length, CancellationToken token)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        if (!complete || !valid) throw new InvalidOperationException("Selection mask is not complete.");
        if (start < 0 || start > rows || length < 0 || length > rows - start)
            throw new ArgumentOutOfRangeException(nameof(length));
        long count = 0, end = start + length;
        token.ThrowIfCancellationRequested();
        while (start < end)
        {
            int word = (int)(start >> 6);
            if ((word & 63) == 0) token.ThrowIfCancellationRequested();
            int shift = (int)(start & 63);
            int take = (int)Math.Min(64 - shift, end - start);
            count += BitOperations.PopCount((bits[word] >> shift) & LowBits(take));
            start += take;
        }
        return count;
    }

    // Return batch-relative positions, preserving ascending order. A replay
    // cancellation can leave a partial destination but never changes the mask.
    internal int Select(long offset, int length, Span<int> positions, CancellationToken token)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        if (!valid || !complete) throw new InvalidOperationException("Parquet selection mask is not complete.");
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        ArgumentOutOfRangeException.ThrowIfNegative(length);
        if (offset > rows || length > rows - offset) throw new ArgumentOutOfRangeException(nameof(length));
        if (positions.Length < length) throw new ArgumentException("Selection destination is too short.", nameof(positions));
        token.ThrowIfCancellationRequested();
        if (selectedRows == 0 || length == 0) return 0;
        if (selectedRows == rows)
        {
            for (int i = 0; i < length; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                positions[i] = i;
            }
            return length;
        }

        int count = 0;
        long end = offset + length;
        for (long absolute = offset; absolute < end;)
        {
            int word = (int)(absolute >> 6);
            if ((word & 63) == 0) token.ThrowIfCancellationRequested();
            int shift = (int)(absolute & 63);
            int take = (int)Math.Min(64 - shift, end - absolute);
            ulong mask = LowBits(take);
            ulong selected = (bits[word] >> shift) & mask;
            int start = (int)(absolute - offset);
            if (selected == mask)
            {
                for (int i = 0; i < take; i++) positions[count++] = start + i;
            }
            else
            {
                while (selected != 0)
                {
                    positions[count++] = start + BitOperations.TrailingZeroCount(selected);
                    selected &= selected - 1;
                }
            }
            absolute += take;
        }
        return count;
    }

    private void FillRange(long offset, int length, CancellationToken token)
    {
        long end = offset + length;
        for (long absolute = offset; absolute < end;)
        {
            int word = (int)(absolute >> 6);
            if ((word & 63) == 0) token.ThrowIfCancellationRequested();
            int shift = (int)(absolute & 63);
            int take = (int)Math.Min(64 - shift, end - absolute);
            bits[word] |= LowBits(take) << shift;
            absolute += take;
        }
    }

    private static ulong LowBits(int count) => count == 64 ? ulong.MaxValue : (1UL << count) - 1;

    private bool Invalidate()
    {
        valid = false;
        complete = false;
        return false;
    }

    public void Dispose()
    {
        if (disposed) return;
        disposed = true;
        bits = [];
        Invalidate();
        memory.Dispose();
    }
}
