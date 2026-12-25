using System.Buffers.Binary;
using Apache.Arrow;
using Apache.Arrow.Types;
using Microsoft.Win32.SafeHandles;
using ParquetSharp;
using ParquetSharp.Arrow;

namespace QEngine;

internal readonly record struct ParquetRangeProof(int Column, long Rows, int Edges)
{
    // Native statistics retain writer-version checks, but the managed API does
    // not expose null-count presence or min/max exactness. Check those fields
    // in the same pinned footer, with bounded, budgeted scratch and no pages.
    internal static ParquetRangeProof? TryRead(SafeFileHandle handle, FileReader reader, Field field,
        int column, CancellationToken token)
    {
        const int maxFooterBytes = 8 * 1024 * 1024;
        using var memory = QueryResources.Current.MemoryAccount("Parquet key range proof");
        try
        {
            using var parquet = reader.ParquetReader;
            using var metadata = parquet.FileMetaData;
            if (column < 0 || column >= metadata.NumColumns || reader.NumRowGroups < 2) return null;
            var descriptor = metadata.Schema.Column(column);
            bool wide = field.DataType is Int64Type;
            if (field.DataType is not (Int32Type or Int64Type) || descriptor.SortOrder != SortOrder.Signed ||
                descriptor.PhysicalType != (wide ? PhysicalType.Int64 : PhysicalType.Int32) ||
                descriptor.MaxRepetitionLevel != 0) return null;
            using (var logical = descriptor.LogicalType)
            {
                if (logical is not NoneLogicalType && logical is not IntLogicalType { IsSigned: true }) return null;
                if (logical is IntLogicalType integer && integer.BitWidth != (wide ? 64 : 32)) return null;
            }
            using (var path = descriptor.Path)
                if (path.ToDotVector() is not [var name] || name != field.Name) return null;

            long size = RandomAccess.GetLength(handle);
            if (size < 12) return null;
            Span<byte> tail = stackalloc byte[8];
            ReadExactly(handle, tail, size - 8, token);
            if (!tail[4..].SequenceEqual("PAR1"u8)) return null;
            int length = BinaryPrimitives.ReadInt32LittleEndian(tail);
            int nameBytes = System.Text.Encoding.UTF8.GetByteCount(field.Name);
            if (length <= 0 || length > maxFooterBytes || length > size - 12 || nameBytes > 4096 ||
                !memory.TryReserve((long)length + nameBytes)) return null;
            Span<byte> magic = stackalloc byte[4];
            ReadExactly(handle, magic, 0, token);
            if (!magic.SequenceEqual("PAR1"u8)) return null;
            byte[] footer = new byte[length];
            ReadExactly(handle, footer, size - 8 - length, token);
            long rows = 0, previousMin = 0, previousMax = 0;
            int edges = 0;
            bool previous = false;
            var valid = ParquetRangeFooter.Validate(footer, field.Name, column, metadata.NumColumns,
                reader.NumRowGroups, wide, token, (index, raw) =>
                {
                    token.ThrowIfCancellationRequested();
                    using var group = parquet.RowGroup(index);
                    var info = group.MetaData;
                    if (raw.Rows < 0 || raw.Rows != info.NumRows) return false;
                    rows = checked(rows + raw.Rows);
                    if (raw.Rows == 0) return true;
                    using var chunk = info.GetColumnChunkMetaData(column);
                    if (chunk.Type != descriptor.PhysicalType || chunk.NumValues != raw.Rows || !chunk.IsStatsSet) return false;
                    using var stats = chunk.Statistics;
                    if (stats is null || !stats.HasMinMax || stats.NullCount != 0 || stats.NumValues != raw.Rows) return false;
                    (long Min, long Max)? bounds = stats switch
                    {
                        Statistics<int> value when !wide => (value.Min, value.Max),
                        Statistics<long> value when wide => (value.Min, value.Max),
                        _ => null
                    };
                    if (bounds is not { } b || b.Min != raw.Min || b.Max != raw.Max || b.Min > b.Max ||
                        previous && (b.Min < previousMin || b.Max < previousMax)) return false;
                    if (previous && previousMax < b.Min) edges++;
                    previousMin = b.Min;
                    previousMax = b.Max;
                    previous = true;
                    return true;
                });
            return valid && rows == metadata.NumRows && edges > 0 ? new(column, rows, edges) : null;
        }
        catch (Exception error) when (error is InvalidDataException or ParquetException or IOException or
            ArgumentException or OverflowException or NotSupportedException)
        {
            token.ThrowIfCancellationRequested();
            return null;
        }
    }

    private static void ReadExactly(SafeFileHandle handle, Span<byte> buffer, long offset, CancellationToken token)
    {
        while (!buffer.IsEmpty)
        {
            token.ThrowIfCancellationRequested();
            int count = RandomAccess.Read(handle, buffer, offset);
            if (count == 0) throw new EndOfStreamException();
            buffer = buffer[count..];
            offset += count;
        }
    }
}
