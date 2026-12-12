using System.Buffers.Binary;
using Xunit;

namespace QEngine.Tests;

public sealed class ParquetRangeFooterTests
{
    // Hand-encoded minimal Compact Thrift metadata, independent of the reader.
    private static byte[] Footer(bool nullCount = true, long nulls = 0, bool? exact = null,
        bool modern = true, int width = 4, long min = -7, long max = 9, bool reordered = false,
        byte[]? extra = null, bool duplicateNulls = false)
    {
        var stats = new List<byte>();
        void Integer(int id, long number)
        {
            stats.AddRange([6, (byte)(id * 2)]); // explicit field id
            ulong zigzag = ((ulong)number << 1) ^ (ulong)(number >> 63);
            while (zigzag >= 128) { stats.Add((byte)(zigzag | 128)); zigzag >>= 7; }
            stats.Add((byte)zigzag);
        }
        void Bound(int id, long number)
        {
            stats.AddRange([8, (byte)(id * 2), (byte)width]);
            byte[] data = new byte[8];
            BinaryPrimitives.WriteInt64LittleEndian(data, number);
            stats.AddRange(data.Take(width));
        }
        if (!reordered && nullCount) Integer(3, nulls);
        Bound(modern ? 5 : 1, max);
        Bound(modern ? 6 : 2, min);
        if (reordered && nullCount) Integer(3, nulls);
        if (duplicateNulls) Integer(3, nulls);
        if (exact is { } value) stats.AddRange([(byte)(value ? 1 : 2), 14, (byte)(value ? 1 : 2), 16]);
        stats.Add(0);
        // File.row_groups -> RowGroup.columns -> ColumnChunk.meta_data.
        var footer = new List<byte> { 0x49, 0x1c, 0x19, 0x1c, 0x3c,
            0x15, (byte)(width == 8 ? 4 : 2), // ColumnMetaData.type
            0x29, 0x18, 3, (byte)'k', (byte)'e', (byte)'y', // path_in_schema
            0x9c }; // ColumnMetaData.statistics
        footer.AddRange(stats);
        footer.AddRange([0, 0, 0x26, 2, 0]); // metadata/column end, group.num_rows=1, group end
        if (extra is not null) footer.AddRange(extra);
        footer.Add(0);
        return footer.ToArray();
    }

    private static bool Valid(byte[] footer, bool wide = false, CancellationToken token = default) =>
        ParquetRangeFooter.Validate(footer, "key", 0, 1, 1, wide, token,
            (_, bounds) => bounds.Rows == 1 && bounds.Min == -7 && bounds.Max == 9);

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void ModernSignedBoundsAcceptDefaultExactnessAndReorderedFields(bool wide, bool reordered)
    {
        Assert.True(Valid(Footer(width: wide ? 8 : 4, reordered: reordered), wide));
        Assert.True(Valid(Footer(width: wide ? 8 : 4, reordered: reordered, exact: true), wide));
    }

    [Fact]
    public void AmbiguousIncompleteOrInexactStatisticsFailClosed()
    {
        Assert.False(Valid(Footer(nullCount: false)));
        Assert.False(Valid(Footer(nulls: 1)));
        Assert.False(Valid(Footer(nulls: -1)));
        Assert.False(Valid(Footer(exact: false)));
        Assert.False(Valid(Footer(modern: false)));
        Assert.False(Valid(Footer(width: 8)));
        Assert.False(Valid(Footer(min: 10)));
        Assert.False(Valid(Footer(duplicateNulls: true)));
        byte[] incorrectPath = Footer();
        incorrectPath[11] = (byte)'x';
        Assert.False(Valid(incorrectPath));
    }

    [Fact]
    public void TruncationOverflowHugeCollectionsAndDeepNestingAreRejected()
    {
        byte[] valid = Footer();
        for (int length = 0; length < valid.Length; length++) Assert.False(Valid(valid[..length]));
        Assert.False(Valid([.. valid, 0]));
        Assert.False(Valid([0x49, 0xfc, 0xff, 0xff, 0xff, 0xff, 0x7f]));
        Assert.False(Valid([0x49, 0xfc, .. Enumerable.Repeat((byte)0xff, 12)]));
        // Unknown struct field, then nesting that exceeds the explicit depth cap.
        byte[] nesting = [0x1c, .. Enumerable.Repeat((byte)0x1c, 40), .. Enumerable.Repeat((byte)0, 41)];
        Assert.False(Valid(Footer(extra: nesting)));
        // Unknown collection with a forbidden element type.
        Assert.False(Valid(Footer(extra: [0x19, 0x10, 0])));
        // Unknown binary field with an invalid varint byte count.
        Assert.False(Valid(Footer(extra: [0x18, .. Enumerable.Repeat((byte)0xff, 9), 0x02])));
    }

    [Fact]
    public void AlreadyCanceledValidationThrows()
    {
        using var cancel = new CancellationTokenSource();
        cancel.Cancel();
        Assert.Throws<OperationCanceledException>(() => Valid(Footer(), token: cancel.Token));
    }
}
