using Xunit;

namespace QEngine.Tests;

public sealed class ParquetInputProfileTests
{
    [Fact]
    public void CompletedReadCountersKeepRequestedAndReturnedSizesSeparate()
    {
        using var source = new ShortReadStream();
        using var input = new ParquetInputProfile(source);
        var profile = new ParquetDecoderProfile();
        var buffer = new byte[8];

        Assert.Equal(3, input.Read(buffer, 1, 5));
        Assert.Equal(new byte[] { 0, 1, 2 }, buffer[1..4]);
        Assert.Equal(2, input.Read(buffer.AsSpan(0, 2)));
        Assert.Equal(new byte[] { 3, 4 }, buffer[..2]);
        Assert.Equal(5, input.Position);
        Assert.Equal(9, input.Seek(0, SeekOrigin.End));
        Assert.Equal(0, input.Read(buffer, 0, buffer.Length));
        Assert.Throws<ArgumentOutOfRangeException>(() => input.Read(buffer, 0, -1));
        input.Publish(profile);

        Assert.Equal(1, profile.InputProfiledReaders);
        Assert.Equal(3, profile.InputReadCalls);
        Assert.Equal(5, profile.InputReadBytes);
        Assert.Equal(8, profile.MaxInputReadRequestBytes);
        Assert.Equal(3, profile.MaxInputReadBytes);

        // Reused readers publish only new reads, retaining execution maxima.
        input.Publish(profile);
        input.Position = 0;
        Assert.Equal(1, input.Read(buffer.AsSpan(0, 1)));
        input.Publish(profile);
        Assert.Equal(1, profile.InputProfiledReaders);
        Assert.Equal(4, profile.InputReadCalls);
        Assert.Equal(6, profile.InputReadBytes);
        Assert.Equal(8, profile.MaxInputReadRequestBytes);
        Assert.Equal(3, profile.MaxInputReadBytes);
        input.Dispose();
        Assert.True(source.Disposed);
    }

    private sealed class ShortReadStream() : MemoryStream([0, 1, 2, 3, 4, 5, 6, 7, 8])
    {
        internal bool Disposed { get; private set; }
        public override int Read(byte[] buffer, int offset, int count) =>
            base.Read(buffer, offset, Math.Min(3, count));
        public override int Read(Span<byte> buffer) => base.Read(buffer[..Math.Min(3, buffer.Length)]);
        protected override void Dispose(bool disposing)
        {
            if (disposing) Disposed = true;
            base.Dispose(disposing);
        }
    }
}
