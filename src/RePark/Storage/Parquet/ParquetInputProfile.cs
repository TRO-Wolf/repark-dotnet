namespace QEngine;

// Created only for profiled enlarged local readers. A reader has one active
// producer; the driver publishes its counters only after joining all jobs.
// These are compressed-file stream reads, including reader metadata. They do
// not measure native page allocations, Arrow buffers or physical disk I/O.
internal sealed class ParquetInputProfile(Stream source) : Stream
{
    private long calls, bytes;
    private int maxRequestBytes, maxReadBytes;
    private bool published;

    public override bool CanRead => source.CanRead;
    public override bool CanSeek => source.CanSeek;
    public override bool CanWrite => false;
    public override long Length => source.Length;
    public override long Position { get => source.Position; set => source.Position = value; }

    public override int Read(byte[] buffer, int offset, int count)
    {
        int read = source.Read(buffer, offset, count);
        Record(count, read);
        return read;
    }

    public override int Read(Span<byte> buffer)
    {
        int read = source.Read(buffer);
        Record(buffer.Length, read);
        return read;
    }

    private void Record(int requested, int read)
    {
        calls++;
        bytes += read;
        maxRequestBytes = Math.Max(maxRequestBytes, requested);
        maxReadBytes = Math.Max(maxReadBytes, read);
    }

    internal void Publish(ParquetDecoderProfile profile)
    {
        profile.RecordInputReads(published ? 0 : 1, calls, bytes, maxRequestBytes, maxReadBytes);
        published = true;
        calls = bytes = 0;
        maxRequestBytes = maxReadBytes = 0;
    }

    public override long Seek(long offset, SeekOrigin origin) => source.Seek(offset, origin);
    public override void Flush() => source.Flush();
    public override void SetLength(long value) => throw new NotSupportedException();
    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    protected override void Dispose(bool disposing)
    {
        try { if (disposing) source.Dispose(); }
        finally { base.Dispose(disposing); }
    }
}
