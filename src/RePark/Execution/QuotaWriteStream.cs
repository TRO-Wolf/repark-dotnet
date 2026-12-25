namespace QEngine;

// Enforce the physical byte budget before each header, payload, alignment and end marker write.
internal sealed class QuotaWriteStream(Stream file, ResourceAccount account, CancellationToken token = default) : Stream
{
    public override bool CanRead => false;
    public override bool CanSeek => false;
    public override bool CanWrite => true;
    public override long Length => file.Length;
    public override long Position { get => file.Position; set => throw new NotSupportedException(); }
    public override void Flush()
    {
        try { file.Flush(); }
        catch (ArgumentOutOfRangeException error)
        {
            throw new IOException("The filesystem rejected an Arrow IPC write.", error);
        }
    }
    public override void Write(byte[] buffer, int offset, int count) => Write(buffer.AsSpan(offset, count));
    public override void Write(ReadOnlySpan<byte> data)
    {
        token.ThrowIfCancellationRequested();
        account.Reserve(data.Length);
        try { file.Write(data); }
        catch (ArgumentOutOfRangeException error)
        {
            // FileStream maps POSIX EFBIG to ArgumentOutOfRangeException.
            throw new IOException("The filesystem rejected an Arrow IPC write.", error);
        }
    }
    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
    public override void SetLength(long value) => throw new NotSupportedException();
    public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
}
