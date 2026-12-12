using System.Buffers.Binary;

namespace QEngine.Cli;

// Coalesce Arrow's small field writes without buffering a complete query. A full
// frame is sent immediately; the dispatcher flushes after schema and each batch.
// A query error discards only the unsent bytes, not a frame already on the wire.
internal sealed class WorkerOutputStream(Stream output, byte[] frame, CancellationToken shutdown) : Stream
{
    private const int HeaderBytes = sizeof(int);
    private int count;
    public bool Failed { get; private set; }
    public override bool CanRead => false;
    public override bool CanSeek => false;
    public override bool CanWrite => true;
    public override long Length => throw new NotSupportedException();
    public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }

    public override void Write(byte[] buffer, int offset, int count) => Write(buffer.AsSpan(offset, count));

    public override void Write(ReadOnlySpan<byte> buffer)
    {
        while (!buffer.IsEmpty)
        {
            shutdown.ThrowIfCancellationRequested();
            int length = Math.Min(buffer.Length, WorkerProtocol.MaxFrameBytes - count);
            buffer[..length].CopyTo(frame.AsSpan(HeaderBytes + count, length));
            count += length;
            if (count == WorkerProtocol.MaxFrameBytes) SendFrame().GetAwaiter().GetResult();
            buffer = buffer[length..];
        }
    }

    public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken token) =>
        WriteAsync(buffer.AsMemory(offset, count), token).AsTask();

    public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken token = default)
    {
        while (!buffer.IsEmpty)
        {
            token.ThrowIfCancellationRequested();
            shutdown.ThrowIfCancellationRequested();
            int length = Math.Min(buffer.Length, WorkerProtocol.MaxFrameBytes - count);
            buffer.Span[..length].CopyTo(frame.AsSpan(HeaderBytes + count, length));
            count += length;
            if (count == WorkerProtocol.MaxFrameBytes) await SendFrame();
            buffer = buffer[length..];
        }
    }

    private async Task SendFrame()
    {
        if (Failed) throw new IOException("Worker response pipe failed.");
        if (count == 0) return;
        BinaryPrimitives.WriteInt32LittleEndian(frame, count);
        try
        {
            // After starting a frame, only worker shutdown can interrupt delivery.
            // Cancelling halfway through its body would make the next error frame
            // indistinguishable from data in the remainder of this frame.
            await output.WriteAsync(frame.AsMemory(0, HeaderBytes + count), shutdown).AsTask().WaitAsync(shutdown);
        }
        catch
        {
            Failed = true;
            throw;
        }
        count = 0;
    }

    public override void Flush() => FlushAsync(shutdown).GetAwaiter().GetResult();

    public override async Task FlushAsync(CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        shutdown.ThrowIfCancellationRequested();
        await SendFrame();
        try { await output.FlushAsync(shutdown).WaitAsync(shutdown); }
        catch { Failed = true; throw; }
    }

    public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
    public override void SetLength(long value) => throw new NotSupportedException();
}
