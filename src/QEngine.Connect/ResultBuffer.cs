using Grpc.Core;

namespace QEngine.Connect;

/// <summary>Bound IPC serialization, including the schema and end marker, before allocating response bytes.</summary>
internal sealed class ResultBuffer : MemoryStream
{
    private const int Limit = 7 << 20;

    private void Reserve(long end)
    {
        if (end > Limit)
            throw new RpcException(new Status(StatusCode.ResourceExhausted, "Arrow result batch exceeds 7 MiB."));
        // MemoryStream can double its capacity even when the next write fits within the cap.
        if (end > Capacity && Capacity > Limit / 2) Capacity = Limit;
    }

    public override void Write(byte[] buffer, int offset, int count)
    {
        Reserve(Position + count);
        base.Write(buffer, offset, count);
    }

    public override void Write(ReadOnlySpan<byte> buffer)
    {
        Reserve(Position + buffer.Length);
        base.Write(buffer);
    }

    public override void WriteByte(byte value)
    {
        Reserve(Position + 1);
        base.WriteByte(value);
    }

    public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
    {
        Reserve(Position + buffer.Length);
        return base.WriteAsync(buffer, cancellationToken);
    }

    public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
    {
        Reserve(Position + count);
        return base.WriteAsync(buffer, offset, count, cancellationToken);
    }

    public override void SetLength(long value)
    {
        Reserve(value);
        base.SetLength(value);
    }
}
