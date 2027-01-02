using System.Buffers;
using Apache.Arrow.Memory;

namespace RePark;

// Arrow owns the rental through the last retained slice. Clear excess
// capacity because the pool can return a larger bucket for a short batch.
internal sealed class PooledArrowAllocator : MemoryAllocator
{
    internal static readonly PooledArrowAllocator Shared = new();

    private PooledArrowAllocator() : base(64) { }

    protected override IMemoryOwner<byte> AllocateInternal(int length, out int bytesAllocated)
    {
        var owner = MemoryPool<byte>.Shared.Rent(length);
        bytesAllocated = owner.Memory.Length;
        owner.Memory.Span[length..].Clear();
        return owner;
    }
}
