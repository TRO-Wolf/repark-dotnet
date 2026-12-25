using ParquetSharp;

namespace QEngine;

// Share a proxy across profiled local readers in one execution. Only native
// allocations routed through ReaderProperties are visible to this counter.
internal sealed class ParquetReaderPool : IDisposable
{
    private ReaderProperties? buffered, ordinary;
    internal ProxyMemoryPool Pool { get; } = new(MemoryPool.GetDefaultMemoryPool());

    internal ReaderProperties Properties(bool bufferInput)
    {
        if (!bufferInput) return ordinary ??= ReaderProperties.WithMemoryPool(Pool);
        return buffered ??= ParquetParallelScan.BufferedProperties(ReaderProperties.WithMemoryPool(Pool));
    }

    public void Dispose()
    {
        using var pool = Pool;
        using var first = ordinary;
        buffered?.Dispose();
    }
}
