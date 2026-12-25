namespace QEngine.Iceberg;

/// <summary>Owns execution-scoped block transfers independently of any one reader.</summary>
internal sealed class IcebergS3BlockReads
{
    internal readonly record struct Block(long Offset, byte[] Bytes);

    private sealed class Flight(string key, long offset)
    {
        internal readonly string Key = key;
        internal readonly long Offset = offset;
        internal readonly Lock CancellationGate = new();
        internal readonly CancellationTokenSource Cancellation = new();
        internal readonly TaskCompletionSource<Block> Completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal int Readers;
        internal bool Finished;
        internal bool CancellationDisposed;
        internal bool Cancelling;
        internal bool TransferFinished;
    }

    private readonly Lock gate = new();
    private readonly Dictionary<string, Flight> flights = new(StringComparer.Ordinal);

    internal int Count { get { lock (gate) return flights.Count; } }
    internal int ReaderCount { get { lock (gate) return flights.Values.Sum(flight => flight.Readers); } }

    internal Block Read(string key, long offset, string? parentKey, Func<Block?> cached,
        Func<CancellationToken, Task<byte[]>> fetch, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        Flight flight;
        bool start;
        lock (gate)
        {
            // Lookup and registration share the completion gate. A finished transfer cannot
            // disappear between a cache miss and joining its flight, including a wide parent.
            token.ThrowIfCancellationRequested();
            Block? cachedBlock = cached();
            // A disk lookup can block. Do not register a new transfer on a
            // cancelled miss or advance the stream with a cancelled hit.
            token.ThrowIfCancellationRequested();
            if (cachedBlock is { } hit) return hit;
            start = !flights.TryGetValue(key, out flight!) &&
                !(parentKey is not null && flights.TryGetValue(parentKey, out flight!));
            if (start) flights.Add(key, flight = new(key, offset));
            flight.Readers++;
        }
        if (start) _ = CompleteAsync(flight, fetch);
        return Wait(flight, token);
    }

    private Block Wait(Flight flight, CancellationToken token)
    {
        try { return flight.Completion.Task.WaitAsync(token).GetAwaiter().GetResult(); }
        finally
        {
            bool cancel;
            lock (gate)
            {
                cancel = --flight.Readers == 0 && !flight.Finished;
                if (cancel) Remove(flight);
            }
            if (cancel)
            {
                try { Cancel(flight); }
                finally
                {
                    // Drain before returning so the caller can safely dispose FileIO/cache.
                    try { flight.Completion.Task.GetAwaiter().GetResult(); }
                    catch (Exception) { }
                }
            }
        }
    }

    private async Task CompleteAsync(Flight flight, Func<CancellationToken, Task<byte[]>> fetch)
    {
        byte[]? data = null;
        Exception? failure = null;
        try
        {
            data = await fetch(flight.Cancellation.Token).ConfigureAwait(false);
        }
        catch (Exception error) { failure = error; }
        finally
        {
            lock (gate)
            {
                flight.Finished = true;
                Remove(flight);
            }
            lock (flight.CancellationGate)
            {
                flight.TransferFinished = true;
                if (!flight.Cancelling) DisposeCancellation(flight);
            }
        }
        if (failure is OperationCanceledException cancelled)
            flight.Completion.TrySetCanceled(cancelled.CancellationToken);
        else if (failure is not null)
        {
            flight.Completion.TrySetException(failure);
            // Every waiter may have cancelled just as the transfer finished.
            _ = flight.Completion.Task.Exception;
        }
        else flight.Completion.TrySetResult(new(flight.Offset, data!));
    }

    private static void Cancel(Flight flight)
    {
        lock (flight.CancellationGate)
        {
            if (flight.CancellationDisposed) return;
            flight.Cancelling = true;
        }
        try { flight.Cancellation.Cancel(); }
        finally
        {
            lock (flight.CancellationGate)
            {
                flight.Cancelling = false;
                if (flight.TransferFinished) DisposeCancellation(flight);
            }
        }
    }

    private static void DisposeCancellation(Flight flight)
    {
        flight.CancellationDisposed = true;
        flight.Cancellation.Dispose();
    }

    private void Remove(Flight flight)
    {
        if (flights.TryGetValue(flight.Key, out var current) && ReferenceEquals(current, flight))
            flights.Remove(flight.Key);
    }
}
