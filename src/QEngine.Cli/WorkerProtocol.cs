using System.Buffers.Binary;
using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Nodes;
using QEngine.Iceberg;

namespace QEngine.Cli;

internal static class WorkerProtocol
{
    internal const int MaxFrameBytes = 65536;

    public static async Task<int> Run(Stream input, Stream output, CancellationToken cancellation,
        Func<long>? getTimestamp = null)
    {
        // Reused for successive requests, with a fresh stream/count for each response.
        var plans = new WorkerPlanCache();
        var pages = new WorkerParquetPages();
        using var remoteCache = IcebergRemoteCache.CreateFromEnvironment();
        byte[] frame = new byte[sizeof(int) + MaxFrameBytes];
        try
        {
            while (!cancellation.IsCancellationRequested)
            {
                JsonObject request;
                Guid queryId;
                int requestBytes;
                try
                {
                    var next = await RequestReader.ReadFrame(input, cancellation).WaitAsync(cancellation);
                    if (next is null) return 0;
                    (request, requestBytes) = next.Value;
                    queryId = RequestReader.ReadQueryId(request, required: true)!.Value;
                }
                catch (Exception error) when (!cancellation.IsCancellationRequested)
                {
                    // Cannot correlate a bad frame or unidentifiable request. Do not try to resynchronize.
                    var diagnostic = RequestError.From(error, Guid.Empty, false);
                    await WriteError(output, diagnostic, cancellation);
                    return diagnostic.ExitCode;
                }

                using var deadline = new CancellationTokenSource();
                using var framed = new WorkerOutputStream(output, frame, cancellation);
                try
                {
                    int? timeoutMilliseconds = request["options"]?["timeoutMilliseconds"]?.GetValue<int>();
                    long started = timeoutMilliseconds.HasValue
                        ? getTimestamp is null ? Stopwatch.GetTimestamp() : getTimestamp()
                        : 0;
                    await RequestDispatch.Execute(request, input, framed, RequestMode.Worker, queryId, cancellation, deadline,
                        requestBytes <= WorkerPlanCache.MaxRequestBytes ? plans : null, pages, remoteCache: remoteCache);
                    if (timeoutMilliseconds is { } timeout)
                    {
                        long finished = getTimestamp is null ? Stopwatch.GetTimestamp() : getTimestamp();
                        // Every admitted worker action is read-only. Timer delivery can lag under
                        // CPU contention, so also check elapsed time before accepting success.
                        // Already-sent data frames remain followed by one terminal error frame.
                        if (Stopwatch.GetElapsedTime(started, finished).TotalMilliseconds >= timeout) deadline.Cancel();
                        deadline.Token.ThrowIfCancellationRequested();
                    }
                }
                catch (Exception error) when (!framed.Failed && !cancellation.IsCancellationRequested)
                {
                    await WriteError(output, RequestError.From(error, queryId, deadline.IsCancellationRequested), cancellation);
                    continue;
                }

                // The last data frame has been flushed. Reuse its storage for
                // the zero-length marker and matching UUID in one pipe write.
                BinaryPrimitives.WriteInt32LittleEndian(frame, 0);
                queryId.TryFormat(frame.AsSpan(sizeof(int), 36), out _, "D");
                await output.WriteAsync(frame.AsMemory(0, sizeof(int) + 36), cancellation).AsTask().WaitAsync(cancellation);
                await output.FlushAsync(cancellation).WaitAsync(cancellation);
            }
        }
        catch (Exception error) when (cancellation.IsCancellationRequested ||
            error is IOException or ObjectDisposedException or OperationCanceledException)
        {
            // The peer left or shutdown was requested. A broken response prefix must never be reused.
        }
        return cancellation.IsCancellationRequested ? 130 : 0;
    }

    private static async Task WriteError(Stream output, RequestError error, CancellationToken cancellation)
    {
        // JSON may escape a UTF-16 code unit into six bytes. Cap the message before serialization
        // to keep the envelope bounded, even for pathological input echoed by an exception.
        if (error.Message.Length > 10000)
            error = error with { Message = error.Message[..10000] + "…" };
        byte[] body = JsonSerializer.SerializeToUtf8Bytes(error);
        byte[] header = new byte[sizeof(int)];
        BinaryPrimitives.WriteInt32LittleEndian(header, -body.Length);
        await output.WriteAsync(header, cancellation).AsTask().WaitAsync(cancellation);
        await output.WriteAsync(body, cancellation).AsTask().WaitAsync(cancellation);
        await output.FlushAsync(cancellation).WaitAsync(cancellation);
    }
}
