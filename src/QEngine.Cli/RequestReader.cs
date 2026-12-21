using System.Buffers.Binary;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using QEngine;

namespace QEngine.Cli;

internal static class RequestReader
{
    private const int MaxRequestBytes = 4 * 1024 * 1024;

    // EOF at a frame boundary means the caller has no more requests.
    public static async Task<(JsonObject Body, int Bytes)?> ReadFrame(Stream input, CancellationToken token)
    {
        byte[] header = new byte[sizeof(int)];
        int read = await input.ReadAsync(header, token);
        if (read == 0) return null;
        try
        {
            await input.ReadExactlyAsync(header.AsMemory(read), token);
            int length = BinaryPrimitives.ReadInt32LittleEndian(header);
            if (length <= 0 || length > MaxRequestBytes)
                throw new ArgumentException("Framed request size must be between 1 byte and 4 MiB.");
            byte[] request = new byte[length];
            await input.ReadExactlyAsync(request, token);
            return (Parse(request), length);
        }
        catch (EndOfStreamException error)
        {
            throw new ArgumentException("Truncated request frame.", error);
        }
    }

    public static async Task<JsonObject> ReadToEnd(Stream input, CancellationToken token)
    {
        using var body = new MemoryStream();
        byte[] buffer = new byte[16384];
        int read;
        while ((read = await input.ReadAsync(buffer, token)) != 0)
        {
            if (body.Length + read > MaxRequestBytes) throw new ArgumentException("Request exceeds 4 MiB.");
            body.Write(buffer, 0, read);
        }
        return Parse(body.GetBuffer().AsSpan(0, checked((int)body.Length)));
    }

    private static JsonObject Parse(ReadOnlySpan<byte> bytes) =>
        JsonNode.Parse(bytes) as JsonObject ?? throw new ArgumentException("Expected a JSON request object.");

    public static Guid? ReadQueryId(JsonObject request, bool required)
    {
        if (request["queryId"] is null && !required) return null;
        if (request["queryId"] is not JsonValue value || !value.TryGetValue<string>(out var text) ||
            !Guid.TryParseExact(text, "D", out var queryId) || text.Length != 36)
            throw new ArgumentException("queryId must be a UUID.");
        return queryId;
    }
}

internal sealed record RequestError(
    [property: JsonPropertyName("queryId")] Guid QueryId,
    [property: JsonPropertyName("code")] string Code,
    [property: JsonPropertyName("message")] string Message)
{
    [JsonIgnore]
    public int ExitCode => Code == "cancelled" ? 130 : 1;

    public static RequestError From(Exception error, Guid queryId, bool deadlineExceeded) =>
        new(queryId, error switch
        {
            OperationCanceledException when deadlineExceeded => "deadline_exceeded",
            OperationCanceledException => "cancelled",
            SqlStatementException statement => statement.Code,
            Iceberg.IcebergConflictException => "iceberg_conflict",
            Iceberg.IcebergCommitUnknownException => "iceberg_commit_unknown",
            StateLimitException => "resource_limit",
            OverflowException => "numeric_overflow",
            DivideByZeroException => "division_by_zero",
            IOException or UnauthorizedAccessException => "io_error",
            FormatException or JsonException or ArgumentException or InvalidOperationException
                or KeyNotFoundException or NotSupportedException or InvalidDataException => "invalid_query",
            _ => "execution_error",
        }, error.Message);
}
