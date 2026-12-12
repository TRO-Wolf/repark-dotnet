using System.Diagnostics;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using QEngine.Cli;
using Xunit;

namespace QEngine.Tests;

public sealed class WorkerDeadlineTests
{
    [Fact]
    public async Task DelayedTimerCannotAcceptExpiredResponseAndNextRequestStillSucceeds()
    {
        Guid expired = Guid.NewGuid(), following = Guid.NewGuid();
        using var input = Requests(Request(expired, int.MaxValue), Request(following));
        using var output = new MemoryStream();
        int timestamps = 0;
        long Clock() => timestamps++ == 0 ? 0 : checked(Stopwatch.Frequency * ((long)int.MaxValue / 1000 + 1));
        Assert.Equal(0, await WorkerProtocol.Run(input, output, default, Clock));
        Assert.Equal(2, timestamps); // No clock work for the following request without a timeout.
        output.Position = 0;
        using var reader = new BinaryReader(output, Encoding.UTF8, leaveOpen: true);
        Assert.True(ReadData(reader).Length > 0);
        int length = reader.ReadInt32();
        Assert.True(length < 0);
        using var error = JsonDocument.Parse(reader.ReadBytes(-length));
        Assert.Equal("deadline_exceeded", error.RootElement.GetProperty("code").GetString());
        Assert.Equal(expired, error.RootElement.GetProperty("queryId").GetGuid());
        Assert.True(ReadData(reader).Length > 0);
        Assert.Equal(0, reader.ReadInt32());
        Assert.Equal(following.ToString("D"), Encoding.ASCII.GetString(reader.ReadBytes(36)));
        Assert.Equal(output.Length, output.Position);
    }

    [Fact]
    public async Task CompletingBeforeDeadlineKeepsNormalTerminalFrame()
    {
        Guid query = Guid.NewGuid();
        using var input = Requests(Request(query, int.MaxValue));
        using var output = new MemoryStream();
        int timestamps = 0;
        Assert.Equal(0, await WorkerProtocol.Run(input, output, default, () => timestamps++));
        Assert.Equal(2, timestamps);
        output.Position = 0;
        using var reader = new BinaryReader(output, Encoding.UTF8, leaveOpen: true);
        Assert.True(ReadData(reader).Length > 0);
        Assert.Equal(0, reader.ReadInt32());
        Assert.Equal(query.ToString("D"), Encoding.ASCII.GetString(reader.ReadBytes(36)));
        Assert.Equal(output.Length, output.Position);
    }

    private static JsonObject Request(Guid query, int? timeout = null)
    {
        var request = new JsonObject { ["version"] = 3, ["action"] = "parseSql", ["queryId"] = query.ToString("D"),
            ["sql"] = "SELECT value FROM source" };
        if (timeout.HasValue) request["options"] = new JsonObject { ["timeoutMilliseconds"] = timeout.Value };
        return request;
    }

    private static MemoryStream Requests(params JsonObject[] requests)
    {
        var stream = new MemoryStream();
        using var writer = new BinaryWriter(stream, Encoding.UTF8, leaveOpen: true);
        foreach (var request in requests)
        {
            byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(request);
            writer.Write(bytes.Length);
            writer.Write(bytes);
        }
        stream.Position = 0;
        return stream;
    }

    private static byte[] ReadData(BinaryReader reader)
    {
        int size = reader.ReadInt32();
        Assert.InRange(size, 1, WorkerProtocol.MaxFrameBytes);
        byte[] bytes = reader.ReadBytes(size);
        Assert.Equal(size, bytes.Length);
        return bytes;
    }
}
