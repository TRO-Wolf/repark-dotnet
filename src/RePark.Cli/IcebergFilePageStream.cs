using System.Globalization;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using QEngine.Iceberg;

namespace QEngine.Cli;

/// <summary>One authorized catalog load, one pinned Arrow stream, one record batch per inventory page.</summary>
internal static class IcebergFilePageStream
{
    internal static async Task WriteAsync(JsonObject request, Stream output, CancellationToken token)
    {
        var options = new IcebergFilePageOptions
        {
            MaxFilesPerPage = request["pageSize"]?.GetValue<int>() ?? 1024,
            MaxBytesPerPage = request["maxPageBytes"]?.GetValue<int>() ?? 1 << 20
        };
        options.Validate();
        if (request["remote"] is not null)
        {
            if (request["root"] is not null || request["catalog"] is not null || request["logicalPrefix"] is not null)
                throw new ArgumentException("Choose either local or remote Iceberg settings.");
            // Keep host policy and FileIO alive until the last page, including on early disposal.
            using var context = IcebergRemoteRequests.Open(request, out var remoteIdentifier);
            IcebergTable remoteTable;
            try { remoteTable = await context.LoadTableAsync(remoteIdentifier, token); }
            catch (OperationCanceledException) { throw; }
            catch (KeyNotFoundException) { throw new KeyNotFoundException("Remote Iceberg inventory table was not found."); }
            catch (Exception error) when (error is IOException or HttpRequestException or UnauthorizedAccessException)
            { throw new IOException("Remote Iceberg inventory could not load authorized table metadata."); }
            catch (Exception error) when (error is ArgumentException or InvalidDataException or System.Text.Json.JsonException or FormatException)
            { throw new InvalidDataException("Remote Iceberg inventory received invalid table metadata."); }
            await WriteTableAsync(remoteTable, request, options, output, token);
            return;
        }
        var (catalog, identifier) = IcebergRequests.LocalTarget(request);
        await WriteTableAsync(await catalog.LoadTableAsync(identifier, token), request, options, output, token);
    }

    private static async Task WriteTableAsync(IcebergTable table, JsonObject request, IcebergFilePageOptions options,
        Stream output, CancellationToken token)
    {
        var pin = IcebergScanPin.Create(table, request["snapshotId"]?.GetValue<long>());
        var schema = new Schema(
        [
            new Field("file_path", StringType.Default, false),
            new Field("file_size_in_bytes", Int64Type.Default, false),
            new Field("record_count", Int64Type.Default, false),
            new Field("spec_id", Int32Type.Default, false),
            new Field("content", Int32Type.Default, false),
            new Field("file_format", StringType.Default, false)
        ], new Dictionary<string, string>
        {
            ["iceberg.table_uuid"] = pin.TableUuid,
            ["iceberg.snapshot_id"] = pin.SnapshotId?.ToString(CultureInfo.InvariantCulture) ?? "none",
            ["iceberg.metadata_sha256"] = pin.MetadataSha256
        });

        using var writer = new ArrowStreamWriter(output, schema, leaveOpen: true);
        await writer.WriteStartAsync(token);
        await output.FlushAsync(token);
        await foreach (var page in IcebergFileInspection.FilePagesAsync(table, options, pin.SnapshotId, token))
        {
            using var batch = ToBatch(page.Files, schema, token);
            await writer.WriteRecordBatchAsync(batch, token);
            await output.FlushAsync(token);
        }
        await writer.WriteEndAsync(token);
        await output.FlushAsync(token);
    }

    private static RecordBatch ToBatch(IReadOnlyList<IcebergFileInfo> files, Schema schema, CancellationToken token)
    {
        var paths = new StringArray.Builder();
        var sizes = new Int64Array.Builder();
        var counts = new Int64Array.Builder();
        var specs = new Int32Array.Builder();
        var contents = new Int32Array.Builder();
        var formats = new StringArray.Builder();
        foreach (var file in files)
        {
            token.ThrowIfCancellationRequested();
            paths.Append(file.FilePath);
            sizes.Append(file.FileSizeInBytes);
            counts.Append(file.RecordCount);
            specs.Append(file.SpecId);
            contents.Append((int)file.Content);
            formats.Append(file.FileFormat);
        }
        return new RecordBatch(schema,
            [paths.Build(), sizes.Build(), counts.Build(), specs.Build(), contents.Build(), formats.Build()], files.Count);
    }
}
