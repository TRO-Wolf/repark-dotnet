using System.Reflection;
using System.Runtime.InteropServices;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace RePark.Cli;

internal static class Program
{
    private static async Task<int> Main(string[] args)
    {
        using var phases = args is ["--merge-phase-profile"] ? new MergePhaseProfile() : null;
        if (args is ["--identity"])
        {
            Console.WriteLine(JsonSerializer.Serialize(new
            {
                engineVersion = typeof(Program).Assembly.GetName().Version!.ToString(3),
                framework = RuntimeInformation.FrameworkDescription,
                runtimeVersion = Environment.Version.ToString(),
                runtimeBuild = typeof(object).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion,
                architecture = RuntimeInformation.ProcessArchitecture.ToString(), protocol = 3,
                capabilities = new[] { "analyze", "analyzePartition", "executePartition", "executePartitionStream", "parseSql", "sqlStatement", "streamingStateStep", "icebergPin", "icebergFilePages", "icebergWrite", "icebergWriteChecked", "icebergRowMutation", "icebergRestSqlMerge", "icebergNamespace", "icebergReconcile", "icebergInspectUploads", "icebergEpochRejection", "icebergRecoverMergeStaging", "icebergInspectMergePromotion", "icebergFenceMerge", "icebergReserveMerge", "icebergRegisterReader", "icebergReleaseReader", "icebergLookupMerge", "icebergFormatUpgrade", "icebergRef", "icebergDelete", "icebergMetadataTable", "icebergMaintenance", "icebergRemoteCatalog", "icebergSortOrder", "icebergV3", "icebergGlue", "icebergS3Tables", "parquetGroups", "worker" }
            }));
            return 0;
        }
        if (args is ["--version"])
        {
            Console.WriteLine(typeof(Program).Assembly.GetName().Version!.ToString(3));
            return 0;
        }
        if (args is ["--help"] or ["-h"])
        {
            Console.WriteLine("RePark local host. Send one version-3 JSON request on stdin, use --stream-partition for framed JSON followed by Arrow IPC, or --worker for persistent framed requests and responses. Execute and analyze actions return Arrow IPC. --merge-phase-profile enables bounded SQL MERGE phase diagnostics on stderr.");
            return 0;
        }
        using var cancellation = new CancellationTokenSource();
        Console.CancelKeyPress += (_, e) => { e.Cancel = true; cancellation.Cancel(); };
        using var termination = OperatingSystem.IsWindows() ? null :
            PosixSignalRegistration.Create(PosixSignal.SIGTERM, signal =>
            {
                signal.Cancel = true;
                cancellation.Cancel();
            });
        if (args is ["--worker"])
        {
            using var workerInput = WorkerStandardIO.OpenInput();
            using var workerOutput = WorkerStandardIO.OpenOutput();
            return await WorkerProtocol.Run(workerInput, workerOutput, cancellation.Token);
        }
        using var input = Console.OpenStandardInput();
        using var output = Console.OpenStandardOutput();
        using var deadline = new CancellationTokenSource();
        var queryId = Guid.NewGuid();
        JsonObject? request = null;
        try
        {
            bool duplex = args is ["--stream-partition"];
            if (args.Length > 0 && !duplex && phases is null) throw new ArgumentException("Use --help or send a request on stdin.");
            using (phases?.Measure("request-read-parse"))
                request = duplex
                    ? (await RequestReader.ReadFrame(input, cancellation.Token) ?? throw new ArgumentException("Missing framed request.")).Body
                    : await RequestReader.ReadToEnd(input, cancellation.Token);
            queryId = RequestReader.ReadQueryId(request, required: false) ?? queryId;
            await RequestDispatch.Execute(request, input, output, duplex ? RequestMode.Duplex : RequestMode.OneShot,
                queryId, cancellation.Token, deadline, mergeProfile: phases);
            phases?.Emit(request, queryId, true);
            return 0;
        }
        catch (Exception error)
        {
            var diagnostic = RequestError.From(error, queryId, deadline.IsCancellationRequested);
            phases?.Emit(request, queryId, false);
            Console.Error.WriteLine(JsonSerializer.Serialize(diagnostic));
            return diagnostic.ExitCode;
        }
    }
}
