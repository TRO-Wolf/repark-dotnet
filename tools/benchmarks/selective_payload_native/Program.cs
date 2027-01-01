using System.Diagnostics;
using System.Text.Json;
using RePark.Benchmarks;

if (args.Length != 1)
{
    Console.Error.WriteLine("Usage: selective_payload_native <generated TPC-H directory>");
    return 2;
}

// The input files are immutable for the whole experiment. Resolve membership
// before timing, just as a probe would borrow a complete resident index.
var scan = new PayloadScan(Path.GetFullPath(args[0]));
using var process = Process.GetCurrentProcess();
using var stop = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; stop.Cancel(); };
var reference = scan.Reference(stop.Token);
if (reference.Length == 0) throw new InvalidDataException("Expected a nonempty part selection.");

(int Readers, int Gap)[] modes = [(1, 0), (1, 32), (1, 256), (4, 0), (4, 32), (4, 256)];
foreach (var (readers, gap) in modes)
    scan.Check(readers, gap, reference, stop.Token);

// Rotate and reverse so every mode occupies each slot twice.
for (int round = 0; round < 2 * modes.Length; round++)
{
    for (int slot = 0; slot < modes.Length; slot++)
    {
        int position = round % 2 == 0 ? slot : modes.Length - 1 - slot;
        var (readers, gap) = modes[(position + round / 2) % modes.Length];
        long allocated = GC.GetTotalAllocatedBytes(precise: true);
        var cpu = process.TotalProcessorTime;
        long start = Stopwatch.GetTimestamp();
        var result = scan.Check(readers, gap, reference, stop.Token);
        var elapsed = Stopwatch.GetElapsedTime(start);
        var used = process.TotalProcessorTime - cpu;
        long bytes = GC.GetTotalAllocatedBytes(precise: true) - allocated;
        Console.WriteLine(JsonSerializer.Serialize(new
        {
            round, slot, readers, gap, selectedRows = reference.Length,
            elapsedMs = elapsed.TotalMilliseconds, cpuMs = used.TotalMilliseconds,
            allocatedBytes = bytes, result.SkippedValues, result.ScratchBytes,
            result.ReadCalls, result.SkipCalls, result.DecodedValues
        }));
    }
}
return 0;
