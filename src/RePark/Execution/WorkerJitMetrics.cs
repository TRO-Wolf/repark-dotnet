using System.Runtime;

namespace QEngine;

/// <summary>
/// Process-wide runtime compilation counter deltas over a profiled enumeration.
/// Includes concurrent work. Compilation time is neither wall time nor a count of blocked query time.
/// </summary>
public sealed record WorkerJitMetrics(long CompiledMethods, long CompiledILBytes, double CompilationMilliseconds);

internal readonly record struct WorkerJitSample(long Methods, long ILBytes, TimeSpan CompilationTime)
{
    internal static WorkerJitSample Capture() => new(JitInfo.GetCompiledMethodCount(),
        JitInfo.GetCompiledILBytes(), JitInfo.GetCompilationTime());

    internal WorkerJitMetrics Since(WorkerJitSample start) =>
        new(Methods - start.Methods, ILBytes - start.ILBytes, (CompilationTime - start.CompilationTime).TotalMilliseconds);
}
