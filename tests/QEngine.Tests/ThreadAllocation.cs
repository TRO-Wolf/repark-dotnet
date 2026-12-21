namespace QEngine.Tests;

internal static class ThreadAllocation
{
    // While other tests allocate, GC.GetAllocatedBytesForCurrentThread can read
    // up to about one 8 KiB allocation quantum high across a call that allocates
    // nothing, in roughly one sample in a hundred. Allocation by the code under
    // test appears in every repetition, so the least of a few keeps a tight
    // bound exact without failing on that noise.
    internal static long Least(Func<long> measure, int repetitions = 3)
    {
        long least = long.MaxValue;
        for (int i = 0; i < repetitions; i++)
            least = Math.Min(least, measure());
        return least;
    }
}
