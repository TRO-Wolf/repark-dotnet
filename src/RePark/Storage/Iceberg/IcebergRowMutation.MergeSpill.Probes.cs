namespace QEngine;

public static partial class IcebergRowMutation
{
    internal sealed partial class MergeSpill
    {
        private const int ProbeSlots = 16;
        private readonly long maxProbeBytes;
        private readonly ProbeEntry[] probes = new ProbeEntry[ProbeSlots];
        private ResourceAccount? probeMemory;
        private long probeBytes;
        private int probeMisses;
        internal long CachedProbeBytes => probeBytes;

        private readonly record struct ProbeEntry(byte[]? Key, MergeInput? Input, long Bytes);

        // Cached rows belong to one target window. Optional admission never displaces
        // mandatory match state: release the cache before retrying a refused reservation.
        internal void BeginProbeWindow(ResourceAccount account)
        {
            EndProbeWindow();
            probeMemory = account;
        }

        internal void EndProbeWindow()
        {
            try { CommitMatches(); }
            finally
            {
                ClearProbeCache();
                probeMemory = null;
                probeMisses = 0;
            }
        }

        internal void ReserveProbe(ResourceAccount account, long bytes)
        {
            if (account.TryReserve(bytes)) return;
            ClearProbeCache();
            account.Reserve(bytes);
        }

        private void ClearProbeCache()
        {
            if (probeBytes == 0) return;
            System.Array.Clear(probes);
            probeMemory!.Release(probeBytes);
            probeBytes = 0;
        }

        private int ProbeSlot(byte[] key)
        {
            if (probeMemory is null || probeMisses >= 4 * ProbeSlots || key.Length > maxProbeBytes) return -1;
            uint hash = 2166136261;
            foreach (byte value in key) hash = unchecked((hash ^ value) * 16777619);
            return (int)(hash & (ProbeSlots - 1));
        }

        private void CacheProbe(int slot, byte[] key, MergeInput? input)
        {
            if (slot < 0) return;
            long bytes = checked(64 + RetainedSize.Scalar(key) + (input is null ? 0 : RetainedSize.Row(input.Values)));
            if (bytes > maxProbeBytes) return;
            long previous = probes[slot].Bytes;
            if (bytes > maxProbeBytes - probeBytes + previous) return;
            if (bytes > previous && !probeMemory!.TryReserve(bytes - previous)) return;
            if (previous > bytes) probeMemory!.Release(previous - bytes);
            probes[slot] = new(key, input, bytes);
            probeBytes += bytes - previous;
        }
    }
}
