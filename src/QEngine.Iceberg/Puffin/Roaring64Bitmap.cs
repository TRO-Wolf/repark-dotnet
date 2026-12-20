using System.Buffers.Binary;
using System.Numerics;

namespace QEngine.Iceberg;

/// <summary>
/// 64-bit Roaring bitmap in the portable Roaring64 binary format required by Iceberg v3 deletion vectors.
/// Supports array, bitset, and run containers for full cross-engine interoperability.
/// </summary>
public sealed class Roaring64Bitmap
{
    private const ushort SerialCookieNoRun = 12346;
    private const ushort SerialCookie = 12347;
    private const int ArrayMaxCardinality = 4096;
    private const int BitsetWords = 1024;
    private const int MaxHighKeys = 1_000_000;
    private const int MaxContainersPerHighKey = 65_536;

    private readonly SortedDictionary<uint, SortedDictionary<ushort, Container>> highMaps = new();
    public long Count { get; private set; }
    public bool IsEmpty => Count == 0;

    public bool Add(long value)
    {
        if (value < 0) throw new ArgumentOutOfRangeException(nameof(value), "Row positions must be non-negative.");
        ulong u = (ulong)value;
        uint high = (uint)(u >> 32);
        ushort mid = (ushort)((u >> 16) & 0xFFFF);
        ushort low = (ushort)(u & 0xFFFF);
        if (!highMaps.TryGetValue(high, out var map))
            highMaps[high] = map = new();
        if (!map.TryGetValue(mid, out var container))
            map[mid] = container = Container.CreateArray();
        if (!container.Add(low)) return false;
        Count++;
        return true;
    }

    public bool Remove(long value)
    {
        if (value < 0) return false;
        ulong u = (ulong)value;
        uint high = (uint)(u >> 32);
        ushort mid = (ushort)((u >> 16) & 0xFFFF);
        ushort low = (ushort)(u & 0xFFFF);
        if (!highMaps.TryGetValue(high, out var map) || !map.TryGetValue(mid, out var container))
            return false;
        if (!container.Remove(low)) return false;
        Count--;
        if (container.Cardinality == 0)
        {
            map.Remove(mid);
            if (map.Count == 0) highMaps.Remove(high);
        }
        return true;
    }

    public bool Contains(long value)
    {
        if (value < 0) return false;
        ulong u = (ulong)value;
        return highMaps.TryGetValue((uint)(u >> 32), out var map) &&
               map.TryGetValue((ushort)((u >> 16) & 0xFFFF), out var container) &&
               container.Contains((ushort)(u & 0xFFFF));
    }

    public void UnionWith(Roaring64Bitmap other)
    {
        ArgumentNullException.ThrowIfNull(other);
        if (ReferenceEquals(this, other) || other.Count == 0) return;
        foreach (var (high, otherMap) in other.highMaps)
        {
            if (!highMaps.TryGetValue(high, out var map))
                highMaps[high] = map = new();
            foreach (var (mid, otherContainer) in otherMap)
            {
                if (!map.TryGetValue(mid, out var container))
                {
                    map[mid] = otherContainer.Clone();
                    Count += otherContainer.Cardinality;
                }
                else
                {
                    Count += container.UnionWith(otherContainer);
                }
            }
        }
    }

    public Roaring64Bitmap Clone()
    {
        var copy = new Roaring64Bitmap { Count = Count };
        foreach (var (high, map) in highMaps)
        {
            var mapCopy = new SortedDictionary<ushort, Container>();
            foreach (var (mid, c) in map) mapCopy[mid] = c.Clone();
            copy.highMaps[high] = mapCopy;
        }
        return copy;
    }

    public long EstimatedMemoryBytes
    {
        get
        {
            long bytes = 64L;
            foreach (var (_, map) in highMaps)
            {
                bytes += 128L;
                foreach (var (_, c) in map)
                    bytes += 64L + c.EstimatedMemoryBytes;
            }
            return bytes;
        }
    }

    public bool TryGetMinMax(out long min, out long max)
    {
        if (Count == 0)
        {
            min = max = 0;
            return false;
        }
        uint firstHigh = 0, lastHigh = 0;
        SortedDictionary<ushort, Container>? firstMap = null, lastMap = null;
        bool hasFirst = false;
        foreach (var (h, m) in highMaps)
        {
            if (m.Count == 0) continue;
            if (!hasFirst) { firstHigh = h; firstMap = m; hasFirst = true; }
            lastHigh = h; lastMap = m;
        }
        if (!hasFirst || firstMap is null || lastMap is null)
        {
            min = max = 0;
            return false;
        }
        ushort firstMid = 0; Container? firstC = null;
        foreach (var (mid, c) in firstMap) { firstMid = mid; firstC = c; break; }
        ushort lastMid = 0; Container? lastC = null;
        foreach (var (mid, c) in lastMap) { lastMid = mid; lastC = c; }
        min = (long)(((ulong)firstHigh << 32) | ((ulong)firstMid << 16) | firstC!.Min());
        max = (long)(((ulong)lastHigh << 32) | ((ulong)lastMid << 16) | lastC!.Max());
        return true;
    }

    public IEnumerable<long> EnumeratePositions()
    {
        foreach (var (high, map) in highMaps)
        {
            ulong highBase = (ulong)high << 32;
            foreach (var (mid, container) in map)
            {
                ulong prefix = highBase | ((ulong)mid << 16);
                foreach (ushort low in container.Enumerate())
                    yield return (long)(prefix | low);
            }
        }
    }

    public byte[] SerializePortable()
    {
        using var ms = new MemoryStream();
        Span<byte> buf8 = stackalloc byte[8];
        BinaryPrimitives.WriteInt64LittleEndian(buf8, highMaps.Count);
        ms.Write(buf8);
        Span<byte> buf4 = stackalloc byte[4];
        foreach (var (high, map) in highMaps)
        {
            BinaryPrimitives.WriteUInt32LittleEndian(buf4, high);
            ms.Write(buf4);
            WriteRoaring32Portable(ms, map);
        }
        return ms.ToArray();
    }

    public static Roaring64Bitmap DeserializePortable(ReadOnlySpan<byte> data, long maxPositions = 100_000_000)
    {
        if (data.Length < 8) throw new InvalidDataException("Truncated Roaring64 portable header.");
        long highCount = BinaryPrimitives.ReadInt64LittleEndian(data[..8]);
        if (highCount < 0 || highCount > MaxHighKeys)
            throw new InvalidDataException("Invalid Roaring64 high-key count.");
        var result = new Roaring64Bitmap();
        int pos = 8;
        uint? prevHigh = null;
        for (long i = 0; i < highCount; i++)
        {
            if (pos + 4 > data.Length) throw new InvalidDataException("Truncated Roaring64 high key.");
            uint high = BinaryPrimitives.ReadUInt32LittleEndian(data.Slice(pos, 4));
            if (high > int.MaxValue)
                throw new InvalidDataException("Roaring64 high key exceeds signed 64-bit row position range.");
            if (prevHigh.HasValue && high <= prevHigh.Value)
                throw new InvalidDataException("Roaring64 high keys must be strictly ascending.");
            prevHigh = high;
            pos += 4;
            var map = ReadRoaring32Portable(data, ref pos, maxPositions - result.Count, out long added);
            result.Count = checked(result.Count + added);
            if (map.Count > 0) result.highMaps[high] = map;
        }
        if (pos != data.Length) throw new InvalidDataException("Trailing bytes after Roaring64 portable payload.");
        return result;
    }

    private static void WriteRoaring32Portable(MemoryStream ms, SortedDictionary<ushort, Container> map)
    {
        int size = map.Count;
        var keys = new ushort[size];
        var containers = new Container[size];
        var runs = new List<(ushort Start, ushort LengthMinusOne)>?[size];
        bool hasRuns = false;
        int idx = 0;
        foreach (var (k, c) in map)
        {
            keys[idx] = k;
            containers[idx] = c;
            var runList = c.TryBuildCompactRuns();
            if (runList is not null) { runs[idx] = runList; hasRuns = true; }
            idx++;
        }

        Span<byte> tmp4 = stackalloc byte[4];
        if (hasRuns)
        {
            uint cookieAndSize = SerialCookie | ((uint)(size - 1) << 16);
            BinaryPrimitives.WriteUInt32LittleEndian(tmp4, cookieAndSize);
            ms.Write(tmp4);
            byte[] runBits = new byte[(size + 7) / 8];
            for (int i = 0; i < size; i++)
                if (runs[i] is not null) runBits[i >> 3] |= (byte)(1 << (i & 7));
            ms.Write(runBits);
        }
        else
        {
            BinaryPrimitives.WriteUInt32LittleEndian(tmp4, SerialCookieNoRun);
            ms.Write(tmp4);
            BinaryPrimitives.WriteInt32LittleEndian(tmp4, size);
            ms.Write(tmp4);
        }

        Span<byte> pair = stackalloc byte[4];
        for (int i = 0; i < size; i++)
        {
            BinaryPrimitives.WriteUInt16LittleEndian(pair[..2], keys[i]);
            BinaryPrimitives.WriteUInt16LittleEndian(pair[2..4], (ushort)(containers[i].Cardinality - 1));
            ms.Write(pair);
        }

        bool writeOffsets = !hasRuns || size >= 4;
        if (writeOffsets)
        {
            int headerSize = hasRuns ? 4 + (size + 7) / 8 + 4 * size + 4 * size : 8 + 4 * size + 4 * size;
            int runningOffset = headerSize;
            for (int i = 0; i < size; i++)
            {
                BinaryPrimitives.WriteInt32LittleEndian(tmp4, runningOffset);
                ms.Write(tmp4);
                runningOffset = checked(runningOffset + ContainerSerializedSize(containers[i], runs[i]));
            }
        }

        Span<byte> u16 = stackalloc byte[2];
        Span<byte> u64 = stackalloc byte[8];
        for (int i = 0; i < size; i++)
        {
            if (runs[i] is { } r)
            {
                BinaryPrimitives.WriteUInt16LittleEndian(u16, (ushort)r.Count);
                ms.Write(u16);
                foreach (var (start, lenMinusOne) in r)
                {
                    BinaryPrimitives.WriteUInt16LittleEndian(u16, start); ms.Write(u16);
                    BinaryPrimitives.WriteUInt16LittleEndian(u16, lenMinusOne); ms.Write(u16);
                }
            }
            else if (containers[i].Cardinality <= ArrayMaxCardinality)
            {
                foreach (ushort v in containers[i].Enumerate())
                {
                    BinaryPrimitives.WriteUInt16LittleEndian(u16, v);
                    ms.Write(u16);
                }
            }
            else
            {
                foreach (ulong w in containers[i].GetBitsetWords())
                {
                    BinaryPrimitives.WriteUInt64LittleEndian(u64, w);
                    ms.Write(u64);
                }
            }
        }
    }

    private static int ContainerSerializedSize(Container c, List<(ushort Start, ushort LengthMinusOne)>? runs) =>
        runs is not null ? 2 + runs.Count * 4
        : c.Cardinality <= ArrayMaxCardinality ? c.Cardinality * 2
        : BitsetWords * 8;

    private static SortedDictionary<ushort, Container> ReadRoaring32Portable(ReadOnlySpan<byte> data, ref int pos,
        long remainingBudget, out long totalCount)
    {
        int startPos = pos;
        if (pos + 4 > data.Length) throw new InvalidDataException("Truncated Roaring32 cookie.");
        uint cookieField = BinaryPrimitives.ReadUInt32LittleEndian(data.Slice(pos, 4));
        pos += 4;
        ushort cookie = (ushort)(cookieField & 0xFFFF);
        int size;
        byte[]? runBits = null;
        if (cookie == SerialCookie)
        {
            size = (int)(cookieField >> 16) + 1;
            int runByteCount = (size + 7) / 8;
            if (pos + runByteCount > data.Length) throw new InvalidDataException("Truncated Roaring32 run bitmap.");
            runBits = data.Slice(pos, runByteCount).ToArray();
            pos += runByteCount;
        }
        else if (cookie == SerialCookieNoRun)
        {
            if (pos + 4 > data.Length) throw new InvalidDataException("Truncated Roaring32 container count.");
            size = BinaryPrimitives.ReadInt32LittleEndian(data.Slice(pos, 4));
            pos += 4;
        }
        else throw new InvalidDataException($"Unsupported Roaring32 cookie {cookie}.");

        if (size < 0 || size > MaxContainersPerHighKey)
            throw new InvalidDataException("Invalid Roaring32 container count.");
        if (pos + size * 4 > data.Length) throw new InvalidDataException("Truncated Roaring32 key/cardinality table.");

        var keys = new ushort[size];
        var cards = new int[size];
        int? prevKey = null;
        for (int i = 0; i < size; i++)
        {
            keys[i] = BinaryPrimitives.ReadUInt16LittleEndian(data.Slice(pos, 2));
            cards[i] = BinaryPrimitives.ReadUInt16LittleEndian(data.Slice(pos + 2, 2)) + 1;
            if (prevKey.HasValue && keys[i] <= prevKey.Value)
                throw new InvalidDataException("Roaring32 container keys must be strictly ascending.");
            prevKey = keys[i];
            pos += 4;
        }

        bool hasOffsets = runBits is null || size >= 4;
        if (hasOffsets)
        {
            if (pos + size * 4 > data.Length) throw new InvalidDataException("Truncated Roaring32 offset header.");
            pos += size * 4;
        }

        var map = new SortedDictionary<ushort, Container>();
        totalCount = 0;
        for (int i = 0; i < size; i++)
        {
            if (cards[i] > remainingBudget - totalCount)
                throw new InvalidDataException("Roaring64 bitmap exceeds maximum position limit.");
            bool isRun = runBits is not null && (runBits[i >> 3] & (1 << (i & 7))) != 0;
            Container c;
            if (isRun)
            {
                if (pos + 2 > data.Length) throw new InvalidDataException("Truncated Roaring32 run container.");
                int numRuns = BinaryPrimitives.ReadUInt16LittleEndian(data.Slice(pos, 2));
                pos += 2;
                if (pos + numRuns * 4 > data.Length) throw new InvalidDataException("Truncated Roaring32 run pairs.");
                c = cards[i] <= ArrayMaxCardinality ? Container.CreateArray() : Container.CreateBitset();
                int decoded = 0;
                int prevEnd = -2;
                for (int r = 0; r < numRuns; r++)
                {
                    ushort runStart = BinaryPrimitives.ReadUInt16LittleEndian(data.Slice(pos, 2));
                    ushort runLenMinusOne = BinaryPrimitives.ReadUInt16LittleEndian(data.Slice(pos + 2, 2));
                    pos += 4;
                    if (r > 0 && runStart <= prevEnd + 1)
                        throw new InvalidDataException("Roaring32 runs must be strictly ascending, non-overlapping, and non-adjacent.");
                    int end = runStart + runLenMinusOne;
                    if (end > 65535) throw new InvalidDataException("Invalid Roaring32 run range.");
                    prevEnd = end;
                    for (int v = runStart; v <= end; v++)
                    {
                        if (c.Add((ushort)v)) decoded++;
                    }
                }
                if (decoded != cards[i]) throw new InvalidDataException("Roaring32 run container cardinality mismatch.");
            }
            else if (cards[i] <= ArrayMaxCardinality)
            {
                int bytesNeeded = cards[i] * 2;
                if (pos + bytesNeeded > data.Length) throw new InvalidDataException("Truncated Roaring32 array container.");
                ushort[] values = new ushort[cards[i]];
                int? prevVal = null;
                for (int j = 0; j < cards[i]; j++)
                {
                    ushort val = BinaryPrimitives.ReadUInt16LittleEndian(data.Slice(pos + j * 2, 2));
                    if (prevVal.HasValue && val <= prevVal.Value)
                        throw new InvalidDataException("Roaring32 array container values must be strictly ascending.");
                    prevVal = val;
                    values[j] = val;
                }
                pos += bytesNeeded;
                c = Container.FromSortedArray(values);
            }
            else
            {
                int bytesNeeded = BitsetWords * 8;
                if (pos + bytesNeeded > data.Length) throw new InvalidDataException("Truncated Roaring32 bitset container.");
                ulong[] words = new ulong[BitsetWords];
                int pop = 0;
                for (int w = 0; w < BitsetWords; w++)
                {
                    words[w] = BinaryPrimitives.ReadUInt64LittleEndian(data.Slice(pos + w * 8, 8));
                    pop += BitOperations.PopCount(words[w]);
                }
                pos += bytesNeeded;
                if (pop != cards[i]) throw new InvalidDataException("Roaring32 bitset container cardinality mismatch.");
                c = Container.FromBitset(words, pop);
            }
            totalCount += cards[i];
            map[keys[i]] = c;
        }
        _ = startPos;
        return map;
    }

    private sealed class Container
    {
        private List<ushort>? array;
        private ulong[]? bits;
        public int Cardinality { get; private set; }

        public static Container CreateArray() => new() { array = [] };
        public static Container CreateBitset() => new() { bits = new ulong[BitsetWords] };
        public static Container FromSortedArray(ushort[] values) => new() { array = [.. values], Cardinality = values.Length };
        public static Container FromBitset(ulong[] words, int card) => new() { bits = words, Cardinality = card };

        public long EstimatedMemoryBytes =>
            bits is not null ? (BitsetWords * 8L) + 64L : (array!.Capacity * 2L) + 64L;

        public Container Clone() =>
            bits is not null
                ? new Container { bits = (ulong[])bits.Clone(), Cardinality = Cardinality }
                : new Container { array = [.. array!], Cardinality = Cardinality };

        public ushort Min()
        {
            if (array is not null) return array[0];
            for (int w = 0; w < BitsetWords; w++)
                if (bits![w] != 0) return (ushort)((w << 6) + BitOperations.TrailingZeroCount(bits[w]));
            throw new InvalidOperationException("Empty Roaring container.");
        }

        public ushort Max()
        {
            if (array is not null) return array[^1];
            for (int w = BitsetWords - 1; w >= 0; w--)
                if (bits![w] != 0) return (ushort)((w << 6) + 63 - BitOperations.LeadingZeroCount(bits[w]));
            throw new InvalidOperationException("Empty Roaring container.");
        }

        public int UnionWith(Container other)
        {
            if (other.Cardinality == 0) return 0;
            int before = Cardinality;
            if (other.bits is not null)
            {
                if (bits is null) ConvertToBitset();
                int pop = 0;
                for (int w = 0; w < BitsetWords; w++)
                {
                    ulong merged = bits![w] | other.bits[w];
                    bits[w] = merged;
                    pop += BitOperations.PopCount(merged);
                }
                Cardinality = pop;
                return pop - before;
            }
            foreach (ushort v in other.array!)
                Add(v);
            return Cardinality - before;
        }

        public bool Add(ushort value)
        {
            if (bits is not null)
            {
                int w = value >> 6;
                ulong mask = 1UL << (value & 63);
                if ((bits[w] & mask) != 0) return false;
                bits[w] |= mask;
                Cardinality++;
                return true;
            }
            if (array!.Count == 0 || value > array[^1])
            {
                if (array.Count >= ArrayMaxCardinality)
                {
                    ConvertToBitset();
                    return Add(value);
                }
                array.Add(value);
                Cardinality++;
                return true;
            }
            int idx = array.BinarySearch(value);
            if (idx >= 0) return false;
            if (array.Count >= ArrayMaxCardinality)
            {
                ConvertToBitset();
                return Add(value);
            }
            array.Insert(~idx, value);
            Cardinality++;
            return true;
        }

        public bool Remove(ushort value)
        {
            if (bits is not null)
            {
                int w = value >> 6;
                ulong mask = 1UL << (value & 63);
                if ((bits[w] & mask) == 0) return false;
                bits[w] &= ~mask;
                Cardinality--;
                if (Cardinality <= ArrayMaxCardinality) ConvertToArray();
                return true;
            }
            int idx = array!.BinarySearch(value);
            if (idx < 0) return false;
            array.RemoveAt(idx);
            Cardinality--;
            return true;
        }

        public bool Contains(ushort value) =>
            bits is not null
                ? (bits[value >> 6] & (1UL << (value & 63))) != 0
                : array!.BinarySearch(value) >= 0;

        public IEnumerable<ushort> Enumerate()
        {
            if (array is not null)
            {
                foreach (ushort v in array) yield return v;
                yield break;
            }
            for (int w = 0; w < BitsetWords; w++)
            {
                ulong word = bits![w];
                int baseVal = w << 6;
                while (word != 0)
                {
                    int tz = BitOperations.TrailingZeroCount(word);
                    yield return (ushort)(baseVal + tz);
                    word &= word - 1;
                }
            }
        }

        public ulong[] GetBitsetWords()
        {
            if (bits is not null) return bits;
            var w = new ulong[BitsetWords];
            foreach (ushort v in array!) w[v >> 6] |= 1UL << (v & 63);
            return w;
        }

        public List<(ushort Start, ushort LengthMinusOne)>? TryBuildCompactRuns()
        {
            int nonRunBytes = Cardinality <= ArrayMaxCardinality ? Cardinality * 2 : BitsetWords * 8;
            var runs = new List<(ushort, ushort)>();
            int runStart = -1, prev = -1;
            foreach (ushort v in Enumerate())
            {
                if (runStart < 0) { runStart = v; prev = v; }
                else if (v == prev + 1) { prev = v; }
                else
                {
                    runs.Add(((ushort)runStart, (ushort)(prev - runStart)));
                    if (2 + runs.Count * 4 >= nonRunBytes) return null;
                    runStart = v; prev = v;
                }
            }
            if (runStart >= 0) runs.Add(((ushort)runStart, (ushort)(prev - runStart)));
            return 2 + runs.Count * 4 < nonRunBytes ? runs : null;
        }

        private void ConvertToBitset()
        {
            bits = new ulong[BitsetWords];
            foreach (ushort v in array!) bits[v >> 6] |= 1UL << (v & 63);
            array = null;
        }

        private void ConvertToArray()
        {
            var list = new List<ushort>(Cardinality);
            foreach (ushort v in Enumerate()) list.Add(v);
            array = list;
            bits = null;
        }
    }
}
