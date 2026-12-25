using System.Buffers.Binary;
using System.Numerics;

namespace QEngine.Iceberg;

/// <summary>Bounded pure-managed RFC LZ4 Frame decoder (and encoder for tests) used by Puffin v1.</summary>
internal static class PuffinLz4
{
    private const uint FrameMagic = 0x184D2204u;

    internal static byte[] DecompressFrame(ReadOnlySpan<byte> src, int maxOutputBytes)
    {
        if (src.Length < 7)
            throw new InvalidDataException("Truncated LZ4 frame.");
        if (BinaryPrimitives.ReadUInt32LittleEndian(src) != FrameMagic)
            throw new InvalidDataException("Invalid LZ4 frame magic.");

        int pos = 4;
        int descStart = pos;
        byte flg = src[pos++];
        byte bd = src[pos++];

        if ((flg & 0xC0) != 0x40)
            throw new InvalidDataException("Unsupported LZ4 frame version.");
        if ((flg & 0x02) != 0)
            throw new InvalidDataException("Invalid LZ4 frame reserved FLG bit.");
        if ((bd & 0x8F) != 0)
            throw new InvalidDataException("Invalid LZ4 frame reserved BD bits.");

        int blockMaxId = (bd >> 4) & 0x07;
        int maxBlockBytes = blockMaxId switch
        {
            4 => 64 * 1024,
            5 => 256 * 1024,
            6 => 1024 * 1024,
            7 => 4 * 1024 * 1024,
            _ => throw new InvalidDataException($"Invalid LZ4 block max size id '{blockMaxId}'.")
        };

        bool blockIndependent = (flg & 0x20) != 0;
        bool hasBlockChecksum = (flg & 0x10) != 0;
        bool hasContentSize = (flg & 0x08) != 0;
        bool hasContentChecksum = (flg & 0x04) != 0;
        bool hasDictId = (flg & 0x01) != 0;
        if (hasDictId)
            throw new NotSupportedException("LZ4 frames with preset dictionaries are not supported in Puffin.");

        long? expectedContentSize = null;
        if (hasContentSize)
        {
            if (src.Length - pos < 9)
                throw new InvalidDataException("Truncated LZ4 content size.");
            ulong contentSize = BinaryPrimitives.ReadUInt64LittleEndian(src[pos..]);
            pos += 8;
            if (contentSize > (ulong)maxOutputBytes)
                throw new InvalidDataException("LZ4 frame uncompressed size exceeds Puffin limit.");
            expectedContentSize = (long)contentSize;
        }

        if (pos >= src.Length)
            throw new InvalidDataException("Missing LZ4 header checksum.");
        byte expectedHc = (byte)((XxHash32(src[descStart..pos], 0) >> 8) & 0xFF);
        byte actualHc = src[pos++];
        if (actualHc != expectedHc)
            throw new InvalidDataException("LZ4 frame header checksum mismatch.");

        var output = new List<byte>(expectedContentSize is > 0 and <= 1024 * 1024 ? (int)expectedContentSize.Value : 256);

        while (true)
        {
            if (src.Length - pos < 4)
                throw new InvalidDataException("Truncated LZ4 block header.");
            uint rawBlockSize = BinaryPrimitives.ReadUInt32LittleEndian(src[pos..]);
            pos += 4;
            if (rawBlockSize == 0)
                break;

            bool uncompressed = (rawBlockSize & 0x8000_0000u) != 0;
            uint blockLenU = rawBlockSize & 0x7FFF_FFFFu;
            if (blockLenU > (uint)maxBlockBytes || blockLenU > (uint)(src.Length - pos))
                throw new InvalidDataException("Invalid or truncated LZ4 block length.");
            int blockLen = (int)blockLenU;
            ReadOnlySpan<byte> blockData = src.Slice(pos, blockLen);
            pos += blockLen;

            if (hasBlockChecksum)
            {
                if (src.Length - pos < 4)
                    throw new InvalidDataException("Truncated LZ4 block checksum.");
                uint expectedBlockHash = BinaryPrimitives.ReadUInt32LittleEndian(src[pos..]);
                pos += 4;
                if (XxHash32(blockData, 0) != expectedBlockHash)
                    throw new InvalidDataException("LZ4 block checksum mismatch.");
            }

            int blockOutStart = output.Count;
            if (uncompressed)
            {
                if (blockLen > maxOutputBytes - output.Count)
                    throw new InvalidDataException("LZ4 decompressed payload exceeds Puffin limit.");
                for (int i = 0; i < blockLen; i++)
                    output.Add(blockData[i]);
            }
            else
            {
                DecompressBlock(blockData, output, blockIndependent ? blockOutStart : 0, maxOutputBytes);
            }
        }

        byte[] result = output.ToArray();
        if (hasContentChecksum)
        {
            if (src.Length - pos < 4)
                throw new InvalidDataException("Truncated LZ4 content checksum.");
            uint expectedHash = BinaryPrimitives.ReadUInt32LittleEndian(src[pos..]);
            pos += 4;
            if (XxHash32(result, 0) != expectedHash)
                throw new InvalidDataException("LZ4 content checksum mismatch.");
        }
        if (pos != src.Length)
            throw new InvalidDataException("Unexpected trailing bytes after LZ4 frame.");
        if (expectedContentSize.HasValue && result.LongLength != expectedContentSize.Value)
            throw new InvalidDataException("LZ4 decompressed length does not match header content size.");
        return result;
    }

    private static void DecompressBlock(ReadOnlySpan<byte> block, List<byte> output, int minMatchStart, int maxOutputBytes)
    {
        int p = 0;
        while (p < block.Length)
        {
            byte token = block[p++];
            int litLen = token >> 4;
            if (litLen == 15)
            {
                byte extra;
                do
                {
                    if (p >= block.Length) throw new InvalidDataException("Truncated LZ4 literal length.");
                    extra = block[p++];
                    litLen = checked(litLen + extra);
                } while (extra == 255);
            }
            if (litLen > block.Length - p)
                throw new InvalidDataException("Truncated LZ4 literal payload.");
            if (litLen > maxOutputBytes - output.Count)
                throw new InvalidDataException("LZ4 decompressed payload exceeds Puffin limit.");
            for (int i = 0; i < litLen; i++)
                output.Add(block[p++]);

            if (p == block.Length)
                break;

            if (block.Length - p < 2)
                throw new InvalidDataException("Truncated LZ4 match offset.");
            int offset = BinaryPrimitives.ReadUInt16LittleEndian(block[p..]);
            p += 2;
            if (offset == 0 || offset > output.Count - minMatchStart)
                throw new InvalidDataException("Invalid LZ4 match offset.");

            int matchLen = (token & 0x0F) + 4;
            if ((token & 0x0F) == 15)
            {
                byte extra;
                do
                {
                    if (p >= block.Length) throw new InvalidDataException("Truncated LZ4 match length.");
                    extra = block[p++];
                    matchLen = checked(matchLen + extra);
                } while (extra == 255);
            }
            if (matchLen > maxOutputBytes - output.Count)
                throw new InvalidDataException("LZ4 decompressed payload exceeds Puffin limit.");

            int matchPos = output.Count - offset;
            for (int i = 0; i < matchLen; i++)
                output.Add(output[matchPos + i]);
        }
    }

    /// <summary>Encode a valid RFC LZ4 Frame (with content size and content checksum) for testing and interop.</summary>
    internal static byte[] CompressFrame(ReadOnlySpan<byte> input, bool compressBlock = true)
    {
        using var ms = new MemoryStream();
        Span<byte> scratch = stackalloc byte[8];
        BinaryPrimitives.WriteUInt32LittleEndian(scratch, FrameMagic);
        ms.Write(scratch[..4]);

        // FLG: version=01, B.Indep=1, B.Checksum=0, C.Size=1, C.Checksum=1 => 0x6C
        // BD: max block size = 4MB (id=7) => 0x70
        Span<byte> desc = stackalloc byte[10];
        desc[0] = 0x6C;
        desc[1] = 0x70;
        BinaryPrimitives.WriteUInt64LittleEndian(desc[2..], (ulong)input.Length);
        ms.Write(desc);
        ms.WriteByte((byte)((XxHash32(desc, 0) >> 8) & 0xFF));

        if (input.Length > 0)
        {
            if (compressBlock)
            {
                byte[] block = CompressSimpleBlock(input);
                if (block.Length < input.Length)
                {
                    BinaryPrimitives.WriteUInt32LittleEndian(scratch, (uint)block.Length);
                    ms.Write(scratch[..4]);
                    ms.Write(block);
                }
                else
                {
                    BinaryPrimitives.WriteUInt32LittleEndian(scratch, 0x8000_0000u | (uint)input.Length);
                    ms.Write(scratch[..4]);
                    ms.Write(input);
                }
            }
            else
            {
                BinaryPrimitives.WriteUInt32LittleEndian(scratch, 0x8000_0000u | (uint)input.Length);
                ms.Write(scratch[..4]);
                ms.Write(input);
            }
        }

        // EndMark (0) + Content Checksum
        BinaryPrimitives.WriteUInt32LittleEndian(scratch, 0u);
        ms.Write(scratch[..4]);
        BinaryPrimitives.WriteUInt32LittleEndian(scratch, XxHash32(input, 0));
        ms.Write(scratch[..4]);
        return ms.ToArray();
    }

    private static byte[] CompressSimpleBlock(ReadOnlySpan<byte> input)
    {
        var dst = new List<byte>(input.Length);
        var hashTable = new Dictionary<uint, int>();
        int anchor = 0;
        int ip = 0;
        int limit = input.Length - 12;

        while (ip < limit)
        {
            uint seq = BinaryPrimitives.ReadUInt32LittleEndian(input[ip..]);
            if (hashTable.TryGetValue(seq, out int refPos) && ip - refPos <= 65535 &&
                input[refPos] == input[ip] && input[refPos + 1] == input[ip + 1] &&
                input[refPos + 2] == input[ip + 2] && input[refPos + 3] == input[ip + 3])
            {
                int matchLen = 4;
                while (ip + matchLen < input.Length - 5 && input[refPos + matchLen] == input[ip + matchLen])
                    matchLen++;
                int litLen = ip - anchor;
                int offset = ip - refPos;
                EmitSequence(dst, input.Slice(anchor, litLen), offset, matchLen);
                hashTable[seq] = ip;
                ip += matchLen;
                anchor = ip;
            }
            else
            {
                hashTable[seq] = ip;
                ip++;
            }
        }

        int tailLen = input.Length - anchor;
        EmitLastLiterals(dst, input.Slice(anchor, tailLen));
        return dst.ToArray();
    }

    private static void EmitSequence(List<byte> dst, ReadOnlySpan<byte> literals, int offset, int matchLen)
    {
        int mlCode = matchLen - 4;
        byte token = (byte)((Math.Min(literals.Length, 15) << 4) | Math.Min(mlCode, 15));
        dst.Add(token);
        if (literals.Length >= 15)
        {
            int rem = literals.Length - 15;
            while (rem >= 255) { dst.Add(255); rem -= 255; }
            dst.Add((byte)rem);
        }
        for (int i = 0; i < literals.Length; i++) dst.Add(literals[i]);
        dst.Add((byte)(offset & 0xFF));
        dst.Add((byte)((offset >> 8) & 0xFF));
        if (mlCode >= 15)
        {
            int rem = mlCode - 15;
            while (rem >= 255) { dst.Add(255); rem -= 255; }
            dst.Add((byte)rem);
        }
    }

    private static void EmitLastLiterals(List<byte> dst, ReadOnlySpan<byte> literals)
    {
        dst.Add((byte)(Math.Min(literals.Length, 15) << 4));
        if (literals.Length >= 15)
        {
            int rem = literals.Length - 15;
            while (rem >= 255) { dst.Add(255); rem -= 255; }
            dst.Add((byte)rem);
        }
        for (int i = 0; i < literals.Length; i++) dst.Add(literals[i]);
    }

    internal static uint XxHash32(ReadOnlySpan<byte> data, uint seed)
    {
        const uint P1 = 2654435761u;
        const uint P2 = 2246822519u;
        const uint P3 = 3266489917u;
        const uint P4 = 668265263u;
        const uint P5 = 374761393u;

        int p = 0;
        int len = data.Length;
        uint h32;
        if (len >= 16)
        {
            uint v1 = seed + P1 + P2;
            uint v2 = seed + P2;
            uint v3 = seed;
            uint v4 = seed - P1;
            int limit = len - 16;
            while (p <= limit)
            {
                v1 = BitOperations.RotateLeft(v1 + BinaryPrimitives.ReadUInt32LittleEndian(data[p..]) * P2, 13) * P1; p += 4;
                v2 = BitOperations.RotateLeft(v2 + BinaryPrimitives.ReadUInt32LittleEndian(data[p..]) * P2, 13) * P1; p += 4;
                v3 = BitOperations.RotateLeft(v3 + BinaryPrimitives.ReadUInt32LittleEndian(data[p..]) * P2, 13) * P1; p += 4;
                v4 = BitOperations.RotateLeft(v4 + BinaryPrimitives.ReadUInt32LittleEndian(data[p..]) * P2, 13) * P1; p += 4;
            }
            h32 = BitOperations.RotateLeft(v1, 1) + BitOperations.RotateLeft(v2, 7) +
                  BitOperations.RotateLeft(v3, 12) + BitOperations.RotateLeft(v4, 18);
        }
        else
        {
            h32 = seed + P5;
        }

        h32 += (uint)len;
        while (p <= len - 4)
        {
            h32 = BitOperations.RotateLeft(h32 + BinaryPrimitives.ReadUInt32LittleEndian(data[p..]) * P3, 17) * P4;
            p += 4;
        }
        while (p < len)
        {
            h32 = BitOperations.RotateLeft(h32 + data[p++] * P5, 11) * P1;
        }
        h32 ^= h32 >> 15;
        h32 *= P2;
        h32 ^= h32 >> 13;
        h32 *= P3;
        h32 ^= h32 >> 16;
        return h32;
    }
}
