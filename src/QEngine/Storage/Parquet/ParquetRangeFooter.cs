using System.Buffers.Binary;
using System.Text;

namespace QEngine;

// A deliberately narrow Compact Thrift validator. It does not replace Parquet's
// metadata reader: it verifies only proof fields unavailable through that API.
internal sealed class ParquetRangeFooter
{
    internal readonly record struct Bounds(long Rows, long Min, long Max);
    private readonly byte[] bytes;
    private readonly byte[] name;
    private readonly CancellationToken token;
    private readonly int column, columns, groups, width;
    private int offset, steps;

    private ParquetRangeFooter(byte[] bytes, string name, int column, int columns, int groups, bool wide,
        CancellationToken token)
    {
        this.bytes = bytes;
        this.name = Encoding.UTF8.GetBytes(name);
        this.column = column;
        this.columns = columns;
        this.groups = groups;
        width = wide ? 8 : 4;
        this.token = token;
    }

    internal static bool Validate(byte[] footer, string name, int column, int columns, int groups, bool wide,
        CancellationToken token, Func<int, Bounds, bool> validate)
    {
        try
        {
            var input = new ParquetRangeFooter(footer, name, column, columns, groups, wide, token);
            return input.File(validate);
        }
        catch (InvalidDataException) { token.ThrowIfCancellationRequested(); return false; }
        catch (OverflowException) { token.ThrowIfCancellationRequested(); return false; }
    }

    private bool File(Func<int, Bounds, bool> validate)
    {
        if (column < 0 || column >= columns || groups < 0) return false;
        int last = 0;
        ulong seen = 0;
        bool found = false;
        while (Field(ref last, ref seen) is var field && field.Type != 0)
        {
            if (field.Id != 4) { Skip(field.Type, 1); continue; }
            Expect(field.Type, 9);
            var list = List();
            Expect(list.Type, 12);
            if (list.Count != groups) return false;
            found = true;
            for (int index = 0; index < list.Count; index++)
            {
                token.ThrowIfCancellationRequested();
                if (!Group(out var bounds) || !validate(index, bounds)) return false;
            }
        }
        return found && offset == bytes.Length;
    }

    private bool Group(out Bounds bounds)
    {
        int last = 0;
        ulong seen = 0;
        long rows = -1;
        bool haveColumns = false, haveBounds = false;
        long min = 0, max = 0;
        while (Field(ref last, ref seen) is var field && field.Type != 0)
        {
            switch (field.Id)
            {
                case 1:
                    Expect(field.Type, 9);
                    var list = List();
                    Expect(list.Type, 12);
                    if (list.Count != columns) throw Bad();
                    haveColumns = true;
                    for (int index = 0; index < list.Count; index++)
                    {
                        if (index == column) haveBounds = Column(out min, out max);
                        else Skip(12, 2);
                    }
                    break;
                case 3:
                    Expect(field.Type, 6);
                    rows = Integer();
                    break;
                default: Skip(field.Type, 2); break;
            }
        }
        bounds = new(rows, min, max);
        return rows >= 0 && haveColumns && (rows == 0 || haveBounds);
    }

    private bool Column(out long min, out long max)
    {
        int last = 0;
        ulong seen = 0;
        bool metadata = false, valid = false;
        min = max = 0;
        while (Field(ref last, ref seen) is var field && field.Type != 0)
        {
            if (field.Id == 1)
            {
                Expect(field.Type, 8);
                if (!Binary().IsEmpty) throw Bad(); // External chunks need a different handle.
            }
            else if (field.Id == 3)
            {
                Expect(field.Type, 12);
                metadata = true;
                valid = Metadata(out min, out max);
            }
            else Skip(field.Type, 3);
        }
        return metadata && valid;
    }

    private bool Metadata(out long min, out long max)
    {
        int last = 0;
        ulong seen = 0;
        bool physical = false, path = false, stats = false;
        min = max = 0;
        while (Field(ref last, ref seen) is var field && field.Type != 0)
        {
            switch (field.Id)
            {
                case 1:
                    Expect(field.Type, 5);
                    physical = Integer() == (width == 4 ? 1 : 2);
                    break;
                case 3:
                    Expect(field.Type, 9);
                    var list = List();
                    Expect(list.Type, 8);
                    if (list.Count != 1) throw Bad();
                    path = Binary().SequenceEqual(name);
                    break;
                case 12:
                    Expect(field.Type, 12);
                    stats = Statistics(out min, out max);
                    break;
                default: Skip(field.Type, 4); break;
            }
        }
        return physical && path && stats;
    }

    private bool Statistics(out long min, out long max)
    {
        int last = 0;
        ulong seen = 0;
        bool nulls = false, haveMin = false, haveMax = false, exact = true;
        min = max = 0;
        while (Field(ref last, ref seen) is var field && field.Type != 0)
        {
            switch (field.Id)
            {
                case 3:
                    Expect(field.Type, 6);
                    nulls = Integer() == 0;
                    break;
                case 5:
                case 6:
                    Expect(field.Type, 8);
                    var value = Binary();
                    if (value.Length != width) throw Bad();
                    long number = width == 4 ? BinaryPrimitives.ReadInt32LittleEndian(value) :
                        BinaryPrimitives.ReadInt64LittleEndian(value);
                    if (field.Id == 5) { max = number; haveMax = true; }
                    else { min = number; haveMin = true; }
                    break;
                case 7:
                case 8:
                    if (field.Type is not (1 or 2)) throw Bad();
                    exact &= field.Type == 1; // Absent exactness flags default to true.
                    break;
                default: Skip(field.Type, 5); break;
            }
        }
        return nulls && haveMin && haveMax && exact && min <= max;
    }

    private (int Id, int Type) Field(ref int last, ref ulong seen)
    {
        int header = Byte();
        if (header == 0) return (0, 0);
        int type = header & 15;
        if (type is < 1 or > 12) throw Bad();
        long id = header >> 4;
        id = id == 0 ? Integer() : last + id;
        // All supported Parquet metadata fields fit this bounded duplicate map.
        if (id is <= 0 or > 64) throw Bad();
        last = (int)id;
        ulong bit = 1UL << (int)(id - 1);
        if ((seen & bit) != 0) throw Bad();
        seen |= bit;
        return (last, type);
    }

    private (int Count, int Type) List()
    {
        int header = Byte();
        int count = header >> 4;
        if (count == 15) count = Count();
        if (count > bytes.Length - offset) throw Bad();
        int type = header & 15;
        if (type is < 1 or > 12) throw Bad();
        return (count, type);
    }

    private void Skip(int type, int depth, bool collection = false)
    {
        if (depth > 32) throw Bad();
        switch (type)
        {
            case 1:
            case 2:
                if (collection && Byte() is not (1 or 2)) throw Bad();
                break;
            case 3: Take(1); break;
            case 4:
                if (Integer() is < short.MinValue or > short.MaxValue) throw Bad();
                break;
            case 5:
                if (Integer() is < int.MinValue or > int.MaxValue) throw Bad();
                break;
            case 6: Integer(); break;
            case 7: Take(8); break;
            case 8: Binary(); break;
            case 9:
            case 10:
                var list = List();
                for (int index = 0; index < list.Count; index++) Skip(list.Type, depth + 1, true);
                break;
            case 11:
                int count = Count();
                if (count > (bytes.Length - offset) / 2) throw Bad();
                if (count == 0) break;
                int pair = Byte(), key = pair >> 4, value = pair & 15;
                if (key is < 1 or > 12 || value is < 1 or > 12) throw Bad();
                for (int index = 0; index < count; index++)
                {
                    Skip(key, depth + 1, true);
                    Skip(value, depth + 1, true);
                }
                break;
            case 12:
                int last = 0;
                ulong seen = 0;
                while (Field(ref last, ref seen) is var field && field.Type != 0) Skip(field.Type, depth + 1);
                break;
            default: throw Bad();
        }
    }

    private ReadOnlySpan<byte> Binary() => Take(Count());
    private int Count()
    {
        ulong count = Unsigned();
        if (count > 1_000_000 || count > (ulong)(bytes.Length - offset)) throw Bad();
        return (int)count;
    }
    private long Integer()
    {
        ulong value = Unsigned();
        return (long)(value >> 1) ^ -((long)value & 1);
    }
    private ulong Unsigned()
    {
        ulong value = 0;
        for (int shift = 0; shift < 64; shift += 7)
        {
            byte next = Byte();
            if (shift == 63 && next > 1) throw Bad();
            value |= (ulong)(next & 127) << shift;
            if ((next & 128) == 0)
            {
                if (shift > 0 && next == 0) throw Bad();
                return value;
            }
        }
        throw Bad();
    }
    private byte Byte()
    {
        if ((steps++ & 1023) == 0) token.ThrowIfCancellationRequested();
        if (offset >= bytes.Length) throw Bad();
        return bytes[offset++];
    }
    private ReadOnlySpan<byte> Take(int count)
    {
        if (count < 0 || count > bytes.Length - offset) throw Bad();
        var value = bytes.AsSpan(offset, count);
        offset += count;
        return value;
    }
    private static void Expect(int actual, int expected) { if (actual != expected) throw Bad(); }
    private static InvalidDataException Bad() => new("Unsupported Parquet key-range footer.");
}
