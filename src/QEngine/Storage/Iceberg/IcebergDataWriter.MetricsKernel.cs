using System.Buffers.Binary;
using System.Numerics;
using System.Security.Cryptography;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using QEngine.Iceberg;

namespace QEngine;

public static partial class IcebergDataWriter
{
    private static readonly UTF8Encoding MetricsUtf8 = new(false, true);

    private static void ObserveMetricsBatch(RecordBatch batch, Binding[] bindings, ColumnMetrics[]? columns,
        IncrementalHash? digest, CancellationToken token)
    {
        if (bindings.Any(binding => binding.Iceberg.Type is not IcebergPrimitiveType || binding.Iceberg.Type.Name == "unknown"))
        {
            ObserveNestedMetricsBatch(batch, bindings, columns, digest, token);
            return;
        }
        // Keep row-major v1 framing, but amortize the native hash calls across many
        // cells. Scratch is fixed, independent of batch length and value sizes.
        Span<byte> scratch = stackalloc byte[32 * 1024];
        var hash = new MetricsDigestBuffer(digest, scratch);
        for (var row = 0; row < batch.Length; row++)
        {
            token.ThrowIfCancellationRequested();
            for (var column = 0; column < bindings.Length; column++)
            {
                var binding = bindings[column];
                var array = batch.Column(column);
                var metrics = columns?[column];
                if (array.IsNull(row))
                {
                    if (binding.Iceberg.Required)
                        throw new InvalidDataException($"Iceberg required field '{binding.Iceberg.Name}' contains null.");
                    metrics?.ObserveNull();
                    hash.AppendNull();
                    continue;
                }
                ObservePrimitive(array, row, binding, metrics, ref hash);
            }
        }
        hash.Flush();
    }

    private static void ObservePrimitive(IArrowArray array, int row, Binding binding, ColumnMetrics? metrics,
        ref MetricsDigestBuffer hash)
    {
        switch (array)
        {
            case BooleanArray booleans:
                var boolean = booleans.GetValue(row)!.Value ? 1L : 0L;
                metrics?.ObserveInteger(boolean, 1);
                hash.AppendInteger(boolean, 1);
                break;
            case Int32Array ints:
                var integer = ints.Values[row];
                metrics?.ObserveInteger(integer, 4);
                hash.AppendInteger(integer, 4);
                break;
            case Date32Array dates:
                var date = dates.Values[row];
                metrics?.ObserveInteger(date, 4);
                hash.AppendInteger(date, 4);
                break;
            case Int64Array longs:
                var number = longs.Values[row];
                metrics?.ObserveInteger(number, 8);
                hash.AppendInteger(number, 8);
                break;
            case TimestampArray times:
                var timestamp = times.Values[row];
                metrics?.ObserveInteger(timestamp, 8);
                hash.AppendInteger(timestamp, 8);
                break;
            case Time64Array time64:
                var timeVal = time64.Values[row];
                metrics?.ObserveInteger(timeVal, 8);
                hash.AppendInteger(timeVal, 8);
                break;
            case FloatArray singles:
                var single = singles.Values[row];
                metrics?.ObserveFloating(single, 4);
                hash.AppendInteger(float.IsNaN(single) ? 0x7fc00000 : BitConverter.SingleToInt32Bits(single), 4);
                break;
            case DoubleArray doubles:
                var floating = doubles.Values[row];
                metrics?.ObserveFloating(floating, 8);
                hash.AppendInteger(double.IsNaN(floating) ? 0x7ff8000000000000 : BitConverter.DoubleToInt64Bits(floating), 8);
                break;
            case StringArray strings:
                var utf8 = strings.GetBytes(row);
                // GetCharCount validates without allocating or replacing invalid
                // input. Metrics and digest use the original validated bytes.
                try { _ = MetricsUtf8.GetCharCount(utf8); }
                catch (DecoderFallbackException ex) { throw new InvalidDataException("Invalid UTF-8 Iceberg value.", ex); }
                metrics?.ObserveBytes(utf8);
                hash.AppendBytes(utf8);
                break;
            case BinaryArray binary:
                var bytes = binary.GetBytes(row);
                metrics?.ObserveBytes(bytes);
                hash.AppendBytes(bytes);
                break;
            case Decimal128Array decimals:
                // Retain the general codec's decimal precision/scale validation.
                var value = new IcebergDecimal((BigInteger)DecimalMath.Read(decimals, row)!.Value,
                    ((Decimal128Type)decimals.Data.DataType).Scale);
                var encoded = IcebergSingleValue.Encode((IcebergPrimitiveType)binding.Iceberg.Type, value);
                metrics?.ObserveDecimal(value, encoded);
                hash.AppendBytes(encoded);
                break;
            case FixedSizeBinaryArray fixedBinary:
                var fixedBytes = fixedBinary.GetBytes(row);
                metrics?.ObserveBytes(fixedBytes);
                hash.AppendBytes(fixedBytes);
                break;
            case StructArray variantStruct when binding.Iceberg.Type.Name == "variant":
                var vMeta = ((BinaryArray)variantStruct.Fields[0]).GetBytes(row);
                var vVal = ((BinaryArray)variantStruct.Fields[1]).GetBytes(row);
                hash.AppendBytes(vMeta);
                hash.AppendBytes(vVal);
                break;
            default:
                throw new NotSupportedException($"Unsupported Iceberg metric array '{array.Data.DataType.Name}'.");
        }
    }

    private ref struct MetricsDigestBuffer
    {
        private readonly IncrementalHash? _digest;
        internal readonly bool Enabled => _digest is not null;
        private readonly Span<byte> _buffer;
        private int _used;

        internal MetricsDigestBuffer(IncrementalHash? digest, Span<byte> buffer)
        {
            _digest = digest;
            _buffer = buffer;
            _used = 0;
        }

        internal void AppendNull()
        {
            if (_digest is null) return;
            Reserve(1)[0] = 0;
        }

        internal void AppendContainer(byte kind, int count)
        {
            if (_digest is null) return;
            var frame = Reserve(5);
            frame[0] = kind;
            BinaryPrimitives.WriteInt32LittleEndian(frame[1..], count);
        }

        internal void AppendInteger(long value, int width)
        {
            if (_digest is null) return;
            var frame = Reserve(5 + width);
            frame[0] = 1;
            BinaryPrimitives.WriteInt32LittleEndian(frame[1..], width);
            if (width == 8) BinaryPrimitives.WriteInt64LittleEndian(frame[5..], value);
            else if (width == 4) BinaryPrimitives.WriteInt32LittleEndian(frame[5..], (int)value);
            else frame[5] = (byte)value;
        }

        internal void AppendBytes(ReadOnlySpan<byte> bytes)
        {
            if (_digest is null) return;
            var header = Reserve(5);
            header[0] = 1;
            BinaryPrimitives.WriteInt32LittleEndian(header[1..], bytes.Length);
            if (bytes.Length > _buffer.Length - _used)
            {
                Flush();
                if (bytes.Length >= _buffer.Length)
                {
                    _digest.AppendData(bytes);
                    return;
                }
            }
            bytes.CopyTo(_buffer[_used..]);
            _used += bytes.Length;
        }

        private Span<byte> Reserve(int count)
        {
            if (count > _buffer.Length - _used) Flush();
            var result = _buffer.Slice(_used, count);
            _used += count;
            return result;
        }

        internal void Flush()
        {
            if (_used == 0) return;
            _digest!.AppendData(_buffer[.._used]);
            _used = 0;
        }
    }
}
