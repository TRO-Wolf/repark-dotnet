using System.Buffers.Binary;
using System.Text;

namespace QEngine;

public static partial class IcebergDataWriter
{
    private sealed partial class ColumnMetrics
    {
        private bool _hasValue;
        private int _width;
        private bool _floating;
        private long _lowerInteger, _upperInteger;
        private double _lowerFloating, _upperFloating;
        private byte[]? _lowerBytes, _upperBytes;
        private int _lowerLength, _upperLength;

        internal void ObserveNull() => Nulls++;

        internal void ObserveInteger(long value, int width)
        {
            if (!FitsBound(width)) return;
            _width = width;
            if (!_hasValue) { _lowerInteger = _upperInteger = value; _hasValue = true; }
            else
            {
                if (value < _lowerInteger) _lowerInteger = value;
                if (value > _upperInteger) _upperInteger = value;
            }
        }

        internal void ObserveFloating(double value, int width)
        {
            if (double.IsNaN(value)) { NaNs++; return; }
            if (!FitsBound(width)) return;
            _width = width;
            _floating = true;
            if (!_hasValue) { _lowerFloating = _upperFloating = value; _hasValue = true; }
            else
            {
                if (CompareFloating(value, _lowerFloating) < 0) _lowerFloating = value;
                if (CompareFloating(value, _upperFloating) > 0) _upperFloating = value;
            }
        }

        private static int CompareFloating(double left, double right) => left == 0 && right == 0
            ? BitConverter.DoubleToInt64Bits(left).CompareTo(BitConverter.DoubleToInt64Bits(right)) : left.CompareTo(right);

        internal void ObserveBytes(ReadOnlySpan<byte> value)
        {
            if (_omitBounds) return;
            if (mode.TruncateLength is int limit && icebergTypeName is "string" or "binary")
            {
                if (icebergTypeName == "binary")
                {
                    if (value.Length <= limit)
                    {
                        ObserveRawBytes(value);
                        return;
                    }
                    ReadOnlySpan<byte> lo = value[..limit];
                    if (!FitsBound(lo.Length)) return;
                    if (!_hasValue || lo.SequenceCompareTo(_lowerBytes.AsSpan(0, _lowerLength)) < 0)
                        StoreBytes(lo, ref _lowerBytes, ref _lowerLength);
                    if (!_omitUpper)
                    {
                        Span<byte> hiBuf = limit <= 128 ? stackalloc byte[limit] : new byte[limit];
                        if (!TryTruncateBinaryUpper(value, limit, hiBuf, out int hiLen))
                        {
                            _omitUpper = true;
                            _upperBytes = null;
                            _upperLength = 0;
                        }
                        else
                        {
                            ReadOnlySpan<byte> hi = hiBuf[..hiLen];
                            if (!FitsBound(hi.Length)) return;
                            if (!_hasValue || hi.SequenceCompareTo(_upperBytes.AsSpan(0, _upperLength)) > 0)
                                StoreBytes(hi, ref _upperBytes, ref _upperLength);
                        }
                    }
                    _hasValue = true;
                    return;
                }
                else
                {
                    if (value.Length <= limit)
                    {
                        ObserveRawBytes(value);
                        return;
                    }
                    int truncBytes = TruncateUtf8LowerLength(value, limit, out bool wasTruncated);
                    if (!wasTruncated)
                    {
                        ObserveRawBytes(value);
                        return;
                    }
                    ReadOnlySpan<byte> lo = value[..truncBytes];
                    if (!FitsBound(lo.Length)) return;
                    if (!_hasValue || lo.SequenceCompareTo(_lowerBytes.AsSpan(0, _lowerLength)) < 0)
                        StoreBytes(lo, ref _lowerBytes, ref _lowerLength);
                    if (!_omitUpper)
                    {
                        Span<byte> hiBuf = limit <= 64 ? stackalloc byte[limit * 4] : new byte[limit * 4];
                        if (!TryTruncateUtf8Upper(value, limit, hiBuf, out int hiLen))
                        {
                            _omitUpper = true;
                            _upperBytes = null;
                            _upperLength = 0;
                        }
                        else
                        {
                            ReadOnlySpan<byte> hi = hiBuf[..hiLen];
                            if (!FitsBound(hi.Length)) return;
                            if (!_hasValue || hi.SequenceCompareTo(_upperBytes.AsSpan(0, _upperLength)) > 0)
                                StoreBytes(hi, ref _upperBytes, ref _upperLength);
                        }
                    }
                    _hasValue = true;
                    return;
                }
            }
            ObserveRawBytes(value);
        }

        private void ObserveRawBytes(ReadOnlySpan<byte> value)
        {
            if (!FitsBound(value.Length)) return;
            if (!_hasValue || value.SequenceCompareTo(_lowerBytes.AsSpan(0, _lowerLength)) < 0)
                StoreBytes(value, ref _lowerBytes, ref _lowerLength);
            if (!_omitUpper && (!_hasValue || value.SequenceCompareTo(_upperBytes.AsSpan(0, _upperLength)) > 0))
                StoreBytes(value, ref _upperBytes, ref _upperLength);
            _hasValue = true;
        }

        private bool _omitUpper;

        private static int TruncateUtf8LowerLength(ReadOnlySpan<byte> utf8, int maxRunes, out bool wasTruncated)
        {
            int offset = 0, runes = 0;
            while (offset < utf8.Length && runes < maxRunes)
            {
                if (Rune.DecodeFromUtf8(utf8[offset..], out _, out int consumed) != System.Buffers.OperationStatus.Done)
                {
                    wasTruncated = false;
                    return utf8.Length;
                }
                offset += consumed;
                runes++;
            }
            wasTruncated = offset < utf8.Length;
            return offset;
        }

        private static bool TryTruncateUtf8Upper(ReadOnlySpan<byte> utf8, int maxRunes, Span<byte> dest, out int length)
        {
            Span<Rune> collected = maxRunes <= 64 ? stackalloc Rune[maxRunes] : new Rune[maxRunes];
            int offset = 0, count = 0;
            while (offset < utf8.Length && count < maxRunes)
            {
                if (Rune.DecodeFromUtf8(utf8[offset..], out var rune, out int consumed) != System.Buffers.OperationStatus.Done)
                {
                    length = 0;
                    return false;
                }
                offset += consumed;
                collected[count++] = rune;
            }
            for (int i = count - 1; i >= 0; i--)
            {
                int cp = collected[i].Value;
                if (cp < 0x10FFFF)
                {
                    int nextCp = cp == 0xD7FF ? 0xE000 : cp + 1;
                    collected[i] = new Rune(nextCp);
                    int pos = 0;
                    for (int j = 0; j <= i; j++)
                        pos += collected[j].EncodeToUtf8(dest[pos..]);
                    length = pos;
                    return true;
                }
            }
            length = 0;
            return false;
        }

        private static bool TryTruncateBinaryUpper(ReadOnlySpan<byte> bytes, int maxBytes, Span<byte> dest, out int length)
        {
            for (int i = maxBytes - 1; i >= 0; i--)
            {
                if (bytes[i] < 0xFF)
                {
                    bytes[..(i + 1)].CopyTo(dest);
                    dest[i] = (byte)(dest[i] + 1);
                    length = i + 1;
                    return true;
                }
            }
            length = 0;
            return false;
        }

        private void StoreBytes(ReadOnlySpan<byte> value, ref byte[]? target, ref int length)
        {
            if (target is null || target.Length < value.Length)
                target = new byte[(int)Math.Min(maxBoundBytes, Math.Max(value.Length, (long)(target?.Length ?? 0) * 2))];
            value.CopyTo(target);
            length = value.Length;
        }

        private bool FitsBound(int length)
        {
            if (_omitBounds) return false;
            if (length <= maxBoundBytes) return true;
            _omitBounds = true;
            _hasValue = false;
            _lowerBytes = _upperBytes = null;
            _minimumDecimal = _maximumDecimal = null;
            Lower = Upper = null;
            return false;
        }

        internal void FinishBounds()
        {
            if (!_hasValue || _omitBounds) return;
            if (_width == 0)
            {
                Lower = _lowerBytes.AsSpan(0, _lowerLength).ToArray();
                Upper = _omitUpper ? null : _upperBytes.AsSpan(0, _upperLength).ToArray();
            }
            else
            {
                Lower = new byte[_width];
                Upper = new byte[_width];
                WriteBound(Lower, _lowerInteger, _lowerFloating);
                WriteBound(Upper, _upperInteger, _upperFloating);
            }
        }

        private void WriteBound(Span<byte> bytes, long integer, double floating)
        {
            if (_width == 8)
                BinaryPrimitives.WriteInt64LittleEndian(bytes, _floating ? BitConverter.DoubleToInt64Bits(floating) : integer);
            else if (_width == 4)
                BinaryPrimitives.WriteInt32LittleEndian(bytes, _floating ? BitConverter.SingleToInt32Bits((float)floating) : (int)integer);
            else bytes[0] = (byte)integer;
        }
    }
}
