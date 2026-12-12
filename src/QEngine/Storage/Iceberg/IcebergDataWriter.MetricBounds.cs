using System.Buffers.Binary;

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
            if (!FitsBound(value.Length)) return;
            if (!_hasValue || value.SequenceCompareTo(_lowerBytes.AsSpan(0, _lowerLength)) < 0)
                StoreBytes(value, ref _lowerBytes, ref _lowerLength);
            if (!_hasValue || value.SequenceCompareTo(_upperBytes.AsSpan(0, _upperLength)) > 0)
                StoreBytes(value, ref _upperBytes, ref _upperLength);
            _hasValue = true;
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
                Upper = _upperBytes.AsSpan(0, _upperLength).ToArray();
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
