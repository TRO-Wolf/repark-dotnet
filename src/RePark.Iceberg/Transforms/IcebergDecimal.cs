using System.Globalization;
using System.Numerics;

namespace QEngine.Iceberg;

/// <summary>A decimal with exact scale and up to Iceberg's 38 digits of precision.</summary>
public readonly record struct IcebergDecimal
{
    public IcebergDecimal(BigInteger unscaledValue, int scale)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(scale);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(scale, 38);
        UnscaledValue = unscaledValue;
        Scale = scale;
    }

    public BigInteger UnscaledValue { get; }
    public int Scale { get; }

    /// <summary>Parse plain fixed-scale decimal text, with no rounding or exponent coercion.</summary>
    public static IcebergDecimal Parse(string text)
    {
        ArgumentNullException.ThrowIfNull(text);
        var negative = text.StartsWith('-');
        var digits = text.AsSpan(negative || text.StartsWith('+') ? 1 : 0);
        var point = digits.IndexOf('.');
        var scale = point < 0 ? 0 : digits.Length - point - 1;
        if (digits.IsEmpty || scale > 38 || (point >= 0 && (point == 0 || scale == 0)))
            throw new FormatException("Expected fixed-scale decimal text.");
        var wholeDigits = point < 0 ? digits.ToString() : string.Concat(digits[..point], digits[(point + 1)..]);
        if (wholeDigits.Any(character => character is < '0' or > '9')) throw new FormatException("Invalid decimal digits.");
        var unscaled = BigInteger.Parse(wholeDigits, NumberStyles.None, CultureInfo.InvariantCulture);
        return new IcebergDecimal(negative ? -unscaled : unscaled, scale);
    }

    public override string ToString()
    {
        var digits = BigInteger.Abs(UnscaledValue).ToString(CultureInfo.InvariantCulture).PadLeft(Scale + 1, '0');
        if (Scale > 0) digits = digits.Insert(digits.Length - Scale, ".");
        return UnscaledValue.Sign < 0 ? "-" + digits : digits;
    }
}
