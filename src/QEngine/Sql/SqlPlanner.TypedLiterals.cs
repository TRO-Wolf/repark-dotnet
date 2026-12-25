using System.Globalization;
using System.Text.Json.Nodes;

namespace QEngine;

public sealed partial class SqlPlanner
{
    private JsonObject DecimalLiteral(string number)
    {
        bool negative = number.StartsWith('-');
        if (negative) number = number[1..];
        int exponent = 0;
        int exponentAt = number.IndexOfAny(['e', 'E']);
        if (exponentAt >= 0)
        {
            if (!int.TryParse(number.AsSpan(exponentAt + 1), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out exponent))
                throw Error("Decimal exponent is outside the supported range");
            number = number[..exponentAt];
        }
        int dot = number.IndexOf('.');
        long scale = (dot < 0 ? 0 : number.Length - dot - 1L) - exponent;
        string digits = number.Replace(".", "").TrimStart('0');
        if (digits.Length == 0) digits = "0";
        long precision = Math.Max(scale, digits.Length + Math.Max(0L, -scale));
        if (precision > 38) throw Error("Decimal literal exceeds 38 digits");
        if (scale < 0) digits += new string('0', (int)-scale);
        return Literal(new JsonObject { ["type"] = "decimal128", ["precision"] = (int)precision,
            ["scale"] = (int)Math.Max(0, scale), ["unscaled"] = negative ? "-" + digits : digits });
    }

    private JsonObject TemporalLiteral()
    {
        bool date = At("DATE");
        index++;
        string text = tokens[index++].Text[1..^1];
        if (date)
        {
            if (!DateOnly.TryParseExact(text, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out var day))
                throw Error("Expected DATE 'yyyy-mm-dd'");
            return Literal(new JsonObject { ["type"] = "date32", ["days"] = day.DayNumber - DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber });
        }

        // A SQL timestamp without an explicit offset uses the local engine's UTC session.
        // Restrict precision to microseconds so no fractional input is silently discarded.
        string[] formats = ["yyyy-MM-dd", "yyyy-MM-dd HH:mm:ssK", "yyyy-MM-dd HH:mm:ss.FFFFFFK"];
        if (!DateTimeOffset.TryParseExact(text.Replace('T', ' '), formats, CultureInfo.InvariantCulture,
                DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var timestamp))
            throw Error("Expected a TIMESTAMP date or date-time with up to six fractional digits and optional UTC offset");
        long micros = (timestamp.UtcTicks - DateTimeOffset.UnixEpoch.UtcTicks) / 10;
        return Literal(new JsonObject { ["type"] = "timestamp", ["unit"] = "us", ["timezone"] = "UTC", ["value"] = micros });
    }

    private JsonObject HexLiteral(string token)
    {
        string hex = token[2..^1];
        if ((hex.Length & 1) != 0) hex = "0" + hex;
        byte[] bytes;
        try { bytes = Convert.FromHexString(hex); }
        catch (FormatException) { throw Error("Expected hexadecimal digits in X'...' binary literal"); }
        return Literal(new JsonObject { ["type"] = "binary", ["base64"] = Convert.ToBase64String(bytes) });
    }
}
