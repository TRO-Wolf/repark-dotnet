using System.Globalization;
using System.Text.Json.Nodes;

namespace QEngine.Iceberg;

/// <summary>Bounded, non-secret provenance for a conditional append from one input snapshot interval.</summary>
public sealed record IcebergEpoch(Guid StreamId, Guid SourceUuid, string Reference, long After, long Through,
    string TransformRevision, string? CalendarId, string PlanSha256, string ContextSha256)
{
    internal void Validate(IcebergWriteRequest request)
    {
        if (request.Mode != IcebergWriteMode.Append || !request.RequireExpectedSnapshot ||
            !Guid.TryParse(request.ExpectedTableUuid, out var target) || target == SourceUuid ||
            SourceUuid == Guid.Empty || StreamId == Guid.Empty || After <= 0 || Through <= 0 || After == Through ||
            !ValidText(Reference) || !ValidText(TransformRevision) || (CalendarId is not null && !ValidText(CalendarId)) ||
            !Digest(PlanSha256) || !Digest(ContextSha256))
            throw new ArgumentException("Invalid Iceberg append epoch.");
    }

    private static bool ValidText(string text) => !string.IsNullOrWhiteSpace(text) && text.Length <= 1024 && !text.Any(char.IsControl);
    private static bool Digest(string text) => text is { Length: 64 } && text.All(char.IsAsciiHexDigit);

    internal void AddSummary(JsonObject summary)
    {
        summary["qengine.stream-id"] = StreamId.ToString("D");
        summary["qengine.source-uuid"] = SourceUuid.ToString("D");
        summary["qengine.source-ref"] = Reference;
        summary["qengine.after"] = After.ToString(CultureInfo.InvariantCulture);
        summary["qengine.through"] = Through.ToString(CultureInfo.InvariantCulture);
        summary["qengine.plan-sha256"] = PlanSha256;
        summary["qengine.transform-revision"] = TransformRevision;
        summary["qengine.calendar-id"] = CalendarId ?? "";
    }
}
