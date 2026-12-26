using System.Linq.Expressions;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Expr = System.Linq.Expressions.Expression;

namespace RePark;

internal sealed partial record ScalarExpression
{
    private const int MaxSlidingWindowsPerRow = 4096;

    private static ScalarExpression BindTimeWindow(JsonElement node, Schema schema, bool sliding, bool allowStruct)
    {
        if (!allowStruct)
            throw new NotSupportedException("Struct/list/map scalar operations are not supported.");
        var arg = Bind(node.GetProperty("arg"), schema);
        long windowUs = node.GetProperty("windowUs").GetInt64();
        if (windowUs <= 0)
            throw new ArgumentException("Window duration must be positive.");
        long slideUs = sliding ? node.GetProperty("slideUs").GetInt64() : windowUs;
        if (slideUs <= 0 || slideUs > windowUs)
            throw new ArgumentException("Slide duration must be positive and less than or equal to window duration.");
        long startTimeUs = node.TryGetProperty("startTimeUs", out var st) ? st.GetInt64() : 0L;
        if (startTimeUs <= -slideUs || startTimeUs >= slideUs)
            throw new ArgumentException("Window startTime must satisfy |startTime| < slideDuration.");
        if (startTimeUs < 0)
            startTimeUs += slideUs;
        if (sliding && (windowUs - 1) / slideUs + 1 > MaxSlidingWindowsPerRow)
            throw new ArgumentException($"Sliding window expansion exceeds the maximum of {MaxSlidingWindowsPerRow} windows per row.");

        var ts = ToUtcMicros(arg, sliding ? "timeWindows" : "timeWindow");
        var tsType = (TimestampType)ts.Type;
        var structType = new StructType([
            new Field("start", tsType, false),
            new Field("end", tsType, false),
        ]);
        var readMicros = Expr.Lambda<Func<RecordBatch, int, long?>>(ts.Body, Batch, Row).Compile();

        if (!sliding)
        {
            var payloadBody = Expr.Call(typeof(ScalarExpression), nameof(ComputeTumblingWindowPayload), null,
                ts.Body, Expr.Constant(windowUs), Expr.Constant(startTimeUs));
            return new ScalarExpression(structType, payloadBody, ts.Nullable)
            {
                StructPayload = payloadBody,
                CustomProjection = (batch, token) => ProjectTumblingWindows(batch, readMicros, tsType, structType, windowUs, startTimeUs, token),
            };
        }

        var listType = new ListType(new Field("element", structType, false));
        return new ScalarExpression(listType, Expr.Constant(null, typeof(object)), ts.Nullable)
        {
            CustomProjection = (batch, token) => ProjectSlidingWindows(batch, readMicros, tsType, structType, listType, windowUs, slideUs, startTimeUs, token),
        };
    }

    private static (long Start, long End) TumblingBounds(long tsUs, long windowUs, long startTimeUs)
    {
        long diff = checked(tsUs - startTimeUs);
        long rem = diff % windowUs;
        if (rem < 0) rem += windowUs;
        long start = checked(tsUs - rem);
        long end = checked(start + windowUs);
        return (start, end);
    }

    private static object?[]? ComputeTumblingWindowPayload(long? tsUs, long windowUs, long startTimeUs)
    {
        if (tsUs is null) return null;
        var (start, end) = TumblingBounds(tsUs.Value, windowUs, startTimeUs);
        return [start, end];
    }

    private static StructArray ProjectTumblingWindows(
        RecordBatch batch,
        Func<RecordBatch, int, long?> readMicros,
        TimestampType tsType,
        StructType structType,
        long windowUs,
        long startTimeUs,
        CancellationToken token)
    {
        int n = batch.Length;
        var starts = new ArrowBuffer.Builder<long>(n);
        var ends = new ArrowBuffer.Builder<long>(n);
        var validity = new ArrowBuffer.BitmapBuilder(n);
        int nulls = 0;
        for (int i = 0; i < n; i++)
        {
            if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
            if (readMicros(batch, i) is long tsUs)
            {
                var (start, end) = TumblingBounds(tsUs, windowUs, startTimeUs);
                starts.Append(start);
                ends.Append(end);
                validity.Append(true);
            }
            else
            {
                starts.Append(0);
                ends.Append(0);
                validity.Append(false);
                nulls++;
            }
        }
        var startArr = new TimestampArray(tsType, starts.Build(), ArrowBuffer.Empty, n, 0, 0);
        var endArr = new TimestampArray(tsType, ends.Build(), ArrowBuffer.Empty, n, 0, 0);
        var nullBuf = nulls == 0 ? ArrowBuffer.Empty : validity.Build();
        return new StructArray(structType, n, [startArr, endArr], nullBuf, nulls);
    }

    private static ListArray ProjectSlidingWindows(
        RecordBatch batch,
        Func<RecordBatch, int, long?> readMicros,
        TimestampType tsType,
        StructType structType,
        ListType listType,
        long windowUs,
        long slideUs,
        long startTimeUs,
        CancellationToken token)
    {
        int n = batch.Length;
        int approxPerRow = (int)((windowUs - 1) / slideUs + 1);
        var offsets = new ArrowBuffer.Builder<int>(n + 1);
        var listValidity = new ArrowBuffer.BitmapBuilder(n);
        var starts = new ArrowBuffer.Builder<long>(checked(n * Math.Min(approxPerRow, 8)));
        var ends = new ArrowBuffer.Builder<long>(checked(n * Math.Min(approxPerRow, 8)));
        int totalElements = 0;
        int nulls = 0;
        offsets.Append(0);

        for (int i = 0; i < n; i++)
        {
            if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
            if (readMicros(batch, i) is long tsUs)
            {
                long diff = checked(tsUs - startTimeUs);
                long rem = diff % slideUs;
                if (rem < 0) rem += slideUs;
                long lastStart = checked(tsUs - rem);
                int count = checked((int)((windowUs - rem - 1) / slideUs) + 1);
                long firstStart = checked(lastStart - (count - 1L) * slideUs);
                for (int k = 0; k < count; k++)
                {
                    long s = checked(firstStart + k * slideUs);
                    starts.Append(s);
                    ends.Append(checked(s + windowUs));
                }
                totalElements = checked(totalElements + count);
                listValidity.Append(true);
            }
            else
            {
                listValidity.Append(false);
                nulls++;
            }
            offsets.Append(totalElements);
        }

        var startArr = new TimestampArray(tsType, starts.Build(), ArrowBuffer.Empty, totalElements, 0, 0);
        var endArr = new TimestampArray(tsType, ends.Build(), ArrowBuffer.Empty, totalElements, 0, 0);
        var values = new StructArray(structType, totalElements, [startArr, endArr], ArrowBuffer.Empty, 0);
        var listNullBuf = nulls == 0 ? ArrowBuffer.Empty : listValidity.Build();
        return new ListArray(listType, n, offsets.Build(), values, listNullBuf, nulls);
    }
}
