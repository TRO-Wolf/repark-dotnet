using System.Linq.Expressions;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Expr = System.Linq.Expressions.Expression;

namespace QEngine;

internal sealed partial record ScalarExpression
{
    [ThreadStatic] private static TextTransformMemory? activeTextTransform;
    private static readonly long DefaultTransformMemoryBytes = new EngineOptions().MaxMemoryBytes;
    private static CancellationToken TextTransformCancellation => activeTextTransform?.Token ?? QueryResources.CurrentCancellation;

    private static long TransformStringBytes(long characters)
    {
        // .NET strings and Arrow string offsets are signed 32-bit. Check before
        // converting lengths or asking the allocator to construct a result.
        if (characters < 0 || characters > 0x3fffffdf)
            throw new StateLimitException("String transform exceeded the supported string length.");
        return checked(24 + characters * sizeof(char));
    }

    private static ResourceAccount? ReserveTransformText(long characters)
    {
        return ReserveTransformStorage(TransformStringBytes(characters));
    }

    private static ResourceAccount? ReserveTransformStorage(long bytes)
    {
        if (activeTextTransform is { } projection)
        {
            projection.ReserveTemporary(bytes);
            return null;
        }
        var account = QueryResources.CurrentMemoryAccount("String transform result");
        try
        {
            if (account is not null) account.Reserve(bytes);
            else if (bytes > DefaultTransformMemoryBytes)
                throw new StateLimitException("String transform exceeded maxMemoryBytes.");
            return account;
        }
        catch { account?.Dispose(); throw; }
    }

    private Func<RecordBatch, CancellationToken, IArrowArray>? CompileTextTransformProjection()
    {
        if (Type is not StringType) return null;
        var finder = new TextTransformFinder();
        finder.Visit(Body);
        if (!finder.Found) return null;
        var read = Expr.Lambda<Func<RecordBatch, int, string?>>(Body, Batch, Row).Compile();
        return (batch, token) =>
        {
            using var memory = new TextTransformMemory(token);
            var previous = activeTextTransform;
            activeTextTransform = memory;
            try
            {
                memory.Reserve(checked(1024L + 16L * batch.Length));
                var builder = new StringArray.Builder();
                builder.Reserve(batch.Length);
                long outputBytes = 0;
                for (int row = 0; row < batch.Length; row++)
                {
                    if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                    string? value = read(batch, row);
                    if (value is not null)
                    {
                        long bytes = TransformUtf8Bytes(value, token);
                        outputBytes = checked(outputBytes + bytes);
                        if (outputBytes > int.MaxValue) throw new StateLimitException("String transform exceeded Arrow string offset capacity.");
                        // Growing Arrow buffers can temporarily retain their old
                        // and new capacity. Keep this separate from row strings.
                        memory.Reserve(checked(bytes * 3));
                    }
                    builder.Append(value);
                    memory.ReleaseTemporary();
                }
                token.ThrowIfCancellationRequested();
                return builder.Build();
            }
            finally { activeTextTransform = previous; }
        };
    }

    private static long TransformUtf8Bytes(string value, CancellationToken token)
    {
        long bytes = 0;
        for (int start = 0; start < value.Length;)
        {
            token.ThrowIfCancellationRequested();
            int length = Math.Min(8192, value.Length - start);
            if (start + length < value.Length && char.IsSurrogatePair(value[length + start - 1], value[length + start])) length--;
            bytes = checked(bytes + Encoding.UTF8.GetByteCount(value.AsSpan(start, length)));
            start += length;
        }
        return bytes;
    }

    private sealed class TextTransformMemory(CancellationToken token) : IDisposable
    {
        private readonly ResourceAccount? account = QueryResources.CurrentMemoryAccount("String transform projection");
        private long held, temporary;
        internal CancellationToken Token => token;

        internal void Reserve(long bytes)
        {
            if (account is not null) account.Reserve(bytes);
            else if (bytes > DefaultTransformMemoryBytes - held)
                throw new StateLimitException("String transform exceeded maxMemoryBytes.");
            held = checked(held + bytes);
        }

        internal void ReserveTemporary(long bytes)
        {
            Reserve(bytes);
            temporary = checked(temporary + bytes);
        }

        internal void ReleaseTemporary()
        {
            account?.Release(temporary);
            held -= temporary;
            temporary = 0;
        }

        public void Dispose() => account?.Dispose();
    }

    private sealed class TextTransformFinder : ExpressionVisitor
    {
        internal bool Found;
        protected override Expression VisitMethodCall(MethodCallExpression node)
        {
            if (node.Method.DeclaringType == typeof(ScalarExpression) &&
                node.Method.Name is nameof(SubstringText) or nameof(PadText) or nameof(ConcatWsText)) Found = true;
            return base.VisitMethodCall(node);
        }
    }
}
