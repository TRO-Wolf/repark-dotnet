using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergDataWriterMetricsAllocationTests
{
    private static readonly Type MetricsType = typeof(IcebergDataWriter).GetNestedType("FileMetrics", BindingFlags.NonPublic)!;
    private static readonly MethodInfo Observe = MetricsType.GetMethod("Observe", BindingFlags.Instance | BindingFlags.NonPublic)!;
    private static readonly MethodInfo HashRows = MetricsType.GetMethod("HashRows", BindingFlags.Static | BindingFlags.NonPublic)!;
    private static readonly MethodInfo Bind = typeof(IcebergDataWriter).GetMethod("Bind", BindingFlags.Static | BindingFlags.NonPublic)!;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ObserveDoesNotAllocatePerCellEvenWhenEveryRowChangesBounds(bool withDigest)
    {
        using var batch = Batch(60_007);
        var bindings = Bindings(batch.Schema);
        using var digest = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        void Measure()
        {
            var metrics = Activator.CreateInstance(MetricsType, BindingFlags.Instance | BindingFlags.NonPublic,
                null, [bindings, 16 << 10], null)!;
            var observe = Observe.CreateDelegate<Action<RecordBatch, IncrementalHash?, CancellationToken>>(metrics);
            long before = GC.GetAllocatedBytesForCurrentThread();
            observe(batch, withDigest ? digest : null, CancellationToken.None);
            long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
            // Only geometrically grown UTF-8/binary extrema buffers may allocate.
            // Input construction and native Parquet I/O are outside this hot-path check.
            Assert.InRange(allocated, 0, 16 * 1024);
        }
        Measure();
        Measure();
    }

    [Fact]
    public void HashRowsDoesNotAllocatePerCellForTypedAndVariableWidthColumns()
    {
        using var batch = Batch(60_007);
        var bindings = Bindings(batch.Schema);
        using var digest = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        // Bind the private Binding[] argument once. MethodInfo.Invoke can generate a
        // reflection stub on the measured call and charge it to the hashing loop.
        var hash = Expression.Lambda<Action>(Expression.Call(HashRows,
            Expression.Constant(batch), Expression.Constant(bindings),
            Expression.Constant(digest), Expression.Constant(CancellationToken.None))).Compile();
        hash();
        Assert.InRange(ThreadAllocation.Least(() =>
        {
            long before = GC.GetAllocatedBytesForCurrentThread();
            hash();
            return GC.GetAllocatedBytesForCurrentThread() - before;
        }), 0, 4096);
    }

    private static object Bindings(Schema arrow)
    {
        var json = """
            {"format-version":2,"table-uuid":"12345678-1234-4321-8765-123456789abc","location":"file:///synthetic",
            "last-sequence-number":0,"last-updated-ms":0,"last-column-id":10,"current-schema-id":0,"schemas":[
            """ + IcebergDataWriter.SchemaJson(arrow) + """
            ],"default-spec-id":0,"last-partition-id":999,"partition-specs":[{"spec-id":0,"fields":[]}],
            "default-sort-order-id":0,"sort-orders":[{"order-id":0,"fields":[]}]}
            """;
        var schema = IcebergTableMetadata.Parse(Encoding.UTF8.GetBytes(json)).CurrentSchema;
        return ((ITuple)Bind.Invoke(null, [arrow, schema])!)[1]!;
    }

    private static RecordBatch Batch(int length)
    {
        var schema = new Schema([
            new Field("timestamp", new TimestampType(TimeUnit.Microsecond, (string?)null), true),
            new Field("text", StringType.Default, true), new Field("number", DoubleType.Default, true),
            new Field("integer", Int64Type.Default, true), new Field("binary", BinaryType.Default, true),
            new Field("single", FloatType.Default, true), new Field("flag", BooleanType.Default, true),
            new Field("date", Date32Type.Default, true), new Field("small", Int32Type.Default, true)], null);
        object? Cell(int row, int column) => row % 17 == 0 ? null : column switch
        {
            0 => (long)row * 1000,
            1 => row.ToString("D8", System.Globalization.CultureInfo.InvariantCulture) + "é😀",
            2 => row % 23 == 0 ? double.NaN : row * -0.5,
            3 => -(long)row,
            4 => BitConverter.GetBytes(System.Net.IPAddress.HostToNetworkOrder((long)row)),
            5 => row % 23 == 0 ? float.NaN : row * 0.25f,
            6 => row % 2 == 0,
            _ => row
        };
        return new RecordBatch(schema, Enumerable.Range(0, schema.FieldsList.Count).Select(column =>
            ArrowValues.Build(schema.GetFieldByIndex(column).DataType,
                Enumerable.Range(0, length).Select(row => Cell(row, column)))), length);
    }
}
