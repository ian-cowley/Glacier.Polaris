using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Glacier.Polaris.Data;
using Parquet;
using Parquet.Schema;

namespace Glacier.Polaris.IO
{
    /// <summary>
    /// High-performance Parquet reader utilizing Parquet.Net for columnar extraction.
    /// </summary>
    public sealed class ParquetReader
    {
        private readonly string _filePath;
        private readonly string[]? _columns;

        public ParquetReader(string filePath, string[]? columns = null)
        {
            _filePath = filePath;
            _columns = columns;
        }

        private static readonly ParquetOptions DefaultReaderOptions = new() { UseDateOnlyTypeForDates = true };

        public static string[] PeekHeaders(string filePath)
        {
            return Task.Run(async () =>
            {
                using var fileStream = File.OpenRead(filePath);
                await using var reader = await Parquet.ParquetReader.CreateAsync(fileStream, DefaultReaderOptions).ConfigureAwait(false);
                return reader.Schema.GetDataFields().Select(f => f.Name).ToArray();
            }).GetAwaiter().GetResult();
        }

        public async IAsyncEnumerable<DataFrame> ReadAsync([System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            using var fileStream = File.OpenRead(_filePath);
            await using var reader = await Parquet.ParquetReader.CreateAsync(fileStream, DefaultReaderOptions, cancellationToken: cancellationToken).ConfigureAwait(false);

            var fields = reader.Schema.GetDataFields();
            if (_columns != null && _columns.Length > 0)
            {
                fields = fields.Where(f => _columns.Contains(f.Name)).ToArray();
            }

            if (reader.RowGroupCount == 0)
            {
                if (fields.Length > 0)
                {
                    var emptyCols = new List<ISeries>(fields.Length);
                    foreach (var field in fields)
                    {
                        var emptySeries = CreateEmptySeries(field);
                        if (emptySeries != null)
                        {
                            emptyCols.Add(emptySeries);
                        }
                    }

                    if (emptyCols.Count > 0)
                    {
                        yield return new DataFrame(emptyCols);
                    }
                }
            }
            else if (reader.RowGroupCount == 1)
            {
                yield return await ReadRowGroupAsync(reader, 0, fields, cancellationToken).ConfigureAwait(false);
            }
            else
            {
                using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                var token = cts.Token;
                var channel = System.Threading.Channels.Channel.CreateBounded<DataFrame>(new System.Threading.Channels.BoundedChannelOptions(2)
                {
                    SingleWriter = true,
                    SingleReader = true,
                    FullMode = System.Threading.Channels.BoundedChannelFullMode.Wait
                });

                var producerTask = Task.Run(async () =>
                {
                    try
                    {
                        for (int i = 0; i < reader.RowGroupCount; i++)
                        {
                            token.ThrowIfCancellationRequested();
                            var df = await ReadRowGroupAsync(reader, i, fields, token).ConfigureAwait(false);
                            await channel.Writer.WriteAsync(df, token).ConfigureAwait(false);
                        }
                        channel.Writer.Complete();
                    }
                    catch (Exception ex)
                    {
                        channel.Writer.Complete(ex is OperationCanceledException ? null : ex);
                    }
                }, token);

                try
                {
                    await foreach (var df in channel.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false))
                    {
                        yield return df;
                    }
                }
                finally
                {
                    cts.Cancel();
                    try { await producerTask.ConfigureAwait(false); }
                    catch (OperationCanceledException) when (cts.IsCancellationRequested) { }
                }
            }
        }

        private static async Task<DataFrame> ReadRowGroupAsync(
            Parquet.ParquetReader reader,
            int rowGroupIndex,
            IReadOnlyList<DataField> fields,
            CancellationToken cancellationToken)
        {
            using var rowGroupReader = reader.OpenRowGroupReader(rowGroupIndex);
            int rowCount = (int)rowGroupReader.RowCount;
            var columns = new List<ISeries>(fields.Count);

            foreach (var field in fields)
            {
                var series = await ReadColumnAsSeriesAsync(rowGroupReader, field, rowCount, cancellationToken).ConfigureAwait(false);
                if (series != null)
                {
                    columns.Add(series);
                }
            }

            return new DataFrame(columns);
        }

        private static ISeries? CreateEmptySeries(DataField field)
        {
            var clrType = field.ClrType;
            if (clrType == typeof(int) || clrType == typeof(int?)) return new Int32Series(field.Name, 0);
            if (clrType == typeof(long) || clrType == typeof(long?)) return new Int64Series(field.Name, 0);
            if (clrType == typeof(double) || clrType == typeof(double?)) return new Float64Series(field.Name, 0);
            if (clrType == typeof(float) || clrType == typeof(float?)) return new Float32Series(field.Name, 0);
            if (clrType == typeof(bool) || clrType == typeof(bool?)) return new BooleanSeries(field.Name, 0);
            if (clrType == typeof(string) || clrType == typeof(ReadOnlyMemory<char>) || clrType == typeof(ReadOnlyMemory<char>?)) return Utf8StringSeries.FromStrings(field.Name, Array.Empty<string?>());
            if (clrType == typeof(byte[]) || clrType == typeof(ReadOnlyMemory<byte>) || clrType == typeof(ReadOnlyMemory<byte>?)) return new BinarySeries(field.Name, Array.Empty<byte[]?>());
            if (clrType == typeof(sbyte) || clrType == typeof(sbyte?)) return new Int8Series(field.Name, 0);
            if (clrType == typeof(byte) || clrType == typeof(byte?)) return new UInt8Series(field.Name, 0);
            if (clrType == typeof(short) || clrType == typeof(short?)) return new Int16Series(field.Name, 0);
            if (clrType == typeof(ushort) || clrType == typeof(ushort?)) return new UInt16Series(field.Name, 0);
            if (clrType == typeof(uint) || clrType == typeof(uint?)) return new UInt32Series(field.Name, 0);
            if (clrType == typeof(ulong) || clrType == typeof(ulong?)) return new UInt64Series(field.Name, 0);
            if (clrType == typeof(DateTime) || clrType == typeof(DateTime?) ||
                clrType == typeof(DateTimeOffset) || clrType == typeof(DateTimeOffset?))
                return new DatetimeSeries(field.Name, 0);
            if (clrType == typeof(DateOnly) || clrType == typeof(DateOnly?)) return new DateSeries(field.Name, 0);
            if (clrType == typeof(decimal) || clrType == typeof(decimal?)) return new DecimalSeries(field.Name, 0);
            if (clrType == typeof(TimeSpan) || clrType == typeof(TimeSpan?)) return new DurationSeries(field.Name, 0);
            return Utf8StringSeries.FromStrings(field.Name, Array.Empty<string?>());
        }

        private static async Task<ISeries?> ReadColumnAsSeriesAsync(
            ParquetRowGroupReader rowGroupReader,
            DataField field,
            int rowCount,
            CancellationToken cancellationToken)
        {
            var clrType = field.ClrType;
            bool isNullable = field.IsNullable;

            if (clrType == typeof(int) || clrType == typeof(int?))
            {
                var series = new Int32Series(field.Name, rowCount);
                if (isNullable)
                {
                    var buf = new int?[rowCount];
                    await rowGroupReader.ReadAsync<int>(field, buf.AsMemory(), cancellationToken: cancellationToken).ConfigureAwait(false);
                    for (int j = 0; j < rowCount; j++)
                    {
                        if (buf[j].HasValue) { series.Memory.Span[j] = buf[j]!.Value; series.ValidityMask.SetValid(j); }
                        else series.ValidityMask.SetNull(j);
                    }
                }
                else
                {
                    await rowGroupReader.ReadAsync<int>(field, series.Memory, cancellationToken: cancellationToken).ConfigureAwait(false);
                }
                return series;
            }

            if (clrType == typeof(long) || clrType == typeof(long?))
            {
                var series = new Int64Series(field.Name, rowCount);
                if (isNullable)
                {
                    var buf = new long?[rowCount];
                    await rowGroupReader.ReadAsync<long>(field, buf.AsMemory(), cancellationToken: cancellationToken).ConfigureAwait(false);
                    for (int j = 0; j < rowCount; j++)
                    {
                        if (buf[j].HasValue) { series.Memory.Span[j] = buf[j]!.Value; series.ValidityMask.SetValid(j); }
                        else series.ValidityMask.SetNull(j);
                    }
                }
                else
                {
                    await rowGroupReader.ReadAsync<long>(field, series.Memory, cancellationToken: cancellationToken).ConfigureAwait(false);
                }
                return series;
            }

            if (clrType == typeof(double) || clrType == typeof(double?))
            {
                var series = new Float64Series(field.Name, rowCount);
                if (isNullable)
                {
                    var buf = new double?[rowCount];
                    await rowGroupReader.ReadAsync<double>(field, buf.AsMemory(), cancellationToken: cancellationToken).ConfigureAwait(false);
                    for (int j = 0; j < rowCount; j++)
                    {
                        if (buf[j].HasValue) { series.Memory.Span[j] = buf[j]!.Value; series.ValidityMask.SetValid(j); }
                        else series.ValidityMask.SetNull(j);
                    }
                }
                else
                {
                    await rowGroupReader.ReadAsync<double>(field, series.Memory, cancellationToken: cancellationToken).ConfigureAwait(false);
                }
                return series;
            }

            if (clrType == typeof(float) || clrType == typeof(float?))
            {
                var series = new Float32Series(field.Name, rowCount);
                if (isNullable)
                {
                    var buf = new float?[rowCount];
                    await rowGroupReader.ReadAsync<float>(field, buf.AsMemory(), cancellationToken: cancellationToken).ConfigureAwait(false);
                    for (int j = 0; j < rowCount; j++)
                    {
                        if (buf[j].HasValue) { series.Memory.Span[j] = buf[j]!.Value; series.ValidityMask.SetValid(j); }
                        else series.ValidityMask.SetNull(j);
                    }
                }
                else
                {
                    await rowGroupReader.ReadAsync<float>(field, series.Memory, cancellationToken: cancellationToken).ConfigureAwait(false);
                }
                return series;
            }

            if (clrType == typeof(bool) || clrType == typeof(bool?))
            {
                var series = new BooleanSeries(field.Name, rowCount);
                if (isNullable)
                {
                    var buf = new bool?[rowCount];
                    await rowGroupReader.ReadAsync<bool>(field, buf.AsMemory(), cancellationToken: cancellationToken).ConfigureAwait(false);
                    for (int j = 0; j < rowCount; j++)
                    {
                        if (buf[j].HasValue) { series.Memory.Span[j] = buf[j]!.Value; series.ValidityMask.SetValid(j); }
                        else series.ValidityMask.SetNull(j);
                    }
                }
                else
                {
                    await rowGroupReader.ReadAsync<bool>(field, series.Memory, cancellationToken: cancellationToken).ConfigureAwait(false);
                }
                return series;
            }

            if (clrType == typeof(string) || clrType == typeof(ReadOnlyMemory<char>) || clrType == typeof(ReadOnlyMemory<char>?))
            {
                var buf = new string?[rowCount];
                await rowGroupReader.ReadAsync(field, buf.AsMemory()!, cancellationToken: cancellationToken).ConfigureAwait(false);
                return Utf8StringSeries.FromStrings(field.Name, buf);
            }

            if (clrType == typeof(byte[]) || clrType == typeof(ReadOnlyMemory<byte>) || clrType == typeof(ReadOnlyMemory<byte>?))
            {
                var buf = new byte[]?[rowCount];
                await rowGroupReader.ReadAsync(field, buf.AsMemory()!, cancellationToken: cancellationToken).ConfigureAwait(false);
                return new BinarySeries(field.Name, buf);
            }

            if (clrType == typeof(sbyte) || clrType == typeof(sbyte?))
            {
                var series = new Int8Series(field.Name, rowCount);
                if (isNullable)
                {
                    var buf = new sbyte?[rowCount];
                    await rowGroupReader.ReadAsync<sbyte>(field, buf.AsMemory(), cancellationToken: cancellationToken).ConfigureAwait(false);
                    for (int j = 0; j < rowCount; j++)
                    {
                        if (buf[j].HasValue) { series.Memory.Span[j] = buf[j]!.Value; series.ValidityMask.SetValid(j); }
                        else series.ValidityMask.SetNull(j);
                    }
                }
                else
                {
                    await rowGroupReader.ReadAsync<sbyte>(field, series.Memory, cancellationToken: cancellationToken).ConfigureAwait(false);
                }
                return series;
            }

            if (clrType == typeof(byte) || clrType == typeof(byte?))
            {
                var series = new UInt8Series(field.Name, rowCount);
                if (isNullable)
                {
                    var buf = new byte?[rowCount];
                    await rowGroupReader.ReadAsync<byte>(field, buf.AsMemory(), cancellationToken: cancellationToken).ConfigureAwait(false);
                    for (int j = 0; j < rowCount; j++)
                    {
                        if (buf[j].HasValue) { series.Memory.Span[j] = buf[j]!.Value; series.ValidityMask.SetValid(j); }
                        else series.ValidityMask.SetNull(j);
                    }
                }
                else
                {
                    await rowGroupReader.ReadAsync<byte>(field, series.Memory, cancellationToken: cancellationToken).ConfigureAwait(false);
                }
                return series;
            }

            if (clrType == typeof(short) || clrType == typeof(short?))
            {
                var series = new Int16Series(field.Name, rowCount);
                if (isNullable)
                {
                    var buf = new short?[rowCount];
                    await rowGroupReader.ReadAsync<short>(field, buf.AsMemory(), cancellationToken: cancellationToken).ConfigureAwait(false);
                    for (int j = 0; j < rowCount; j++)
                    {
                        if (buf[j].HasValue) { series.Memory.Span[j] = buf[j]!.Value; series.ValidityMask.SetValid(j); }
                        else series.ValidityMask.SetNull(j);
                    }
                }
                else
                {
                    await rowGroupReader.ReadAsync<short>(field, series.Memory, cancellationToken: cancellationToken).ConfigureAwait(false);
                }
                return series;
            }

            if (clrType == typeof(ushort) || clrType == typeof(ushort?))
            {
                var series = new UInt16Series(field.Name, rowCount);
                if (isNullable)
                {
                    var buf = new ushort?[rowCount];
                    await rowGroupReader.ReadAsync<ushort>(field, buf.AsMemory(), cancellationToken: cancellationToken).ConfigureAwait(false);
                    for (int j = 0; j < rowCount; j++)
                    {
                        if (buf[j].HasValue) { series.Memory.Span[j] = buf[j]!.Value; series.ValidityMask.SetValid(j); }
                        else series.ValidityMask.SetNull(j);
                    }
                }
                else
                {
                    await rowGroupReader.ReadAsync<ushort>(field, series.Memory, cancellationToken: cancellationToken).ConfigureAwait(false);
                }
                return series;
            }

            if (clrType == typeof(uint) || clrType == typeof(uint?))
            {
                var series = new UInt32Series(field.Name, rowCount);
                if (isNullable)
                {
                    var buf = new uint?[rowCount];
                    await rowGroupReader.ReadAsync<uint>(field, buf.AsMemory(), cancellationToken: cancellationToken).ConfigureAwait(false);
                    for (int j = 0; j < rowCount; j++)
                    {
                        if (buf[j].HasValue) { series.Memory.Span[j] = buf[j]!.Value; series.ValidityMask.SetValid(j); }
                        else series.ValidityMask.SetNull(j);
                    }
                }
                else
                {
                    await rowGroupReader.ReadAsync<uint>(field, series.Memory, cancellationToken: cancellationToken).ConfigureAwait(false);
                }
                return series;
            }

            if (clrType == typeof(ulong) || clrType == typeof(ulong?))
            {
                var series = new UInt64Series(field.Name, rowCount);
                if (isNullable)
                {
                    var buf = new ulong?[rowCount];
                    await rowGroupReader.ReadAsync<ulong>(field, buf.AsMemory(), cancellationToken: cancellationToken).ConfigureAwait(false);
                    for (int j = 0; j < rowCount; j++)
                    {
                        if (buf[j].HasValue) { series.Memory.Span[j] = buf[j]!.Value; series.ValidityMask.SetValid(j); }
                        else series.ValidityMask.SetNull(j);
                    }
                }
                else
                {
                    await rowGroupReader.ReadAsync<ulong>(field, series.Memory, cancellationToken: cancellationToken).ConfigureAwait(false);
                }
                return series;
            }

            if (clrType == typeof(DateTime) || clrType == typeof(DateTime?))
            {
                var series = new DatetimeSeries(field.Name, rowCount);
                var epoch = new DateTime(1970, 1, 1, 0, 0, 0, DateTimeKind.Utc);
                if (isNullable)
                {
                    var buf = new DateTime?[rowCount];
                    await rowGroupReader.ReadAsync<DateTime>(field, buf.AsMemory(), cancellationToken: cancellationToken).ConfigureAwait(false);
                    for (int j = 0; j < rowCount; j++)
                    {
                        if (buf[j].HasValue)
                        {
                            series.Memory.Span[j] = (buf[j]!.Value.ToUniversalTime().Ticks - epoch.Ticks) / 10;
                            series.ValidityMask.SetValid(j);
                        }
                        else series.ValidityMask.SetNull(j);
                    }
                }
                else
                {
                    var buf = new DateTime[rowCount];
                    await rowGroupReader.ReadAsync<DateTime>(field, buf.AsMemory(), cancellationToken: cancellationToken).ConfigureAwait(false);
                    for (int j = 0; j < rowCount; j++)
                        series.Memory.Span[j] = (buf[j].ToUniversalTime().Ticks - epoch.Ticks) / 10;
                }
                return series;
            }

            if (clrType == typeof(DateTimeOffset) || clrType == typeof(DateTimeOffset?))
            {
                var series = new DatetimeSeries(field.Name, rowCount);
                var epoch = new DateTimeOffset(1970, 1, 1, 0, 0, 0, TimeSpan.Zero);
                if (isNullable)
                {
                    var buf = new DateTimeOffset?[rowCount];
                    await rowGroupReader.ReadAsync<DateTimeOffset>(field, buf.AsMemory(), cancellationToken: cancellationToken).ConfigureAwait(false);
                    for (int j = 0; j < rowCount; j++)
                    {
                        if (buf[j].HasValue)
                        {
                            series.Memory.Span[j] = (buf[j]!.Value.ToUniversalTime().Ticks - epoch.Ticks) / 10;
                            series.ValidityMask.SetValid(j);
                        }
                        else series.ValidityMask.SetNull(j);
                    }
                }
                else
                {
                    var buf = new DateTimeOffset[rowCount];
                    await rowGroupReader.ReadAsync<DateTimeOffset>(field, buf.AsMemory(), cancellationToken: cancellationToken).ConfigureAwait(false);
                    for (int j = 0; j < rowCount; j++)
                        series.Memory.Span[j] = (buf[j].ToUniversalTime().Ticks - epoch.Ticks) / 10;
                }
                return series;
            }

            if (clrType == typeof(DateOnly) || clrType == typeof(DateOnly?))
            {
                var series = new DateSeries(field.Name, rowCount);
                var epoch = new DateOnly(1970, 1, 1);
                if (isNullable)
                {
                    var buf = new DateOnly?[rowCount];
                    await rowGroupReader.ReadAsync<DateOnly>(field, buf.AsMemory(), cancellationToken: cancellationToken).ConfigureAwait(false);
                    for (int j = 0; j < rowCount; j++)
                    {
                        if (buf[j].HasValue)
                        {
                            series.Memory.Span[j] = buf[j]!.Value.DayNumber - epoch.DayNumber;
                            series.ValidityMask.SetValid(j);
                        }
                        else series.ValidityMask.SetNull(j);
                    }
                }
                else
                {
                    var buf = new DateOnly[rowCount];
                    await rowGroupReader.ReadAsync<DateOnly>(field, buf.AsMemory(), cancellationToken: cancellationToken).ConfigureAwait(false);
                    for (int j = 0; j < rowCount; j++)
                        series.Memory.Span[j] = buf[j].DayNumber - epoch.DayNumber;
                }
                return series;
            }

            if (clrType == typeof(decimal) || clrType == typeof(decimal?))
            {
                var series = new DecimalSeries(field.Name, rowCount);
                if (isNullable)
                {
                    var buf = new decimal?[rowCount];
                    await rowGroupReader.ReadAsync<decimal>(field, buf.AsMemory(), cancellationToken: cancellationToken).ConfigureAwait(false);
                    for (int j = 0; j < rowCount; j++)
                    {
                        if (buf[j].HasValue) { series.Memory.Span[j] = buf[j]!.Value; series.ValidityMask.SetValid(j); }
                        else series.ValidityMask.SetNull(j);
                    }
                }
                else
                {
                    await rowGroupReader.ReadAsync<decimal>(field, series.Memory, cancellationToken: cancellationToken).ConfigureAwait(false);
                }
                return series;
            }

            if (clrType == typeof(TimeSpan) || clrType == typeof(TimeSpan?))
            {
                var series = new DurationSeries(field.Name, rowCount);
                if (isNullable)
                {
                    var buf = new TimeSpan?[rowCount];
                    await rowGroupReader.ReadAsync<TimeSpan>(field, buf.AsMemory(), cancellationToken: cancellationToken).ConfigureAwait(false);
                    for (int j = 0; j < rowCount; j++)
                    {
                        if (buf[j].HasValue) { series.Memory.Span[j] = buf[j]!.Value.Ticks * 100; series.ValidityMask.SetValid(j); }
                        else series.ValidityMask.SetNull(j);
                    }
                }
                else
                {
                    var buf = new TimeSpan[rowCount];
                    await rowGroupReader.ReadAsync<TimeSpan>(field, buf.AsMemory(), cancellationToken: cancellationToken).ConfigureAwait(false);
                    for (int j = 0; j < rowCount; j++)
                        series.Memory.Span[j] = buf[j].Ticks * 100;
                }
                return series;
            }

            return null;
        }
    }
}
