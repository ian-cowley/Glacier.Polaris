using System;
using System.Collections.Generic;
using System.Linq;
using Glacier.Formats.Arrow;

namespace Glacier.Polaris
{
    public enum JoinType
    {
        Inner,
        Left,
        Outer,
        Cross,
        AsOf,
        Semi,
        Anti
    }

    public class DataFrame : IDisposable
    {
        private readonly List<ISeries> _columns;
        private int _disposed;

        public List<ISeries> Columns
        {
            get
            {
                ObjectDisposedException.ThrowIf(_disposed != 0, this);
                return _columns;
            }
        }

        public int RowCount
        {
            get
            {
                ObjectDisposedException.ThrowIf(_disposed != 0, this);
                return _columns.Count > 0 ? _columns[0].Length : 0;
            }
        }

        public virtual void Dispose()
        {
            if (System.Threading.Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                foreach (var col in _columns) col.Dispose();
            }
        }

        public DataFrame()
        {
            _columns = new List<ISeries>();
        }

        public DataFrame(IEnumerable<ISeries> columns)
        {
            _columns = columns.ToList();
        }
        public LazyFrame Lazy()
        {
            ObjectDisposedException.ThrowIf(_disposed != 0, this);
            return LazyFrame.FromDataFrame(this);
        }

        public DataFrame Select(params Expr[] exprs)
        {
            ObjectDisposedException.ThrowIf(_disposed != 0, this);
            return ExecutionEngine.ExecuteSync(Lazy().Select(exprs).PlanNode);
        }

        public DataFrame Select(params string[] columnNames)
        {
            return Select(columnNames.Select(Expr.Col).ToArray());
        }

        public DataFrame Filter(Expr predicate)
        {
            ObjectDisposedException.ThrowIf(_disposed != 0, this);
            return ExecutionEngine.ExecuteSync(Lazy().Filter(predicate).PlanNode);
        }

        public DataFrame Drop(params string[] columnNames)
        {
            if (columnNames == null || columnNames.Length == 0) return this.Clone();
            var dropSet = new System.Collections.Generic.HashSet<string>(columnNames, StringComparer.Ordinal);
            var remainingCols = Columns.Where(c => !dropSet.Contains(c.Name)).Select(c => c.Clone()).ToList();
            return new DataFrame(remainingCols);
        }

        public DataFrame WithColumns(params Expr[] exprs)
        {
            ObjectDisposedException.ThrowIf(_disposed != 0, this);
            return ExecutionEngine.ExecuteSync(Lazy().WithColumns(exprs).PlanNode);
        }

        public DataFrame VStack(DataFrame other)
        {
            if (other == null) throw new ArgumentNullException(nameof(other));
            return Concat(new[] { this, other });
        }

        public DataFrame HStack(DataFrame other)
        {
            if (other == null) throw new ArgumentNullException(nameof(other));
            if (RowCount != other.RowCount && RowCount != 0 && other.RowCount != 0)
                throw new InvalidOperationException($"Cannot HStack dataframes with unequal row counts: {RowCount} vs {other.RowCount}");
            var newCols = new System.Collections.Generic.List<ISeries>(Columns.Count + other.Columns.Count);
            foreach (var c in Columns) newCols.Add(c.Clone());
            foreach (var c in other.Columns) newCols.Add(c.Clone());
            return new DataFrame(newCols);
        }

        public System.Collections.Generic.List<DataFrame> PartitionBy(params string[] columnNames)
        {
            if (columnNames == null || columnNames.Length == 0)
                return new System.Collections.Generic.List<DataFrame> { this.Clone() };

            var cols = columnNames.Select(c => GetColumn(c)).ToArray();
            var groups = Compute.GroupByKernels.GroupBy(cols);
            var result = new System.Collections.Generic.List<DataFrame>(groups.Count);

            foreach (var group in groups)
            {
                var subCols = new System.Collections.Generic.List<ISeries>(Columns.Count);
                var groupSpan = System.Runtime.InteropServices.CollectionsMarshal.AsSpan(group);
                foreach (var col in Columns)
                {
                    var subCol = Compute.UniqueKernels.CreateSeriesForTake(col, groupSpan);
                    col.Take(subCol, groupSpan);
                    subCols.Add(subCol);
                }
                result.Add(new DataFrame(subCols));
            }
            return result;
        }

        public System.Collections.Generic.Dictionary<string, DataFrame> PartitionByDict(params string[] columnNames)
        {
            if (columnNames == null || columnNames.Length == 0)
                return new System.Collections.Generic.Dictionary<string, DataFrame> { [""] = this.Clone() };

            var cols = columnNames.Select(c => GetColumn(c)).ToArray();
            var groups = Compute.GroupByKernels.GroupBy(cols);
            var result = new System.Collections.Generic.Dictionary<string, DataFrame>(groups.Count);

            foreach (var group in groups)
            {
                if (group.Count == 0) continue;
                string key = string.Join("_", cols.Select(c => c.Get(group[0])?.ToString() ?? "null"));
                var subCols = new System.Collections.Generic.List<ISeries>(Columns.Count);
                var groupSpan = System.Runtime.InteropServices.CollectionsMarshal.AsSpan(group);
                foreach (var col in Columns)
                {
                    var subCol = Compute.UniqueKernels.CreateSeriesForTake(col, groupSpan);
                    col.Take(subCol, groupSpan);
                    subCols.Add(subCol);
                }
                result[key] = new DataFrame(subCols);
            }
            return result;
        }

        public DataFrame Sort(string columnName, bool descending = false)
        {
            ObjectDisposedException.ThrowIf(_disposed != 0, this);
            return ExecutionEngine.ExecuteSync(Lazy().Sort(columnName, descending).PlanNode);
        }

        public DataFrame Sort(string[] columnNames, bool[] descending)
        {
            ObjectDisposedException.ThrowIf(_disposed != 0, this);
            return ExecutionEngine.ExecuteSync(Lazy().Sort(columnNames, descending).PlanNode);
        }

        public DataFrame Sort(params string[] columnNames)
        {
            return Sort(columnNames, columnNames.Select(_ => false).ToArray());
        }

        public DataFrame Limit(int n)
        {
            ObjectDisposedException.ThrowIf(_disposed != 0, this);
            return ExecutionEngine.ExecuteSync(Lazy().Limit(n).PlanNode);
        }
        public DataFrame Transpose(bool include_header = false, string header_name = "column", string[]? column_names = null)
        {
            return Compute.TransposeKernels.Transpose(this, include_header, header_name, column_names);
        }
        public ISeries GetColumn(string name) => Columns.First(c => c.Name == name);

        public static LazyFrame ScanCsv(string filePath) => LazyFrame.ScanCsv(filePath);
        public static LazyFrame ScanJson(string filePath, string[]? columns = null) => LazyFrame.ScanJson(filePath, columns);
        public static DataFrame ReadJson(string filePath, string[]? columns = null) => IO.JsonReader.Read(filePath, columns);

        public void WriteCsv(string filePath, char separator = ',', bool includeHeader = true, bool includeBom = false)
        {
            IO.CsvWriter.Write(this, filePath, separator, includeHeader, includeBom);
        }

        public void WriteParquet(string filePath)
        {
            IO.ParquetWriter.Write(this, filePath);
        }

        public void WriteJson(string filePath, bool ndjson = true)
        {
            IO.JsonWriter.Write(this, filePath, ndjson);
        }

        public void WriteIpc(string filePath)
        {
            IO.IpcWriter.Write(this, filePath);
        }

        /// <summary>
        /// Writes the DataFrame to Glacier Compact Columnar IPC v1 stream format via <c>Glacier.Formats.Arrow</c>
        /// (custom compact framing; not Apache Arrow FlatBuffers wire-compatible).
        /// </summary>
        public void WriteIpcStream(string filePath)
        {
            IO.IpcWriter.WriteStream(this, filePath);
        }

        public Task<DataFrame> SortBy(params string[] columnNames)
        {
            return Task.FromResult(Sort(columnNames));
        }

        public Task<DataFrame> SortBy(string columnName, bool descending)
        {
            return Task.FromResult(Sort(columnName, descending));
        }

        public Task<DataFrame> SortBy(string[] columnNames, bool[] descending)
        {
            return Task.FromResult(Sort(columnNames, descending));
        }

        public DataFrame SortByEager(params string[] columnNames)
        {
            return Sort(columnNames);
        }

        public DataFrame SortByEager(string columnName, bool descending)
        {
            return Sort(columnName, descending);
        }

        public DataFrame SortByEager(string[] columnNames, bool[] descending)
        {
            return Sort(columnNames, descending);
        }

        public DataFrame Join(DataFrame other, string on, JoinType type = JoinType.Inner)
        {
            if (type == JoinType.Cross)
            {
                return Join(other, Array.Empty<string>(), Array.Empty<string>(), JoinType.Cross);
            }
            return Join(other, new[] { on }, new[] { on }, type);
        }

        public DataFrame Join(DataFrame other, string[] on, JoinType type = JoinType.Inner)
        {
            return Join(other, on, on, type);
        }

        public DataFrame Join(DataFrame other, string[] leftOn, string[] rightOn, JoinType type = JoinType.Inner)
        {
            ArgumentNullException.ThrowIfNull(other);

            ISeries[] leftKeys = Array.Empty<ISeries>();
            ISeries[] rightKeys = Array.Empty<ISeries>();

            if (type != JoinType.Cross)
            {
                ArgumentNullException.ThrowIfNull(leftOn);
                ArgumentNullException.ThrowIfNull(rightOn);
                if (leftOn.Length == 0)
                    throw new ArgumentException("At least one join key column is required.", nameof(leftOn));
                if (leftOn.Length != rightOn.Length)
                    throw new ArgumentException($"Join key arity mismatch: left has {leftOn.Length} keys, right has {rightOn.Length} keys.");

                leftKeys = leftOn.Select(GetColumn).ToArray();
                rightKeys = rightOn.Select(other.GetColumn).ToArray();

                for (int k = 0; k < leftKeys.Length; k++)
                {
                    bool bothStrings = (leftKeys[k] is Data.Utf8StringSeries or Data.Utf8ViewSeries) &&
                                       (rightKeys[k] is Data.Utf8StringSeries or Data.Utf8ViewSeries);
                    if (!bothStrings && (leftKeys[k].GetType() != rightKeys[k].GetType() || leftKeys[k].DataType != rightKeys[k].DataType))
                    {
                        throw new ArgumentException(
                            $"Join key type mismatch at '{leftOn[k]}' / '{rightOn[k]}': {leftKeys[k].DataType.Name} vs {rightKeys[k].DataType.Name}.");
                    }
                }
            }

            Compute.JoinKernels.JoinResult result;
            bool hasNulls = false;

            switch (type)
            {
                case JoinType.Inner:
                    result = (leftKeys.Length == 1 && leftKeys[0] is Data.Int32Series liInner && rightKeys[0] is Data.Int32Series riInner)
                        ? Compute.JoinKernels.InnerJoin(liInner, riInner)
                        : Compute.JoinKernels.InnerJoin(leftKeys, rightKeys);
                    break;
                case JoinType.Left:
                    result = (leftKeys.Length == 1 && leftKeys[0] is Data.Int32Series liLeft && rightKeys[0] is Data.Int32Series riLeft)
                        ? Compute.JoinKernels.LeftJoin(liLeft, riLeft)
                        : Compute.JoinKernels.LeftJoin(leftKeys, rightKeys);
                    hasNulls = true;
                    break;
                case JoinType.Outer:
                    result = (leftKeys.Length == 1 && leftKeys[0] is Data.Int32Series liOuter && rightKeys[0] is Data.Int32Series riOuter)
                        ? Compute.JoinKernels.OuterJoin(liOuter, riOuter)
                        : Compute.JoinKernels.OuterJoin(leftKeys, rightKeys);
                    hasNulls = true;
                    break;
                case JoinType.Cross:
                    result = Compute.JoinKernels.CrossJoin(this.RowCount, other.RowCount);
                    break;
                case JoinType.AsOf:
                    if (leftKeys.Length != 1)
                        throw new ArgumentException("AsOf join requires exactly one key column.");
                    result = (leftKeys[0] is Data.Int32Series liAsof && rightKeys[0] is Data.Int32Series riAsof && !liAsof.ValidityMask.HasNulls && !riAsof.ValidityMask.HasNulls)
                        ? Compute.JoinKernels.JoinAsof(liAsof, riAsof)
                        : Compute.JoinKernels.JoinAsof(leftKeys[0], rightKeys[0]);
                    hasNulls = true;
                    break;
                case JoinType.Semi:
                    result = (leftKeys.Length == 1 && leftKeys[0] is Data.Int32Series liSemi && rightKeys[0] is Data.Int32Series riSemi)
                        ? Compute.JoinKernels.SemiJoin(liSemi, riSemi)
                        : Compute.JoinKernels.SemiJoin(leftKeys, rightKeys);
                    break;
                case JoinType.Anti:
                    result = (leftKeys.Length == 1 && leftKeys[0] is Data.Int32Series liAnti && rightKeys[0] is Data.Int32Series riAnti)
                        ? Compute.JoinKernels.AntiJoin(liAnti, riAnti)
                        : Compute.JoinKernels.AntiJoin(leftKeys, rightKeys);
                    break;
                default:
                    throw new NotSupportedException();
            }

            var newCols = new List<ISeries>();

            foreach (var col in this.Columns)
            {
                newCols.Add(MaterializeColumn(col, result.LeftIndices, hasNulls));
            }

            if (type != JoinType.Semi && type != JoinType.Anti)
            {
                var rightKeySet = type != JoinType.Cross && type != JoinType.Outer
                    ? new HashSet<string>(rightOn, StringComparer.Ordinal)
                    : null;

                foreach (var col in other.Columns)
                {
                    if (rightKeySet != null && rightKeySet.Contains(col.Name)) continue;

                    string rightNewName = col.Name;
                    if (this.Columns.Any(c => c.Name == col.Name))
                    {
                        rightNewName += "_right";
                    }

                    var rightMatCol = MaterializeColumn(col, result.RightIndices, hasNulls);
                    newCols.Add(RenameSeries(rightMatCol, rightNewName));
                }
            }

            return new DataFrame(newCols);
        }

        public DataFrame JoinInner(DataFrame other, string on) => Join(other, on, JoinType.Inner);
        public DataFrame JoinLeft(DataFrame other, string on) => Join(other, on, JoinType.Left);
        public DataFrame JoinOuter(DataFrame other, string on) => Join(other, on, JoinType.Outer);
        public DataFrame JoinAsof(DataFrame other, string on) => Join(other, on, JoinType.AsOf);
        public DataFrame JoinSemi(DataFrame other, string on) => Join(other, on, JoinType.Semi);
        public DataFrame JoinAnti(DataFrame other, string on) => Join(other, on, JoinType.Anti);
        public DataFrame JoinCross(DataFrame other) => Join(other, "", JoinType.Cross);

        private ISeries RenameSeries(ISeries series, string newName)
        {
            if (series.Name == newName) return series;
            return series.CloneWithName(newName);
        }

        public DataFrame Pivot(string[] index, string pivot, string values, string agg = "sum")
        {
            return Compute.PivotKernels.Pivot(this, index, pivot, values, agg);
        }

        public DataFrame Pivot(string index, string pivot, string values, string agg = "sum")
        {
            return Pivot(new[] { index }, pivot, values, agg);
        }

        public DataFrame Melt(string[] idVars, string[] valueVars, string variableName = "variable", string valueName = "value")
        {
            return Compute.MeltKernels.Melt(this, idVars, valueVars, variableName, valueName);
        }

        public GroupByBuilder GroupBy(params string[] columnNames)
        {
            return new GroupByBuilder(this, columnNames);
        }

        /// <summary>
        /// Returns a new DataFrame with duplicate rows removed across all columns or the specified subset of columns.
        /// </summary>
        public DataFrame Unique(string[]? subset = null, bool maintainOrder = true)
        {
            if (Columns.Count == 0 || RowCount <= 1) return this;
            IReadOnlyList<ISeries> keyCols = (subset != null && subset.Length > 0)
                ? subset.Select(GetColumn).ToArray()
                : Columns;
            var indices = Compute.UniqueKernels.UniqueRowIndices(keyCols, maintainOrder);
            if (indices.Count == RowCount) return this;
            var indicesSpan = System.Runtime.InteropServices.CollectionsMarshal.AsSpan(indices);
            var newCols = new List<ISeries>(Columns.Count);
            foreach (var col in Columns)
            {
                var newCol = Compute.UniqueKernels.CreateSeriesForTake(col, indicesSpan);
                col.Take(newCol, indicesSpan);
                newCols.Add(newCol);
            }
            return new DataFrame(newCols);
        }


        public static DataFrame Concat(IEnumerable<DataFrame> chunks)

        {
            var results = chunks.Where(df => df.RowCount > 0).ToList();
            if (results.Count == 0) return new DataFrame();
            if (results.Count == 1) return results[0];

            int totalRows = results.Sum(df => df.RowCount);
            var firstDf = results[0];
            var newCols = new List<ISeries>();

            foreach (var col in firstDf.Columns)
            {
                if (col is Data.Int32Series)
                {
                    var newCol = new Data.Int32Series(col.Name, totalRows);
                    int offset = 0;
                    foreach (var df in results)
                    {
                        var c = (Data.Int32Series)df.GetColumn(col.Name);
                        c.Memory.Span.CopyTo(newCol.Memory.Span.Slice(offset));
                        c.ValidityMask.CopyTo(newCol.ValidityMask, offset);
                        offset += c.Length;
                    }
                    newCols.Add(newCol);
                }
                else if (col is Data.Float64Series)
                {
                    var newCol = new Data.Float64Series(col.Name, totalRows);
                    int offset = 0;
                    foreach (var df in results)
                    {
                        var c = (Data.Float64Series)df.GetColumn(col.Name);
                        c.Memory.Span.CopyTo(newCol.Memory.Span.Slice(offset));
                        c.ValidityMask.CopyTo(newCol.ValidityMask, offset);
                        offset += c.Length;
                    }
                    newCols.Add(newCol);
                }
                else if (col is Data.Utf8StringSeries or Data.Utf8ViewSeries)
                {
                    bool anyView = results.Any(df => df.GetColumn(col.Name) is Data.Utf8ViewSeries);
                    if (!anyView)
                    {
                        int totalBytes = results.Sum(df =>
                        {
                            var uc = (Data.Utf8StringSeries)df.GetColumn(col.Name);
                            return uc.Length > 0 ? uc.Offsets.Span[uc.Length] : 0;
                        });
                        var newCol = new Data.Utf8StringSeries(col.Name, totalRows, totalBytes);
                        int rowOffset = 0;
                        int byteOffset = 0;

                        var newOffsets = newCol.Offsets.Span;
                        var newData = newCol.DataBytes.Span;

                        foreach (var df in results)
                        {
                            var c = (Data.Utf8StringSeries)df.GetColumn(col.Name);
                            var cOffsets = c.Offsets.Span;
                            var cData = c.DataBytes.Span;
                            int usedBytes = c.Length > 0 ? cOffsets[c.Length] : 0;

                            cData.Slice(0, usedBytes).CopyTo(newData.Slice(byteOffset));
                            int prevOff = 0;
                            for (int i = 0; i < c.Length; i++)
                            {
                                int curOff = cOffsets[i] < prevOff ? prevOff : cOffsets[i];
                                prevOff = curOff;
                                newOffsets[rowOffset + i] = byteOffset + curOff;
                            }
                            c.ValidityMask.CopyTo(newCol.ValidityMask, rowOffset);

                            rowOffset += c.Length;
                            byteOffset += usedBytes;
                        }
                        newOffsets[totalRows] = byteOffset;
                        newCols.Add(newCol);
                    }
                    else
                    {
                        var newCol = new Data.Utf8ViewSeries(col.Name, totalRows);
                        try
                        {
                            int offset = 0;
                            foreach (var df in results)
                            {
                                var chunkCol = df.GetColumn(col.Name);
                                if (chunkCol is Data.Utf8ViewSeries uvChunk)
                                {
                                    uvChunk.CopyTo(newCol, offset);
                                    offset += uvChunk.Length;
                                }
                                else if (chunkCol is Data.Utf8StringSeries u8Chunk)
                                {
                                    using var tmpView = Data.Utf8ViewSeries.FromUtf8Series(u8Chunk);
                                    tmpView.CopyTo(newCol, offset);
                                    offset += u8Chunk.Length;
                                }
                                else
                                {
                                    throw new InvalidOperationException($"Incompatible column type {chunkCol.GetType().Name} during DataFrame.Concat for '{col.Name}'.");
                                }
                            }
                            newCols.Add(newCol);
                        }
                        catch
                        {
                            newCol.Dispose();
                            throw;
                        }
                    }
                }
                else if (col is Data.BinarySeries)
                {
                    int totalBytes = results.Sum(df => ((Data.BinarySeries)df.GetColumn(col.Name)).DataBytes.Length);
                    var newCol = new Data.BinarySeries(col.Name, totalRows, totalBytes);
                    int rowOffset = 0;
                    int byteOffset = 0;
                    var newOffsets = newCol.Offsets.Span;
                    var newData = newCol.DataBytes.Span;

                    foreach (var df in results)
                    {
                        var c = (Data.BinarySeries)df.GetColumn(col.Name);
                        var cOffsets = c.Offsets.Span;
                        var cData = c.DataBytes.Span;
                        int usedBytes = c.Length > 0 ? cOffsets[c.Length] : 0;

                        cData.Slice(0, usedBytes).CopyTo(newData.Slice(byteOffset));
                        for (int i = 0; i < c.Length; i++)
                        {
                            newOffsets[rowOffset + i] = byteOffset + cOffsets[i];
                        }
                        c.ValidityMask.CopyTo(newCol.ValidityMask, rowOffset);

                        rowOffset += c.Length;
                        byteOffset += usedBytes;
                    }
                    newOffsets[totalRows] = byteOffset;
                    newCols.Add(newCol);
                }
                else
                {
                    var newCol = col.CloneEmpty(totalRows);
                    int offset = 0;
                    foreach (var df in results)
                    {
                        var chunkCol = df.GetColumn(col.Name);
                        chunkCol.CopyTo(newCol, offset);
                        chunkCol.ValidityMask.CopyTo(newCol.ValidityMask, offset);
                        offset += chunkCol.Length;
                    }
                    newCols.Add(newCol);
                }
            }

            return new DataFrame(newCols);
        }
        public static DataFrame FromSqlReader(System.Data.IDataReader reader)
        {
            var columns = new List<ISeries>();
            int colCount = reader.FieldCount;

            var colData = new List<List<object?>>();
            for (int i = 0; i < colCount; i++) colData.Add(new List<object?>());

            int rowCount = 0;
            while (reader.Read())
            {
                for (int i = 0; i < colCount; i++)
                {
                    var val = reader.GetValue(i);
                    colData[i].Add(val == DBNull.Value ? null : val);
                }
                rowCount++;
            }

            for (int i = 0; i < colCount; i++)
            {
                string name = reader.GetName(i);
                var type = reader.GetFieldType(i);
                var data = colData[i];

                if (type == typeof(int)) columns.Add(Data.Int32Series.FromValues(name, data.Select(v => v == null ? (int?)null : Convert.ToInt32(v)).ToArray()));
                else if (type == typeof(double)) columns.Add(Data.Float64Series.FromValues(name, data.Select(v => v == null ? (double?)null : Convert.ToDouble(v)).ToArray()));
                else if (type == typeof(string)) columns.Add(Data.Utf8StringSeries.FromStrings(name, data.Select(v => v?.ToString()).ToArray()));
                else columns.Add(Data.Utf8StringSeries.FromStrings(name, data.Select(v => v?.ToString()).ToArray())); // Fallback
            }

            return new DataFrame(columns);
        }
        /// <summary>
        /// Materializes a column by taking rows at the given indices.
        /// If hasNulls is true, indices == -1 are treated as null entries.
        /// </summary>
        internal ISeries MaterializeColumn(ISeries source, int[] indices, bool hasNulls)
        {
            // Validation
            for (int i = 0; i < indices.Length; i++)
            {
                if (indices[i] >= source.Length)
                    throw new ArgumentOutOfRangeException(nameof(indices), $"Index {indices[i]} is out of range for series {source.Name} of length {source.Length}");
            }
            var target = Compute.UniqueKernels.CreateSeriesForTake(source, indices);
            source.Take(target, indices);

            // For joins with null entries (outer, left, asof), mark -1 indices as null
            if (hasNulls)
            {
                for (int i = 0; i < indices.Length; i++)
                {
                    if (indices[i] == -1)
                        target.ValidityMask.SetNull(i);
                }
            }

            return target;
        }

        public ArrowRecordBatch ToArrowRecordBatch() => IO.GlacierStorageBridge.ToGlacierRecordBatch(this);
        public ArrowRecordBatch ToArrow() => ToArrowRecordBatch();
        public ArrowRecordBatch ToGlacierRecordBatch() => IO.GlacierStorageBridge.ToGlacierRecordBatch(this);
        public void ToArrowIpc(System.IO.Stream destinationStream, bool leaveOpen = false) => IO.GlacierStorageBridge.ToArrowIpc(this, destinationStream, leaveOpen);
        public void ToArrowIpc(string filePath)
        {
            using var fs = System.IO.File.Create(filePath);
            ToArrowIpc(fs);
        }
        public static DataFrame FromArrowRecordBatch(ArrowRecordBatch batch) => IO.GlacierStorageBridge.FromGlacierRecordBatch(batch);
        public static DataFrame FromArrow(ArrowRecordBatch batch) => FromArrowRecordBatch(batch);
        public static DataFrame FromGlacierRecordBatch(ArrowRecordBatch batch) => IO.GlacierStorageBridge.FromGlacierRecordBatch(batch);
        public static DataFrame FromArrowIpc(System.IO.Stream sourceStream, bool leaveOpen = false) => IO.GlacierStorageBridge.FromArrowIpc(sourceStream, leaveOpen);
        public static DataFrame FromArrowIpc(string filePath)
        {
            using var fs = System.IO.File.OpenRead(filePath);
            return FromArrowIpc(fs);
        }
        /// <summary>
        /// Returns a new DataFrame containing only the last n rows.
        /// </summary>
        /// <summary>
        /// Returns a new DataFrame with rows from offset (inclusive) to offset + length.
        /// </summary>
        public DataFrame Slice(int offset, int length)
        {
            if (offset < 0) offset = RowCount + offset;
            if (offset < 0) offset = 0;
            if (offset >= RowCount) return new DataFrame(Columns.Select(c => c.CloneEmpty(0)).ToList());
            int actualLength = Math.Min(length, RowCount - offset);
            if (actualLength <= 0) return new DataFrame(Columns.Select(c => c.CloneEmpty(0)).ToList());
            var indices = Enumerable.Range(offset, actualLength).ToArray();
            var newCols = new List<ISeries>(Columns.Count);
            foreach (var col in Columns)
            {
                var newCol = Compute.UniqueKernels.CreateSeriesForTake(col, indices);
                col.Take(newCol, indices);
                newCols.Add(newCol);
            }
            return new DataFrame(newCols);
        }

        /// <summary>
        /// Returns a new DataFrame containing only the first n rows (default 5).
        /// </summary>
        public DataFrame Head(int n = 5) => Slice(0, n);

        /// <summary>
        /// Returns a new DataFrame containing only the last n rows.
        /// </summary>
        public DataFrame Tail(int n)
        {
            if (n <= 0) return new DataFrame(Columns.Select(c => c.CloneEmpty(0)).ToList());
            if (n >= RowCount) return this;
            int start = RowCount - n;
            var indices = Enumerable.Range(start, n).ToArray();
            var newCols = new List<ISeries>(Columns.Count);
            foreach (var col in Columns)
            {
                var newCol = Compute.UniqueKernels.CreateSeriesForTake(col, indices);
                col.Take(newCol, indices);
                newCols.Add(newCol);
            }
            return new DataFrame(newCols);
        }
        /// <summary>
        /// Returns a new DataFrame with n randomly selected rows.
        /// With replacement=true, same row can appear multiple times.
        /// </summary>
        public DataFrame Sample(int n, bool withReplacement = false)
        {
            if (n <= 0) return new DataFrame(Columns.Select(c => c.CloneEmpty(0)).ToList());
            if (n > RowCount && !withReplacement) n = RowCount;

            var rng = new Random(42); // deterministic seed for reproducibility
            var indices = new int[n];
            if (withReplacement)
            {
                for (int i = 0; i < n; i++)
                    indices[i] = rng.Next(RowCount);
            }
            else
            {
                // Fisher-Yates partial shuffle
                var pool = Enumerable.Range(0, RowCount).ToArray();
                int take = Math.Min(n, RowCount);
                for (int i = 0; i < take; i++)
                {
                    int j = rng.Next(i, RowCount);
                    (pool[i], pool[j]) = (pool[j], pool[i]);
                    indices[i] = pool[i];
                }
            }

            var newCols = new List<ISeries>(Columns.Count);
            foreach (var col in Columns)
            {
                var newCol = Compute.UniqueKernels.CreateSeriesForTake(col, indices);
                col.Take(newCol, indices);
                newCols.Add(newCol);
            }
            return new DataFrame(newCols);
        }
        /// <summary>
        /// Returns a statistical summary of numeric columns: count, null_count, mean, std, min, 25%, 50%, 75%, max.
        /// Matches Polars' DataFrame.describe() output format.
        /// </summary>
        public DataFrame Describe()
        {
            var statNames = new[] { "count", "null_count", "mean", "std", "min", "25%", "50%", "75%", "max" };
            var numericCols = Columns.Where(c => c is Data.Int32Series or Data.Float64Series).ToList();

            if (numericCols.Count == 0)
                return new DataFrame(new ISeries[] { Data.Utf8StringSeries.FromStrings("stat", statNames) });

            // Build stat rows: each row is a list of string values per column
            var statValues = new List<List<string?>>();

            foreach (var statName in statNames)
            {
                var row = new List<string?>();
                row.Add(statName);
                for (int i = 0; i < numericCols.Count; i++)
                {
                    var col = numericCols[i];
                    string? val = null;
                    switch (statName)
                    {
                        case "count":
                            val = (col.Length - col.ValidityMask.NullCount).ToString();
                            break;
                        case "null_count":
                            val = col.ValidityMask.NullCount.ToString();
                            break;
                        case "mean":
                            val = FormatScalar(Compute.AggregationKernels.Mean(col));
                            break;
                        case "std":
                            val = FormatScalar(Compute.AggregationKernels.Std(col));
                            break;
                        case "min":
                            val = FormatScalar(Compute.AggregationKernels.Min(col));
                            break;
                        case "25%":
                            val = FormatScalar(Compute.AggregationKernels.Quantile(col, 0.25));
                            break;
                        case "50%":
                            val = FormatScalar(Compute.AggregationKernels.Quantile(col, 0.50));
                            break;
                        case "75%":
                            val = FormatScalar(Compute.AggregationKernels.Quantile(col, 0.75));
                            break;
                        case "max":
                            val = FormatScalar(Compute.AggregationKernels.Max(col));
                            break;
                    }
                    row.Add(val);
                }
                statValues.Add(row);
            }

            var columnNames = new[] { "stat" }.Concat(numericCols.Select(c => c.Name)).ToArray();
            var seriesList = new List<ISeries>();
            for (int colIdx = 0; colIdx < columnNames.Length; colIdx++)
            {
                var colValues = statValues.Select(row => row[colIdx]).ToArray();
                seriesList.Add(Data.Utf8StringSeries.FromStrings(columnNames[colIdx], colValues));
            }
            return new DataFrame(seriesList);
        }
        private static string? FormatScalar(ISeries series)
        {
            if (series == null || series.Length == 0) return null;
            var val = series.Get(0);
            if (val == null) return null;
            if (val is double d)
                return d.ToString("G6", System.Globalization.CultureInfo.InvariantCulture);
            return val.ToString();
        }
        /// <summary>
        /// Returns a new DataFrame with rows removed where any (or all) subset columns have null values.
        /// Matching Polars' DataFrame.drop_nulls() behavior.
        /// </summary>
        public DataFrame DropNulls(string[]? subset = null, bool anyNull = true)
        {
            var cols = subset != null
                ? Columns.Where(c => subset.Contains(c.Name)).ToList()
                : Columns;
            if (cols.Count == 0) return this;

            var mask = new bool[RowCount];

            if (anyNull)
            {
                // Remove row if ANY subset column is null
                for (int i = 0; i < mask.Length; i++) mask[i] = true;
                foreach (var col in cols)
                {
                    for (int i = 0; i < col.Length; i++)
                    {
                        if (!col.ValidityMask.IsValid(i))
                            mask[i] = false;
                    }
                }
            }
            else
            {
                // Remove row only if ALL subset columns are null
                for (int i = 0; i < mask.Length; i++) mask[i] = true;
                foreach (var col in cols)
                {
                    for (int i = 0; i < col.Length; i++)
                    {
                        if (col.ValidityMask.IsValid(i))
                            mask[i] = false;
                    }
                }
                // Invert: mask is now "is this row null in ALL columns?"
                // We want rows that are NOT all-null
                mask = mask.Select(m => !m).ToArray();
            }

            var keepIndices = Enumerable.Range(0, RowCount).Where(i => mask[i]).ToArray();
            if (keepIndices.Length == RowCount) return this;
            return MaterializeRows(keepIndices);
        }        /// <summary>
                 /// Materializes a new DataFrame from the given row indices.
                 /// </summary>
        private DataFrame MaterializeRows(int[] indices)
        {
            var newCols = new List<ISeries>(Columns.Count);
            foreach (var col in Columns)
            {
                var newCol = Compute.UniqueKernels.CreateSeriesForTake(col, indices);
                col.Take(newCol, indices);
                newCols.Add(newCol);
            }
            return new DataFrame(newCols);
        }
        /// <summary>
        /// Fills NaN (double.NaN) values in Float64 columns with the specified value.
        /// Matching Polars' DataFrame.fill_nan() behavior.
        /// </summary>
        public DataFrame FillNan(double value)
        {
            var newCols = new List<ISeries>(Columns.Count);
            foreach (var col in Columns)
            {
                if (col is Data.Float64Series f64)
                {
                    var newCol = new Data.Float64Series(col.Name, f64.Length);
                    f64.Memory.Span.CopyTo(newCol.Memory.Span);
                    newCol.ValidityMask.CopyFrom(f64.ValidityMask);
                    for (int i = 0; i < f64.Length; i++)
                    {
                        if (double.IsNaN(f64.Memory.Span[i]))
                            newCol.Memory.Span[i] = value;
                    }
                    newCols.Add(newCol);
                }
                else
                {
                    newCols.Add(col);
                }
            }
            return new DataFrame(newCols);
        }
        /// <summary>
        /// Returns a new DataFrame with a column containing the row index (0-based) as Int32.
        /// Matching Polars' DataFrame.with_row_index() behavior.
        /// </summary>
        public DataFrame WithRowIndex(string name = "index")
        {
            var newCols = new List<ISeries>(Columns.Count + 1);
            var idxCol = new Data.Int32Series(name, RowCount);
            for (int i = 0; i < RowCount; i++) idxCol.Memory.Span[i] = i;
            newCols.Add(idxCol);
            foreach (var col in Columns)
            {
                // If a column already has this name, it gets renamed (like Polars)
                if (col.Name == name) continue;
                newCols.Add(col);
            }
            return new DataFrame(newCols);
        }
        /// <summary>
        /// Renames columns in the DataFrame using the provided mapping from old names to new names.
        /// Matching Polars' DataFrame.rename() behavior.
        /// </summary>
        public DataFrame Rename(Dictionary<string, string> mapping)
        {
            var newCols = new List<ISeries>(Columns.Count);
            foreach (var col in Columns)
            {
                if (mapping.TryGetValue(col.Name, out var newName))
                {
                    newCols.Add(col.CloneWithName(newName));
                }
                else
                {
                    newCols.Add(col);
                }
            }
            return new DataFrame(newCols);
        }
        /// <summary>
        /// Returns a new DataFrame with the count of null values per column.
        /// Matching Polars' DataFrame.null_count() behavior.
        /// </summary>
        public DataFrame NullCount()
        {
            var statCol = Data.Utf8StringSeries.FromStrings("column", Columns.Select(c => c.Name).ToArray());
            var countCol = new Data.Int32Series("null_count", Columns.Count);
            for (int i = 0; i < Columns.Count; i++)
                countCol.Memory.Span[i] = Columns[i].ValidityMask.NullCount;
            return new DataFrame(new ISeries[] { statCol, countCol });
        }
        /// <summary>
        /// Gets the schema of the DataFrame as a dictionary of column name -> data type.
        /// Matching Polars' DataFrame.schema property.
        /// </summary>
        public Dictionary<string, Type> Schema => Columns.ToDictionary(c => c.Name, c => c.DataType);

        /// <summary>
        /// Gets the data types of each column.
        /// Matching Polars' DataFrame.dtypes property.
        /// </summary>
        public Type[] Dtypes => Columns.Select(c => c.DataType).ToArray();

        /// <summary>
        /// Gets the column names of the DataFrame.
        /// Matching Polars' DataFrame.columns property.
        /// </summary>
        public string[] ColumnNames => Columns.Select(c => c.Name).ToArray();

        /// <summary>
        /// Returns the estimated memory usage of the DataFrame in bytes.
        /// Matching Polars' DataFrame.estimated_size() behavior.
        /// </summary>
        public long EstimatedSize()
        {
            long total = 0;
            foreach (var col in Columns)
            {
                total += EstimateColumnSize(col);
            }
            return total;
        }

        private static long EstimateColumnSize(ISeries series)
        {
            long size = 0;

            // ValidityMask: bit-packed, ulong per 64 elements
            int ulongCount = (series.Length + 63) / 64;
            size += ulongCount * sizeof(ulong);

            if (series is Data.Utf8ViewSeries uv)
            {
                size += uv.Length * 16L;
                foreach (var buf in uv.DataBuffers)
                    size += buf.Length;
            }
            else if (series is Data.Utf8StringSeries u8)
            {
                size += u8.DataBytes.Length;
                size += (u8.Length + 1) * sizeof(int);
            }
            else if (series is Data.BinarySeries bin)
            {
                size += bin.DataBytes.Length;
                size += (bin.Length + 1) * sizeof(int);
            }
            else if (series is Data.ListSeries list)
            {
                size += (list.Length + 1) * sizeof(int);
                size += EstimateColumnSize(list.Values);
            }
            else if (series is Data.StructSeries st)
            {
                foreach (var field in st.Fields)
                    size += EstimateColumnSize(field);
            }
            else if (series is Data.ArraySeries arr)
            {
                size += EstimateColumnSize(arr.Values);
            }
            else if (series is Data.NullSeries)
            {
                // just the validity mask
            }
            else if (series is Data.ObjectSeries)
            {
                size += series.Length * IntPtr.Size;
            }
            else if (series is Data.CategoricalSeries cat)
            {
                size += series.Length * sizeof(uint);
                foreach (var s in cat.RevMap)
                {
                    if (s != null)
                        size += System.Text.Encoding.UTF8.GetByteCount(s) + IntPtr.Size;
                }
            }
            else if (series is Data.EnumSeries en)
            {
                size += series.Length * sizeof(uint);
                foreach (var s in en.Categories)
                {
                    if (s != null)
                        size += System.Text.Encoding.UTF8.GetByteCount(s) + IntPtr.Size;
                }
            }
            else if (series is Data.DecimalSeries)
            {
                size += series.Length * 16; // decimal is 16 bytes on .NET
            }
            else
            {
                var elemType = series.DataType;
                if (elemType == typeof(int) || elemType == typeof(float) || elemType == typeof(uint)) size += series.Length * 4L;
                else if (elemType == typeof(long) || elemType == typeof(double) || elemType == typeof(ulong)) size += series.Length * 8L;
                else if (elemType == typeof(short) || elemType == typeof(ushort)) size += series.Length * 2L;
                else if (elemType == typeof(sbyte) || elemType == typeof(byte)) size += series.Length * 1L;
                else if (elemType == typeof(bool)) size += series.Length / 8L + 1L;
                else size += series.Length * 8L;
            }

            return size;
        }

        /// <summary>
        /// Converts the DataFrame to a dictionary mapping column names to lists of values.
        /// Matching Polars' DataFrame.to_dict() behavior.
        /// </summary>
        public Dictionary<string, List<object?>> ToDictionary()
        {
            var result = new Dictionary<string, List<object?>>(Columns.Count);
            foreach (var col in Columns)
            {
                var values = new List<object?>(RowCount);
                for (int i = 0; i < RowCount; i++)
                {
                    values.Add(col.Get(i));
                }
                result[col.Name] = values;
            }
            return result;
        }

        /// <summary>
        /// Converts the DataFrame to a <see cref="System.Data.DataTable"/>.
        /// Each column becomes a typed <see cref="System.Data.DataColumn"/> with values copied.
        /// Nulls are represented as <see cref="DBNull.Value"/>.
        /// This is the .NET ecosystem equivalent of Python Polars' DataFrame.to_pandas().
        /// </summary>
        public System.Data.DataTable ToDataTable()
        {
            var table = new System.Data.DataTable();
            foreach (var col in Columns)
            {
                Type dtType = col switch
                {
                    Data.Int32Series => typeof(int),
                    Data.Int64Series => typeof(long),
                    Data.Float64Series => typeof(double),
                    Data.Float32Series => typeof(float),
                    Data.BooleanSeries => typeof(bool),
                    Data.Utf8StringSeries => typeof(string),
                    Data.Utf8ViewSeries => typeof(string),
                    Data.DecimalSeries => typeof(decimal),
                    Data.Int8Series => typeof(sbyte),
                    Data.Int16Series => typeof(short),
                    Data.UInt8Series => typeof(byte),
                    Data.UInt16Series => typeof(ushort),
                    Data.UInt32Series => typeof(uint),
                    Data.UInt64Series => typeof(ulong),
                    Data.DateSeries => typeof(int),
                    Data.DatetimeSeries => typeof(long),
                    Data.DurationSeries => typeof(long),
                    Data.TimeSeries => typeof(long),
                    Data.BinarySeries => typeof(byte[]),
                    _ => typeof(object)
                };
                var dtCol = new System.Data.DataColumn(col.Name, dtType);
                table.Columns.Add(dtCol);
            }

            for (int row = 0; row < RowCount; row++)
            {
                var rowValues = new object?[Columns.Count];
                for (int c = 0; c < Columns.Count; c++)
                {
                    if (Columns[c].ValidityMask.IsValid(row))
                        rowValues[c] = Columns[c].Get(row);
                    else
                        rowValues[c] = DBNull.Value;
                }
                table.Rows.Add(rowValues);
            }

            return table;
        }
        /// <summary>Compute a histogram of the specified column with the given number of bins.</summary>
        public DataFrame Hist(string column, int bins)
        {
            return Compute.AnalyticalKernels.Histogram(GetColumn(column), bins);
        }

/// <summary>Compute Kernel Density Estimation (KDE) of the specified column.</summary>
public DataFrame Kde(string column, double bandwidth, int gridPoints = 100)
{
    return Compute.AnalyticalKernels.Kde(GetColumn(column), bandwidth, gridPoints);
}
        /// <summary>
        /// Creates a deep copy of the DataFrame with independent column data.
        /// Matching Polars' DataFrame.clone() behavior.
        /// </summary>
        public DataFrame Clone()
        {
            var newCols = new List<ISeries>(Columns.Count);
            foreach (var col in Columns)
            {
                newCols.Add(col.Clone());
            }
            return new DataFrame(newCols);
        }
        /// <summary>
        /// Remove all rows from the DataFrame while preserving the schema. Polars API: clear()
        /// </summary>
        public DataFrame Clear()
        {
            var newCols = new List<ISeries>(Columns.Count);
            foreach (var col in Columns)
            {
                newCols.Add(col.CloneEmpty(0));
            }
            return new DataFrame(newCols);
        }

        /// <summary>
        /// Shrink memory usage by reallocating columns to their actual sizes. Polars API: shrink_to_fit()
        /// </summary>
        public DataFrame ShrinkToFit()
        {
            // For now, ShrinkToFit is a no-op since our columns are already single-chunk.
            // In the future, this could call Compact/TrimExcess on internal buffers.
            return this;
        }

        /// <summary>
        /// Apply a user-defined function to the DataFrame. Polars API: map()
        /// </summary>
        public DataFrame Map(Func<DataFrame, DataFrame> func)
        {
            return func(this);
        }
    }

    public interface ISeries : IDisposable
    {
        string Name { get; }
        void Rename(string name);
        Type DataType { get; }
        int Length { get; }
        Glacier.Polaris.Memory.ValidityMask ValidityMask { get; }
        object? Get(int i);
        ISeries CloneEmpty(int length);
        Glacier.Formats.Arrow.ArrowColumn ToArrowColumn();
        void CopyTo(ISeries target, int offset);
        void Take(ISeries target, ReadOnlySpan<int> indices);
        void Take(ISeries target, int srcIdx, int targetIdx);
        DataFrame ValueCounts(bool sort = false, bool parallel = true);
        ISeries IsFirst();
        double Entropy();
        int ApproxNUnique();
        ISeries MapElements(Func<object?, object?> mapping, Type returnType);
    }
}
