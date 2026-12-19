using System;
using System.Collections.Generic;
using System.Linq;
using System.Linq.Expressions;
using System.Threading.Tasks;
using Glacier.Polaris.Data;

namespace Glacier.Polaris
{
    public partial class ExecutionEngine
    {
        private async IAsyncEnumerable<DataFrame> ApplyPivot(IAsyncEnumerable<DataFrame> source, string[] index, string pivot, string values, string agg)
        {
            var results = new List<DataFrame>();
            await foreach (var df in source)
            {
                if (df.RowCount > 0) results.Add(df);
            }

            if (results.Count == 0) yield break;

            DataFrame fullDf = results.Count == 1 ? results[0] : DataFrame.Concat(results);
            yield return fullDf.Pivot(index, pivot, values, agg);
        }

        private async IAsyncEnumerable<DataFrame> ApplyUnpivot(IAsyncEnumerable<DataFrame> source, string[] idVars, string[] valueVars, string varName, string valName)
        {
            await foreach (var df in source)
            {
                yield return df.Melt(idVars, valueVars, varName, valName);
            }
        }

        private async IAsyncEnumerable<DataFrame> ApplyAgg(IAsyncEnumerable<DataFrame> source, string[] groupColumns, Expr[] aggExprs)
        {
            var chunks = new List<DataFrame>();
            await foreach (var df in source) chunks.Add(df);
            if (chunks.Count == 0) yield break;

            var fullDf = chunks.Count == 1 ? chunks[0] : DataFrame.Concat(chunks);
            var groupCols = groupColumns.Select(fullDf.GetColumn).ToArray();
            var groups = Compute.GroupByKernels.GroupBy(groupCols);
            var keyCols = BuildGroupKeyColumns(fullDf, groupColumns, groups);

            yield return EvaluateGroupAggregations(fullDf, keyCols, groups, aggExprs);
        }

        private async IAsyncEnumerable<DataFrame> ApplyDynamicAgg(IAsyncEnumerable<DataFrame> source, GroupByDynamicPlanNode dyn, Expr[] aggExprs)
        {
            var chunks = new List<DataFrame>();
            await foreach (var df in source) chunks.Add(df);
            if (chunks.Count == 0) yield break;

            var fullDf = chunks.Count == 1 ? chunks[0] : DataFrame.Concat(chunks);
            yield return EvaluateDynamicAggSync(fullDf, dyn, aggExprs);
        }

        private async IAsyncEnumerable<DataFrame> ApplyRollingAgg(IAsyncEnumerable<DataFrame> source, GroupByRollingPlanNode roll, Expr[] aggExprs)
        {
            var chunks = new List<DataFrame>();
            await foreach (var df in source) chunks.Add(df);
            if (chunks.Count == 0) yield break;

            var fullDf = chunks.Count == 1 ? chunks[0] : DataFrame.Concat(chunks);
            yield return EvaluateRollingAggSync(fullDf, roll, aggExprs);
        }

        private DataFrame EvaluateDynamicAggSync(DataFrame fullDf, GroupByDynamicPlanNode dyn, Expr[] aggExprs)
        {
            var idxCol = fullDf.GetColumn(dyn.IndexColumn);
            double parsedEvery = Duration.Parse(dyn.Every, idxCol.DataType);
            double parsedPeriod = string.IsNullOrEmpty(dyn.Period) ? parsedEvery : Duration.Parse(dyn.Period, idxCol.DataType);
            double parsedOffset = string.IsNullOrEmpty(dyn.Offset) ? 0 : Duration.Parse(dyn.Offset, idxCol.DataType);

            var (groups, windowKeys) = Compute.GroupByKernels.GenerateDynamicGroups(
                idxCol, parsedEvery, parsedPeriod, parsedOffset, dyn.Closed, dyn.StartBy);
            return EvaluateGroupAggregations(fullDf, new[] { windowKeys }, groups, aggExprs);
        }

        private DataFrame EvaluateRollingAggSync(DataFrame fullDf, GroupByRollingPlanNode roll, Expr[] aggExprs)
        {
            var idxCol = fullDf.GetColumn(roll.IndexColumn);
            double parsedPeriod = Duration.Parse(roll.Period, idxCol.DataType);
            double parsedOffset = string.IsNullOrEmpty(roll.Offset) ? -parsedPeriod : Duration.Parse(roll.Offset, idxCol.DataType);

            var groups = Compute.GroupByKernels.GenerateRollingGroups(idxCol, parsedPeriod, parsedOffset, roll.Closed);
            return EvaluateGroupAggregations(fullDf, new[] { idxCol }, groups, aggExprs);
        }

        internal static DataFrame EvaluateGroupAggregations(
            DataFrame fullDf,
            string[] groupColumns,
            List<List<int>> groups,
            Expr[] aggExprs)
        {
            var keyCols = BuildGroupKeyColumns(fullDf, groupColumns, groups);
            return new ExecutionEngine().EvaluateGroupAggregations(fullDf, keyCols, groups, aggExprs);
        }

        internal static DataFrame EvaluateGroupAggregationsStatic(
            DataFrame fullDf,
            ISeries[] groupKeyCols,
            List<List<int>> groups,
            Expr[] aggExprs)
        {
            return new ExecutionEngine().EvaluateGroupAggregations(fullDf, groupKeyCols, groups, aggExprs);
        }

        private static ISeries[] BuildGroupKeyColumns(DataFrame fullDf, string[] groupColumns, List<List<int>> groups)
        {
            var groupKeyCols = new ISeries[groupColumns.Length];
            int[] firstIndices = new int[groups.Count];
            for (int gi = 0; gi < groups.Count; gi++)
                firstIndices[gi] = groups[gi].Count > 0 ? groups[gi][0] : -1;

            for (int c = 0; c < groupColumns.Length; c++)
            {
                string gc = groupColumns[c];
                var grpSeries = fullDf.GetColumn(gc);
                var keyCol = Compute.UniqueKernels.CreateSeriesForTake(grpSeries, firstIndices, gc);
                grpSeries.Take(keyCol, firstIndices);
                groupKeyCols[c] = keyCol;
            }
            return groupKeyCols;
        }

        private DataFrame EvaluateGroupAggregations(
            DataFrame fullDf,
            ISeries[] groupKeyCols,
            List<List<int>> groups,
            Expr[] aggExprs)
        {
            var outputCols = new List<ISeries>(groupKeyCols.Length + aggExprs.Length);
            outputCols.AddRange(groupKeyCols);

            var disposables = new List<IDisposable>();
            try
            {
                var resultColumns = new List<ISeries>();
                foreach (var aggExpr in aggExprs)
                {
                    var body = aggExpr.Expression;
                    string? alias = null;
                    Expression innerBody = body;
                    if (body is MethodCallExpression mce && mce.Method.Name == "AliasOp")
                    {
                        alias = (string)((ConstantExpression)mce.Arguments[1]).Value!;
                        innerBody = mce.Arguments[0];
                    }

                    bool isSimple = innerBody is MethodCallExpression innerMce
                        && innerMce.Arguments.Count == 1
                        && innerMce.Arguments[0] is MethodCallExpression colMce
                        && colMce.Method.Name == "Col";

                    if (isSimple)
                    {
                        var aggMce = (MethodCallExpression)innerBody;
                        string aggType = aggMce.Method.Name.Replace("Op", "").ToLowerInvariant();
                        string colName = (string)((ConstantExpression)((MethodCallExpression)aggMce.Arguments[0]).Arguments[0]).Value!;

                        var series = fullDf.GetColumn(colName);
                        var result = Compute.GroupByKernels.Aggregate(series, groups, aggType);
                        var name = alias ?? $"{colName}_{aggType}";
                        result.Rename(name);
                        resultColumns.Add(result);
                    }
                    else
                    {
                        var colTracker = new ColumnTrackerVisitor();
                        colTracker.Visit(innerBody);
                        var usedCols = colTracker.Columns.ToArray();

                        string resultName = alias ?? "result";
                        ISeries? accumulated = null;
                        List<string?>? stringAccum = null;
                        int resultIdx = 0;
                        foreach (var group in groups)
                        {
                            var groupDisposables = new List<IDisposable>();
                            try
                            {
                                var subCols = new List<ISeries>(usedCols.Length);
                                foreach (var colName in usedCols)
                                {
                                    var sourceCol = fullDf.GetColumn(colName);
                                    int n = group.Count;
                                    var groupSpan = System.Runtime.InteropServices.CollectionsMarshal.AsSpan(group);
                                    ISeries subCol = Compute.UniqueKernels.CreateSeriesForTake(sourceCol, groupSpan, colName);
                                    if (n > 0) sourceCol.Take(subCol, groupSpan);
                                    subCols.Add(subCol);
                                }
                                using var subDf = new DataFrame(subCols);
                                var groupResult = EvaluateExpression(innerBody, subDf, groupDisposables);
                                bool isNullResult = groupResult.Length == 0 || groupResult.ValidityMask.IsNull(0);

                                if (accumulated == null && stringAccum == null)
                                {
                                    if (groupResult is Utf8StringSeries)
                                    {
                                        stringAccum = new List<string?>(groups.Count);
                                        for (int k = 0; k < groups.Count; k++) stringAccum.Add(null);
                                    }
                                    else
                                    {
                                        accumulated = groupResult.CloneEmpty(groups.Count);
                                        accumulated.Rename(resultName);
                                        resultColumns.Add(accumulated);
                                    }
                                }

                                if (stringAccum != null)
                                {
                                    stringAccum[resultIdx] = isNullResult ? null : groupResult.Get(0)?.ToString();
                                }
                                else if (accumulated != null)
                                {
                                    if (isNullResult)
                                        accumulated.ValidityMask.SetNull(resultIdx);
                                    else
                                        groupResult.Take(accumulated, 0, resultIdx);
                                }
                            }
                            finally
                            {
                                foreach (var d in groupDisposables) d.Dispose();
                            }
                            resultIdx++;
                        }

                        if (stringAccum != null)
                        {
                            resultColumns.Add(Utf8StringSeries.FromStrings(resultName, stringAccum.ToArray()));
                        }
                    }
                }

                outputCols.AddRange(resultColumns);
                return new DataFrame(outputCols);
            }
            finally
            {
                foreach (var d in disposables) d.Dispose();
            }
        }

        private static DataFrame SortDataFrame(DataFrame fullDf, string[] columnNames, bool[] descending)
        {
            if (fullDf.Columns.Count == 0 || fullDf.RowCount == 0)
                return fullDf.Clone();

            var indices = Compute.SortKernels.MultiColumnSort(fullDf, columnNames, descending);
            var sortedCols = new List<ISeries>(fullDf.Columns.Count);
            foreach (var col in fullDf.Columns)
            {
                var newCol = Compute.UniqueKernels.CreateSeriesForTake(col, indices);
                col.Take(newCol, indices);
                sortedCols.Add(newCol);
            }
            return new DataFrame(sortedCols);
        }

        private static DataFrame TopKDataFrame(DataFrame fullDf, string[] columnNames, bool[] descending, int k)
        {
            if (fullDf.Columns.Count == 0 || fullDf.RowCount == 0)
                return fullDf.Clone();

            var indices = Compute.SortKernels.TopK(fullDf, columnNames, descending, k);
            var sortedCols = new List<ISeries>(fullDf.Columns.Count);
            foreach (var col in fullDf.Columns)
            {
                var newCol = Compute.UniqueKernels.CreateSeriesForTake(col, indices);
                col.Take(newCol, indices);
                sortedCols.Add(newCol);
            }
            return new DataFrame(sortedCols);
        }

        private async IAsyncEnumerable<DataFrame> ApplyTopK(IAsyncEnumerable<DataFrame> source, string[] columnNames, bool[] descending, int k)
        {
            var chunks = new List<DataFrame>();
            await foreach (var df in source)
            {
                chunks.Add(df);
            }

            if (chunks.Count == 0) yield break;

            var fullDf = chunks.Count == 1 ? chunks[0] : DataFrame.Concat(chunks);
            yield return TopKDataFrame(fullDf, columnNames, descending, k);
        }

        private async IAsyncEnumerable<DataFrame> ApplySort(IAsyncEnumerable<DataFrame> source, string[] columnNames, bool[] descending)
        {
            await foreach (var df in Compute.ExternalMergeSort.SortAsync(source, columnNames, descending))
            {
                yield return df;
            }
        }

        private async IAsyncEnumerable<DataFrame> ApplyJoin(
            IAsyncEnumerable<DataFrame> leftSource,
            IAsyncEnumerable<DataFrame> rightSource,
            string[] leftOn,
            string[] rightOn,
            JoinType type)
        {
            var rightTask = Task.Run(async () =>
            {
                var rightResults = new List<DataFrame>();
                await foreach (var df in rightSource.ConfigureAwait(false)) rightResults.Add(df);
                if (rightResults.Count == 0) return (Df: new DataFrame(Array.Empty<ISeries>()), Owns: true);
                if (rightResults.Count == 1) return (Df: rightResults[0], Owns: false);
                return (Df: DataFrame.Concat(rightResults), Owns: true);
            });

            // For Outer/Semi/Anti/Cross joins, global key matching across both sides is required
            // so unmatched right rows are not duplicated across left chunks.
            if (type == JoinType.Outer || type == JoinType.Semi || type == JoinType.Anti || type == JoinType.Cross)
            {
                var leftChunks = new List<DataFrame>();
                (DataFrame Df, bool Owns) rightInfo = default;
                DataFrame? leftDf = null;
                bool ownsLeft = false;
                try
                {
                    await foreach (var df in leftSource.ConfigureAwait(false)) leftChunks.Add(df);
                    rightInfo = await rightTask.ConfigureAwait(false);
                    if (leftChunks.Count == 0)
                    {
                        if (type == JoinType.Outer && rightInfo.Df.Columns.Count > 0)
                        {
                            using var emptyLeft = new DataFrame(Array.Empty<ISeries>());
                            yield return emptyLeft.Join(rightInfo.Df, leftOn, rightOn, type);
                        }
                        yield break;
                    }
                    if (leftChunks.Count == 1)
                    {
                        leftDf = leftChunks[0];
                        ownsLeft = false;
                    }
                    else
                    {
                        leftDf = DataFrame.Concat(leftChunks);
                        ownsLeft = true;
                    }
                    yield return leftDf.Join(rightInfo.Df, leftOn, rightOn, type);
                }
                finally
                {
                    if (ownsLeft) leftDf?.Dispose();
                    if (rightInfo.Owns) rightInfo.Df?.Dispose();
                    else if (!rightTask.IsCompleted)
                    {
                        try
                        {
                            var ri = await rightTask.ConfigureAwait(false);
                            if (ri.Owns) ri.Df?.Dispose();
                        }
                        catch { /* observe background task fault during cleanup */ }
                    }
                    else if (rightTask.IsFaulted)
                    {
                        _ = rightTask.Exception;
                    }
                }
                yield break;
            }

            using var cts = new System.Threading.CancellationTokenSource();
            var channel = System.Threading.Channels.Channel.CreateBounded<DataFrame>(
                new System.Threading.Channels.BoundedChannelOptions(16)
                {
                    SingleWriter = true,
                    SingleReader = true,
                    FullMode = System.Threading.Channels.BoundedChannelFullMode.Wait
                });

            var leftTask = Task.Run(async () =>
            {
                Exception? leftEx = null;
                try
                {
                    await foreach (var df in leftSource.WithCancellation(cts.Token).ConfigureAwait(false))
                        await channel.Writer.WriteAsync(df, cts.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cts.IsCancellationRequested)
                {
                    // Consumer stopped early or rightTask faulted; exit cleanly without blocking.
                }
                catch (Exception ex)
                {
                    leftEx = ex;
                    throw;
                }
                finally
                {
                    channel.Writer.TryComplete(leftEx);
                }
            });

            (DataFrame Df, bool Owns) materializedRight = default;
            try
            {
                materializedRight = await rightTask.ConfigureAwait(false);

                await foreach (var leftDf in channel.Reader.ReadAllAsync().ConfigureAwait(false))
                {
                    yield return leftDf.Join(materializedRight.Df, leftOn, rightOn, type);
                }

                await leftTask.ConfigureAwait(false);
            }
            finally
            {
                cts.Cancel();
                channel.Writer.TryComplete();
                if (materializedRight.Owns) materializedRight.Df?.Dispose();
                try
                {
                    await leftTask.ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cts.IsCancellationRequested)
                {
                    // Expected on early break / rightTask fault cleanup.
                }
                catch { /* observe fault without masking primary exception */ }
            }
        }

        private async IAsyncEnumerable<DataFrame> ApplyDelay(IAsyncEnumerable<DataFrame> source, int ms)
        {
            await Task.Delay(ms);
            await foreach (var df in source)
            {
                yield return df;
            }
        }

        private static DataFrame LimitBatch(DataFrame df, int n)
        {
            if (n <= 0)
            {
                return new DataFrame(df.Columns.Select(col => col.CloneEmpty(0)).ToList());
            }
            if (df.RowCount <= n)
            {
                return df;
            }

            var slicedColumns = new List<ISeries>(df.Columns.Count);
            foreach (var col in df.Columns)
            {
                if (col is Int32Series i32)
                {
                    var newCol = new Int32Series(col.Name, n);
                    i32.Memory.Span.Slice(0, n).CopyTo(newCol.Memory.Span);
                    if (i32.ValidityMask.HasNulls)
                    {
                        for (int idx = 0; idx < n; idx++)
                            if (i32.ValidityMask.IsNull(idx)) newCol.ValidityMask.SetNull(idx);
                    }
                    slicedColumns.Add(newCol);
                }
                else if (col is Float64Series f64)
                {
                    var newCol = new Float64Series(col.Name, n);
                    f64.Memory.Span.Slice(0, n).CopyTo(newCol.Memory.Span);
                    if (f64.ValidityMask.HasNulls)
                    {
                        for (int idx = 0; idx < n; idx++)
                            if (f64.ValidityMask.IsNull(idx)) newCol.ValidityMask.SetNull(idx);
                    }
                    slicedColumns.Add(newCol);
                }
                else if (col is Utf8ViewSeries uv)
                {
                    var newCol = new Utf8ViewSeries(col.Name, n);
                    if (n > 0)
                    {
                        newCol.AttachSourceBuffers(uv.DataBuffers.ToArray(), out _);
                        uv.Views.Slice(0, n).CopyTo(newCol.ViewsMemory.Span);
                        if (uv.ValidityMask.HasNulls)
                        {
                            for (int idx = 0; idx < n; idx++)
                                if (uv.ValidityMask.IsNull(idx)) newCol.ValidityMask.SetNull(idx);
                        }
                    }
                    slicedColumns.Add(newCol);
                }
                else if (col is Utf8StringSeries utf8)
                {
                    int byteLen = utf8.Offsets.Span[n];
                    var newCol = new Utf8StringSeries(col.Name, n, byteLen);
                    utf8.DataBytes.Span.Slice(0, byteLen).CopyTo(newCol.DataBytes.Span);
                    utf8.Offsets.Span.Slice(0, n + 1).CopyTo(newCol.Offsets.Span);
                    if (utf8.ValidityMask.HasNulls)
                    {
                        for (int idx = 0; idx < n; idx++)
                            if (utf8.ValidityMask.IsNull(idx)) newCol.ValidityMask.SetNull(idx);
                    }
                    slicedColumns.Add(newCol);
                }
                else
                {
                    var indices = Enumerable.Range(0, n).ToArray();
                    var newCol = Compute.UniqueKernels.CreateSeriesForTake(col, indices);
                    col.Take(newCol, indices);
                    slicedColumns.Add(newCol);
                }
            }
            return new DataFrame(slicedColumns);
        }

        private async IAsyncEnumerable<DataFrame> ApplyLimit(IAsyncEnumerable<DataFrame> source, int n)
        {
            if (n <= 0)
            {
                await foreach (var df in source)
                {
                    yield return LimitBatch(df, 0);
                    yield break;
                }
                yield break;
            }

            int count = 0;
            await foreach (var df in source)
            {
                if (count >= n) break;
                if (count + df.RowCount > n)
                {
                    int take = n - count;
                    yield return LimitBatch(df, take);
                    count = n;
                    break;
                }
                else
                {
                    yield return df;
                    count += df.RowCount;
                }
            }
        }

        private async IAsyncEnumerable<DataFrame> ToAsyncEnumerable(DataFrame df)
        {
            yield return df;
        }

        private static DataFrame ExplodeBatch(DataFrame df, string columnName)
        {
            var col = df.GetColumn(columnName);
            if (col is not ListSeries listCol) return df;

            var offsets = listCol.Offsets.Memory.Span;
            int totalNewRows = listCol.Values.Length;
            if (totalNewRows == 0) return df.Clear();

            int[] expansionIndices = new int[totalNewRows];
            int currentIdx = 0;
            for (int i = 0; i < listCol.Length; i++)
            {
                int count = offsets[i + 1] - offsets[i];
                for (int j = 0; j < count; j++)
                    expansionIndices[currentIdx++] = i;
            }

            var newColumns = new List<ISeries>(df.Columns.Count);
            foreach (var c in df.Columns)
            {
                if (c.Name == columnName)
                {
                    var explodedValues = listCol.Values.CloneWithName(columnName);
                    newColumns.Add(explodedValues);
                }
                else
                {
                    newColumns.Add(df.MaterializeColumn(c, expansionIndices, hasNulls: true));
                }
            }
            return new DataFrame(newColumns);
        }

        private async IAsyncEnumerable<DataFrame> ApplyExplode(IAsyncEnumerable<DataFrame> source, string columnName)
        {
            await foreach (var df in source)
            {
                var col = df.GetColumn(columnName);
                if (col is ListSeries listCol && listCol.Values.Length == 0)
                {
                    continue;
                }
                yield return ExplodeBatch(df, columnName);
            }
        }

        private static DataFrame UnnestBatch(DataFrame df, string[] columnNames)
        {
            var columnNamesSet = new HashSet<string>(columnNames);
            var newCols = new List<ISeries>();
            foreach (var c in df.Columns)
            {
                if (columnNamesSet.Contains(c.Name) && c is StructSeries structCol)
                {
                    newCols.AddRange(structCol.Fields);
                }
                else
                {
                    newCols.Add(c);
                }
            }
            return new DataFrame(newCols);
        }

        private async IAsyncEnumerable<DataFrame> ApplyUnnest(IAsyncEnumerable<DataFrame> source, string[] columnNames)
        {
            await foreach (var df in source)
            {
                yield return UnnestBatch(df, columnNames);
            }
        }

        private async IAsyncEnumerable<DataFrame> ApplyScanSql(System.Data.IDbConnection connection, string sql)
        {
            if (connection.State != System.Data.ConnectionState.Open) connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            using var reader = command.ExecuteReader();

            var df = DataFrame.FromSqlReader(reader);
            if (df.RowCount > 0) yield return df;
        }

        private async IAsyncEnumerable<DataFrame> ApplyTranspose(IAsyncEnumerable<DataFrame> source, bool include_header, string header_name, string[]? column_names)
        {
            var df = await CollectAll(source);
            yield return df.Transpose(include_header, header_name, column_names);
        }

        private async IAsyncEnumerable<DataFrame> ApplyUnique(IAsyncEnumerable<DataFrame> source, string[]? subset = null, bool maintainOrder = true)
        {
            var df = await CollectAll(source);
            yield return df.Unique(subset, maintainOrder);
        }

        private async IAsyncEnumerable<DataFrame> ApplySlice(IAsyncEnumerable<DataFrame> source, int offset, int length)
        {
            var df = await CollectAll(source);
            yield return df.Slice(offset, length);
        }

        private async IAsyncEnumerable<DataFrame> ApplyTail(IAsyncEnumerable<DataFrame> source, int n)
        {
            var df = await CollectAll(source);
            yield return df.Tail(n);
        }

        private async IAsyncEnumerable<DataFrame> ApplyDropNulls(IAsyncEnumerable<DataFrame> source, string[]? subset, bool anyNull)
        {
            var df = await CollectAll(source);
            yield return df.DropNulls(subset, anyNull);
        }

        private async IAsyncEnumerable<DataFrame> ApplyFillNan(IAsyncEnumerable<DataFrame> source, double value)
        {
            var df = await CollectAll(source);
            yield return df.FillNan(value);
        }

        private async IAsyncEnumerable<DataFrame> ApplyWithRowIndex(IAsyncEnumerable<DataFrame> source, string name)
        {
            var df = await CollectAll(source);
            yield return df.WithRowIndex(name);
        }

        private async IAsyncEnumerable<DataFrame> ApplyRename(IAsyncEnumerable<DataFrame> source, Dictionary<string, string> mapping)
        {
            var df = await CollectAll(source);
            yield return df.Rename(mapping);
        }

        private async IAsyncEnumerable<DataFrame> ApplyNullCount(IAsyncEnumerable<DataFrame> source)
        {
            var df = await CollectAll(source);
            yield return df.NullCount();
        }

        private async IAsyncEnumerable<DataFrame> ApplySinkCsv(IAsyncEnumerable<DataFrame> source, string filePath)
        {
            await IO.CsvWriter.WriteStreamAsync(source, filePath).ConfigureAwait(false);
            yield break;
        }

        private async IAsyncEnumerable<DataFrame> ApplySinkParquet(IAsyncEnumerable<DataFrame> source, string filePath)
        {
            await IO.ParquetWriter.WriteStreamAsync(source, filePath).ConfigureAwait(false);
            yield break;
        }

        private static DataFrame ShiftColumnsBatch(DataFrame df, int n)
        {
            var newCols = new List<ISeries>(df.Columns.Count);
            foreach (var col in df.Columns)
            {
                var shifted = Compute.ArrayKernels.Shift(col, n);
                shifted.Rename(col.Name);
                newCols.Add(shifted);
            }
            return new DataFrame(newCols);
        }

        private async IAsyncEnumerable<DataFrame> ApplyShiftColumns(IAsyncEnumerable<DataFrame> source, int n)
        {
            await foreach (var df in source)
            {
                yield return ShiftColumnsBatch(df, n);
            }
        }

        private async Task<DataFrame> CollectAll(IAsyncEnumerable<DataFrame> source)
        {
            var results = new List<DataFrame>();
            await foreach (var df in source) results.Add(df);
            return DataFrame.Concat(results.ToArray());
        }

        private Memory<bool> CreateIsNullMask(ISeries series)
        {
            var mask = new bool[series.Length];
            for (int i = 0; i < series.Length; i++) mask[i] = series.ValidityMask.IsNull(i);
            return mask;
        }

        private static void PropagateListNulls(ListSeries list, ISeries result)
        {
            for (int i = 0; i < list.Length; i++)
            {
                if (list.ValidityMask.IsNull(i))
                    result.ValidityMask.SetNull(i);
            }
        }

        private async IAsyncEnumerable<DataFrame> ApplySinkIpc(IAsyncEnumerable<DataFrame> source, string filePath)
        {
            await IO.IpcWriter.WriteStreamAsync(source, filePath).ConfigureAwait(false);
            yield break;
        }

        private async IAsyncEnumerable<DataFrame> ApplyAggGroups(IAsyncEnumerable<DataFrame> source, string[] columns)
        {
            var df = await CollectAll(source);
            var gb = new GroupByBuilder(df, columns);
            yield return gb.AggGroups();
        }

        private async IAsyncEnumerable<DataFrame> ApplyClear(IAsyncEnumerable<DataFrame> source)
        {
            await foreach (var df in source)
            {
                yield return df.Clear();
            }
        }

        private async IAsyncEnumerable<DataFrame> ApplyShrinkToFit(IAsyncEnumerable<DataFrame> source)
        {
            await foreach (var df in source)
            {
                df.ShrinkToFit();
                yield return df;
            }
        }

        private async IAsyncEnumerable<DataFrame> ApplyRechunk(IAsyncEnumerable<DataFrame> source)
        {
            await foreach (var df in source)
            {
                yield return df;
            }
        }

        private async IAsyncEnumerable<DataFrame> ApplyMap(IAsyncEnumerable<DataFrame> source, Func<DataFrame, DataFrame> func)
        {
            await foreach (var df in source)
            {
                yield return func(df);
            }
        }
    }
}
