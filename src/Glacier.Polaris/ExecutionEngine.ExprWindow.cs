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
        private ISeries? EvaluateWindowAndAggOp(MethodCallExpression mce, DataFrame df, List<IDisposable> disposables)
        {
                if (mce.Method.Name == "Col")
                {
                    string colName = (string)((ConstantExpression)mce.Arguments[0]).Value!;
                    return df.GetColumn(colName);
                }
                else if (mce.Method.Name == "LitOp")
                {
                    var arg = mce.Arguments[0];
                    if (arg is UnaryExpression ue && ue.NodeType == ExpressionType.Convert) arg = ue.Operand;
                    var val = ((ConstantExpression)arg).Value;
                    return CreateLiteralSeries(val, df.RowCount);
                }
                // ── Binary ops (Bin namespace) ────────────────────────────────
                else if (mce.Method.Name == "Bin_LengthsOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    if (series is Data.BinarySeries bin)
                    {
                        var result = Compute.BinaryKernels.Lengths(bin);
                        disposables.Add(result);
                        return result;
                    }
                    throw new NotSupportedException("Bin.Lengths requires BinarySeries.");
                }
                else if (mce.Method.Name == "Bin_ContainsOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    byte[] pattern = (byte[])((ConstantExpression)mce.Arguments[1]).Value!;
                    if (series is Data.BinarySeries bin)
                    {
                        var result = Compute.BinaryKernels.Contains(bin, pattern);
                        disposables.Add(result);
                        return result;
                    }
                    throw new NotSupportedException("Bin.Contains requires BinarySeries.");
                }
                else if (mce.Method.Name == "Bin_StartsWithOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    byte[] prefix = (byte[])((ConstantExpression)mce.Arguments[1]).Value!;
                    if (series is Data.BinarySeries bin)
                    {
                        var result = Compute.BinaryKernels.StartsWith(bin, prefix);
                        disposables.Add(result);
                        return result;
                    }
                    throw new NotSupportedException("Bin.StartsWith requires BinarySeries.");
                }
                else if (mce.Method.Name == "Bin_EndsWithOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    byte[] suffix = (byte[])((ConstantExpression)mce.Arguments[1]).Value!;
                    if (series is Data.BinarySeries bin)
                    {
                        var result = Compute.BinaryKernels.EndsWith(bin, suffix);
                        disposables.Add(result);
                        return result;
                    }
                    throw new NotSupportedException("Bin.EndsWith requires BinarySeries.");
                }
                else if (mce.Method.Name == "Bin_EncodeOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    string encoding = (string)((ConstantExpression)mce.Arguments[1]).Value!;
                    // Encode: text→binary (utf-8) or binary→string (hex/base64)
                    bool isUtf8Encoding = encoding.Equals("utf-8", StringComparison.OrdinalIgnoreCase) || encoding.Equals("utf8", StringComparison.OrdinalIgnoreCase);
                    if (isUtf8Encoding)
                    {
                        // Utf8String / Utf8View → Binary (EncodeUtf8)
                        if (series is Data.Utf8ViewSeries uvEnc)
                        {
                            using var tmp = uvEnc.ToUtf8StringSeries();
                            var result = Compute.BinaryKernels.EncodeUtf8(tmp);
                            disposables.Add(result);
                            return result;
                        }
                        if (series is Data.Utf8StringSeries utf8)
                        {
                            var result = Compute.BinaryKernels.EncodeUtf8(utf8);
                            disposables.Add(result);
                            return result;
                        }
                        throw new NotSupportedException("Bin.Encode('utf-8') requires Utf8StringSeries or Utf8ViewSeries.");
                    }
                    else
                    {
                        // Binary → string (hex/base64)
                        if (series is Data.BinarySeries bin)
                        {
                            var result = Compute.BinaryKernels.Encode(bin, encoding);
                            disposables.Add(result);
                            return result;
                        }
                        throw new NotSupportedException("Bin.Encode requires BinarySeries for non-utf8 encodings.");
                    }
                }
                else if (mce.Method.Name == "Bin_DecodeOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    string encoding = (string)((ConstantExpression)mce.Arguments[1]).Value!;
                    // Decode: binary→text (utf-8 or hex/base64) or string→binary (hex/base64 round-trip)
                    bool isUtf8Encoding = encoding.Equals("utf-8", StringComparison.OrdinalIgnoreCase) || encoding.Equals("utf8", StringComparison.OrdinalIgnoreCase);
                    if (isUtf8Encoding)
                    {
                        // Binary → Utf8String (DecodeUtf8)
                        if (series is Data.BinarySeries bin)
                        {
                            var result = Compute.BinaryKernels.DecodeUtf8(bin);
                            disposables.Add(result);
                            return result;
                        }
                        throw new NotSupportedException("Bin.Decode('utf-8') requires BinarySeries.");
                    }
                    else
                    {
                        if (series is Data.Utf8ViewSeries uvDec)
                        {
                            using var tmp = uvDec.ToUtf8StringSeries();
                            var result = Compute.BinaryKernels.Decode(tmp, encoding);
                            disposables.Add(result);
                            return result;
                        }
                        if (series is Data.Utf8StringSeries utf8)
                        {
                            // hex/base64 string → binary (round-trip decode)
                            var result = Compute.BinaryKernels.Decode(utf8, encoding);
                            disposables.Add(result);
                            return result;
                        }
                        throw new NotSupportedException($"Bin.Decode('{encoding}') requires Utf8StringSeries or Utf8ViewSeries.");
                    }
                }




                // ── Temporal ops: Hour, Minute, Second, Nanosecond on TimeSeries ──
                else if (mce.Method.Name == "HourOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    if (series is Data.TimeSeries ts)
                    {
                        var result = new Data.Int32Series(series.Name + "_hour", series.Length);
                        for (int i = 0; i < ts.Length; i++)
                        {
                            if (ts.ValidityMask.IsNull(i)) result.ValidityMask.SetNull(i);
                            else result.Memory.Span[i] = ts.GetHour(i);
                        }
                        disposables.Add(result);
                        return result;
                    }
                    // Fallback to TemporalKernels for DatetimeSeries
                    var res = Compute.TemporalKernels.ExtractHour(series);
                    disposables.Add(res);
                    return res;
                }
                else if (mce.Method.Name == "MinuteOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    if (series is Data.TimeSeries ts)
                    {
                        var result = new Data.Int32Series(series.Name + "_minute", series.Length);
                        for (int i = 0; i < ts.Length; i++)
                        {
                            if (ts.ValidityMask.IsNull(i)) result.ValidityMask.SetNull(i);
                            else result.Memory.Span[i] = ts.GetMinute(i);
                        }
                        disposables.Add(result);
                        return result;
                    }
                    var res2 = Compute.TemporalKernels.ExtractMinute(series);
                    disposables.Add(res2);
                    return res2;
                }
                else if (mce.Method.Name == "SecondOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    if (series is Data.TimeSeries ts)
                    {
                        var result = new Data.Int32Series(series.Name + "_second", series.Length);
                        for (int i = 0; i < ts.Length; i++)
                        {
                            if (ts.ValidityMask.IsNull(i)) result.ValidityMask.SetNull(i);
                            else result.Memory.Span[i] = ts.GetSecond(i);
                        }
                        disposables.Add(result);
                        return result;
                    }
                    var res3 = Compute.TemporalKernels.ExtractSecond(series);
                    disposables.Add(res3);
                    return res3;
                }
                else if (mce.Method.Name == "NanosecondOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var res = Compute.TemporalKernels.ExtractNanosecond(series);
                    disposables.Add(res);
                    return res;
                }

                else if (mce.Method.Name == "RollingMeanOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    int window = (int)((ConstantExpression)mce.Arguments[1]).Value!;
                    var result = Compute.WindowKernels.RollingMean(series, window);
                    result.Rename(series.Name + "_rolling_mean");
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "RollingSumOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    int window = (int)((ConstantExpression)mce.Arguments[1]).Value!;
                    var result = Compute.WindowKernels.RollingSum(series, window);
                    result.Rename(series.Name + "_rolling_sum");
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "RollingStdOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    int window = (int)((ConstantExpression)mce.Arguments[1]).Value!;
                    var result = Compute.WindowKernels.RollingStd(series, window);
                    result.Rename(series.Name + "_rolling_std");
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "RollingMinOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    int window = (int)((ConstantExpression)mce.Arguments[1]).Value!;
                    var result = Compute.WindowKernels.RollingMin(series, window);
                    result.Rename(series.Name + "_rolling_min");
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "RollingMaxOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    int window = (int)((ConstantExpression)mce.Arguments[1]).Value!;
                    var result = Compute.WindowKernels.RollingMax(series, window);
                    result.Rename(series.Name + "_rolling_max");
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "ExpandingSumOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var result = Compute.WindowKernels.ExpandingSum(series);
                    result.Rename(series.Name + "_expanding_sum");
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "ExpandingMeanOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var result = Compute.WindowKernels.ExpandingMean(series);
                    result.Rename(series.Name + "_expanding_mean");
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "ExpandingMinOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var result = Compute.WindowKernels.ExpandingMin(series);
                    result.Rename(series.Name + "_expanding_min");
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "ExpandingMaxOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var result = Compute.WindowKernels.ExpandingMax(series);
                    result.Rename(series.Name + "_expanding_max");
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "ExpandingStdOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var result = Compute.WindowKernels.ExpandingStd(series);
                    result.Rename(series.Name + "_expanding_std");
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "EWMMeanOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    double alpha = (double)((ConstantExpression)mce.Arguments[1]).Value!;
                    var result = Compute.WindowKernels.EWMMean(series, alpha);
                    result.Rename(series.Name + "_ewm_mean");
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "SumOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var result = series.Sum();
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "MeanOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var result = series.Mean();
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "MinOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var result = series.Min();
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "MaxOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var result = series.Max();
                    disposables.Add(result);
                    return result;
                }

                else if (mce.Method.Name == "StdOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var result = series.Std();
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "VarOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var result = series.Var();
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "FillNullLiteralOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    // Argument may be a UnaryExpression(Convert) wrapping a ConstantExpression for value types
                    var arg1 = mce.Arguments[1];
                    if (arg1 is UnaryExpression ueArg && ueArg.NodeType == ExpressionType.Convert)
                        arg1 = ueArg.Operand;
                    object val = ((ConstantExpression)arg1).Value!;
                    var result = series.FillNull(val);
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "FillNullOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    FillStrategy strategy = (FillStrategy)((ConstantExpression)mce.Arguments[1]).Value!;
                    var result = series.FillNull(strategy);
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "LengthOp")
                {

                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var lengthSeries = new Int32Series("length", 1) { [0] = series.Length };
                    disposables.Add(lengthSeries);
                    return lengthSeries;
                }
                else if (mce.Method.Name == "StartsWithOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    string pattern = (string)((ConstantExpression)mce.Arguments[1]).Value!;
                    var result = series.StartsWith(pattern);
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "EndsWithOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    string pattern = (string)((ConstantExpression)mce.Arguments[1]).Value!;
                    var result = series.EndsWith(pattern);
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "FillNullExprOp")
                {
                    ISeries left = EvaluateExpression(mce.Arguments[0], df, disposables);
                    ISeries fallback = EvaluateExpression(mce.Arguments[1], df, disposables);
                    var result = EvaluateCoalesceTwo(left, fallback);
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "ContainsOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var arg1 = mce.Arguments[1];
                    if (arg1 is UnaryExpression ue && ue.NodeType == ExpressionType.Convert) arg1 = ue.Operand;
                    object value = ((ConstantExpression)arg1).Value!;
                    ISeries result;
                    if (series is Data.ListSeries list)
                    {
                        result = Compute.ListKernels.Contains(list, value);
                    }
                    else if (series is Data.Utf8ViewSeries uvContains && value is string uvPattern)
                    {
                        result = Compute.StringViewKernels.ContainsSeries(uvContains, System.Text.Encoding.UTF8.GetBytes(uvPattern));
                    }
                    else if (series is Data.Utf8StringSeries utf8 && value is string pattern)
                    {
                        using var intRes = new Data.Int32Series(utf8.Name + "_contains", utf8.Length);
                        intRes.Memory.Span.Clear();
                        Compute.StringKernels.Contains(utf8.DataBytes.Span, utf8.Offsets.Span, pattern, intRes.Memory.Span);
                        var boolRes = new Data.BooleanSeries(utf8.Name + "_contains", utf8.Length);
                        for (int i = 0; i < utf8.Length; i++)
                        {
                            if (utf8.ValidityMask.IsNull(i)) boolRes.ValidityMask.SetNull(i);
                            else boolRes.Memory.Span[i] = intRes.Memory.Span[i] != 0;
                        }
                        result = boolRes;
                    }
                    else if (series is Data.BinarySeries bin && value is byte[] bytes)
                    {
                        result = Compute.BinaryKernels.Contains(bin, bytes);
                    }
                    else
                    {
                        var boolRes = new Data.BooleanSeries(series.Name + "_contains", series.Length);
                        for (int i = 0; i < series.Length; i++)
                        {
                            if (series.ValidityMask.IsNull(i)) boolRes.ValidityMask.SetNull(i);
                            else boolRes.Memory.Span[i] = Equals(series.Get(i), value);
                        }
                        result = boolRes;
                    }
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "JoinStringOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    string separator = (string)((ConstantExpression)mce.Arguments[1]).Value!;
                    ISeries result;
                    if (series is Data.ListSeries list)
                    {
                        result = Compute.ListKernels.Join(list, separator);
                    }
                    else if (series is Data.Utf8ViewSeries uvJoin)
                    {
                        var parts = new List<string>(uvJoin.Length);
                        for (int i = 0; i < uvJoin.Length; i++)
                        {
                            if (!uvJoin.ValidityMask.IsNull(i))
                                parts.Add(uvJoin.GetString(i)!);
                        }
                        result = Data.Utf8ViewSeries.FromStrings(uvJoin.Name + "_join", new string?[] { string.Join(separator, parts) });
                    }
                    else if (series is Data.Utf8StringSeries utf8)
                    {
                        var parts = new List<string>(utf8.Length);
                        for (int i = 0; i < utf8.Length; i++)
                        {
                            if (!utf8.ValidityMask.IsNull(i))
                                parts.Add(utf8.GetString(i)!);
                        }
                        result = Data.Utf8StringSeries.FromStrings(utf8.Name + "_join", new string?[] { string.Join(separator, parts) });
                    }
                    else
                    {
                        throw new NotSupportedException($"Join requires ListSeries, Utf8StringSeries, or Utf8ViewSeries, got {series.GetType().Name}.");
                    }
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "ValueCountsOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    bool sort = (bool)((ConstantExpression)mce.Arguments[1]).Value!;
                    bool parallel = (bool)((ConstantExpression)mce.Arguments[2]).Value!;
                    var vcDf = Compute.UniqueKernels.ValueCounts(series, sort, parallel);
                    var result = new Data.StructSeries(series.Name + "_value_counts", vcDf.Columns.ToArray());
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "IsFirstOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var result = Compute.UniqueKernels.IsFirst(series);
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "EntropyOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    double entropy = Compute.AggregationKernels.Entropy(series);
                    var result = new Data.Float64Series(series.Name + "_entropy", 1) { [0] = entropy };
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "ApproxNUniqueOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    int nunique = Compute.UniqueKernels.ApproxNUnique(series);
                    var result = new Data.Int32Series(series.Name + "_approx_n_unique", 1) { [0] = nunique };
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "HashOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var result = Compute.HashKernels.Hash(series);
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "MapElementsOp")
                {
                    ISeries series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var mapping = (Func<object?, object?>)((ConstantExpression)mce.Arguments[1]).Value!;
                    var returnType = (Type)((ConstantExpression)mce.Arguments[2]).Value!;
                    var result = Compute.ComputeKernels.MapElements(series, mapping, returnType);
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "OverOp")
                {
                    var innerExpr = mce.Arguments[0];
                    var groupCols = (string[])((ConstantExpression)mce.Arguments[1]).Value!;

                    if (innerExpr is MethodCallExpression innerMce)
                    {
                        string aggType = innerMce.Method.Name.Replace("Op", "").ToLowerInvariant(); // sum, mean, count
                        var targetColExpr = innerMce.Arguments[0];
                        var targetSeries = EvaluateExpression(targetColExpr, df, disposables);

                        var gCols = groupCols.Select(c => df.GetColumn(c)).ToArray();
                        var groups = Compute.GroupByKernels.GroupBy(gCols);

                        using var aggregated = Compute.GroupByKernels.Aggregate(targetSeries, groups, aggType);
                        var broadcasted = Compute.WindowKernels.BroadcastOver(aggregated, groups, df.RowCount);

                        disposables.Add(broadcasted);
                        return broadcasted;
                    }
                    throw new NotSupportedException("Over requires an aggregation expression.");
                }
            return null;
        }

        internal static ISeries EvaluateCoalesceTwo(ISeries left, ISeries fallback)
        {
            int len = left.Length;
            if (fallback.Length != 1 && fallback.Length != len)
                throw new ArgumentException($"FillNull expression length {fallback.Length} does not match target length {len}.");

            bool broadcastFallback = fallback.Length == 1 && len > 1;

            if (fallback is Data.NullSeries)
            {
                return left.Clone();
            }

            if (left is Data.NullSeries)
            {
                if (fallback.Length == len)
                {
                    var cloned = fallback.Clone();
                    cloned.Rename(left.Name);
                    return cloned;
                }
                if (len == 0)
                {
                    var empty = fallback.CloneEmpty(0);
                    empty.Rename(left.Name);
                    return empty;
                }
                if (fallback.Length == 1 && !fallback.ValidityMask.IsValid(0))
                {
                    return new Data.NullSeries(left.Name, len);
                }
                if (fallback is Data.Utf8ViewSeries fbView)
                {
                    var uvDst = new Data.Utf8ViewSeries(left.Name, len);
                    try
                    {
                        if (!fbView.Views[0].IsInline)
                            uvDst.AttachSourceBuffers(fbView.DataBuffers.ToArray(), out _);
                        uvDst.ViewsMemory.Span.Fill(fbView.Views[0]);
                        return uvDst;
                    }
                    catch
                    {
                        uvDst.Dispose();
                        throw;
                    }
                }
                int[] zeroIndices = new int[len];
                var broadcastResult = Compute.UniqueKernels.CreateSeriesForTake(fallback, zeroIndices, left.Name);
                try
                {
                    fallback.Take(broadcastResult, zeroIndices);
                    return broadcastResult;
                }
                catch
                {
                    broadcastResult.Dispose();
                    throw;
                }
            }

            if (left is Data.Utf8ViewSeries leftView)
            {
                if (fallback is not (Data.Utf8ViewSeries or Data.Utf8StringSeries))
                    throw new NotSupportedException($"FillNull(Expr) cannot coerce {fallback.DataType.Name} into Utf8View.");

                Data.Utf8ViewSeries? ownedFbView = fallback as Data.Utf8ViewSeries;
                Data.Utf8ViewSeries? tempFbView = null;
                if (ownedFbView == null)
                {
                    tempFbView = Data.Utf8ViewSeries.FromUtf8Series((Data.Utf8StringSeries)fallback);
                    ownedFbView = tempFbView;
                }

                var viewResult = new Data.Utf8ViewSeries(leftView.Name, len);
                try
                {
                    viewResult.AttachSourceBuffers(leftView.DataBuffers.ToArray(), out var leftRemap);
                    viewResult.AttachSourceBuffers(ownedFbView.DataBuffers.ToArray(), out var fbRemap);
                    var dstViews = viewResult.ViewsMemory.Span;
                    var lViews = leftView.Views;
                    var fViews = ownedFbView.Views;

                    for (int i = 0; i < len; i++)
                    {
                        if (leftView.ValidityMask.IsValid(i))
                        {
                            dstViews[i] = Data.Utf8ViewSeries.RemapView(in lViews[i], leftRemap);
                            viewResult.ValidityMask.SetValid(i);
                        }
                        else
                        {
                            int fi = broadcastFallback ? 0 : i;
                            if (ownedFbView.ValidityMask.IsNull(fi))
                            {
                                viewResult.ValidityMask.SetNull(i);
                                dstViews[i] = default;
                            }
                            else
                            {
                                dstViews[i] = Data.Utf8ViewSeries.RemapView(in fViews[fi], fbRemap);
                                viewResult.ValidityMask.SetValid(i);
                            }
                        }
                    }
                    return viewResult;
                }
                catch
                {
                    viewResult.Dispose();
                    throw;
                }
                finally
                {
                    tempFbView?.Dispose();
                }
            }

            if (left is Data.Utf8StringSeries leftStr)
            {
                if (fallback is Data.Utf8ViewSeries fbViewForStr)
                {
                    using var fbAsUtf8 = fbViewForStr.ToUtf8StringSeries();
                    return EvaluateCoalesceTwo(leftStr, fbAsUtf8);
                }
                if (fallback is not Data.Utf8StringSeries fbStr)
                    throw new NotSupportedException($"FillNull(Expr) cannot coerce {fallback.DataType.Name} into Utf8String.");

                int totalBytes = 0;
                for (int i = 0; i < len; i++)
                {
                    if (leftStr.ValidityMask.IsValid(i))
                        totalBytes = checked(totalBytes + leftStr.GetStringSpan(i).Length);
                    else
                    {
                        int fi = broadcastFallback ? 0 : i;
                        if (fbStr.ValidityMask.IsValid(fi))
                            totalBytes = checked(totalBytes + fbStr.GetStringSpan(fi).Length);
                    }
                }

                var strResult = new Data.Utf8StringSeries(leftStr.Name, len, totalBytes);
                try
                {
                    var dstData = strResult.DataBytes.Span;
                    var dstOffsets = strResult.Offsets.Span;
                    int offset = 0;
                    for (int i = 0; i < len; i++)
                    {
                        dstOffsets[i] = offset;
                        if (leftStr.ValidityMask.IsValid(i))
                        {
                            var src = leftStr.GetStringSpan(i);
                            src.CopyTo(dstData.Slice(offset));
                            offset += src.Length;
                            strResult.ValidityMask.SetValid(i);
                        }
                        else
                        {
                            int fi = broadcastFallback ? 0 : i;
                            if (fbStr.ValidityMask.IsNull(fi))
                            {
                                strResult.ValidityMask.SetNull(i);
                            }
                            else
                            {
                                var src = fbStr.GetStringSpan(fi);
                                src.CopyTo(dstData.Slice(offset));
                                offset += src.Length;
                                strResult.ValidityMask.SetValid(i);
                            }
                        }
                    }
                    dstOffsets[len] = offset;
                    return strResult;
                }
                catch
                {
                    strResult.Dispose();
                    throw;
                }
            }

            if (left is Data.BinarySeries leftBin)
            {
                if (fallback is not Data.BinarySeries fbBin)
                    throw new NotSupportedException($"FillNull(Expr) cannot coerce {fallback.DataType.Name} into Binary.");

                int totalBytes = 0;
                for (int i = 0; i < len; i++)
                {
                    if (leftBin.ValidityMask.IsValid(i))
                        totalBytes = checked(totalBytes + leftBin.GetSpan(i).Length);
                    else
                    {
                        int fi = broadcastFallback ? 0 : i;
                        if (fbBin.ValidityMask.IsValid(fi))
                            totalBytes = checked(totalBytes + fbBin.GetSpan(fi).Length);
                    }
                }

                var binResult = new Data.BinarySeries(leftBin.Name, len, totalBytes);
                try
                {
                    var dstData = binResult.DataBytes.Span;
                    var dstOffsets = binResult.Offsets.Span;
                    int offset = 0;
                    for (int i = 0; i < len; i++)
                    {
                        dstOffsets[i] = offset;
                        if (leftBin.ValidityMask.IsValid(i))
                        {
                            var src = leftBin.GetSpan(i);
                            src.CopyTo(dstData.Slice(offset));
                            offset += src.Length;
                            binResult.ValidityMask.SetValid(i);
                        }
                        else
                        {
                            int fi = broadcastFallback ? 0 : i;
                            if (fbBin.ValidityMask.IsNull(fi))
                            {
                                binResult.ValidityMask.SetNull(i);
                            }
                            else
                            {
                                var src = fbBin.GetSpan(fi);
                                src.CopyTo(dstData.Slice(offset));
                                offset += src.Length;
                                binResult.ValidityMask.SetValid(i);
                            }
                        }
                    }
                    dstOffsets[len] = offset;
                    return binResult;
                }
                catch
                {
                    binResult.Dispose();
                    throw;
                }
            }

            var result = left.CloneEmpty(len);
            try
            {
                for (int i = 0; i < len; i++)
                {
                    if (left.ValidityMask.IsValid(i))
                    {
                        left.Take(result, i, i);
                    }
                    else
                    {
                        int fi = broadcastFallback ? 0 : i;
                        if (fallback.ValidityMask.IsNull(fi))
                        {
                            result.ValidityMask.SetNull(i);
                        }
                        else if (fallback.GetType() == result.GetType())
                        {
                            fallback.Take(result, fi, i);
                        }
                        else if (result is Data.Float64Series f64Res)
                        {
                            f64Res.Memory.Span[i] = Convert.ToDouble(fallback.Get(fi), System.Globalization.CultureInfo.InvariantCulture);
                        }
                        else if (result is Data.Int64Series i64Res)
                        {
                            i64Res.Memory.Span[i] = Convert.ToInt64(fallback.Get(fi), System.Globalization.CultureInfo.InvariantCulture);
                        }
                        else if (result is Data.Int32Series i32Res)
                        {
                            i32Res.Memory.Span[i] = Convert.ToInt32(fallback.Get(fi), System.Globalization.CultureInfo.InvariantCulture);
                        }
                        else
                        {
                            throw new NotSupportedException($"FillNull(Expr) cannot coerce {fallback.DataType.Name} into {left.DataType.Name}.");
                        }
                    }
                }
                return result;
            }
            catch
            {
                result.Dispose();
                throw;
            }
        }
    }
}
