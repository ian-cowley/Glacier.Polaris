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
        private ISeries? EvaluateStringAndConditionOp(MethodCallExpression mce, DataFrame df, List<IDisposable> disposables)
        {
                if (mce.Method.Name == "Str_ContainsOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    string pattern = (string)((ConstantExpression)mce.Arguments[1]).Value!;
                    if (series is Data.Utf8ViewSeries uvContains)
                    {
                        var result = Compute.StringViewKernels.ContainsSeries(uvContains, System.Text.Encoding.UTF8.GetBytes(pattern));
                        disposables.Add(result);
                        return result;
                    }
                    if (series is Data.Utf8StringSeries utf8)
                    {
                        var intResult = new Data.Int32Series(utf8.Name + "_contains", utf8.Length);
                        intResult.Memory.Span.Clear(); // NativeMemory.Alloc doesn't zero; ensure non-matches are 0
                        Compute.StringKernels.Contains(utf8.DataBytes.Span, utf8.Offsets.Span, pattern, intResult.Memory.Span);
                        intResult.ValidityMask.CopyFrom(utf8.ValidityMask);
                        // Convert Int32Series (0/1) to BooleanSeries
                        var result = new Data.BooleanSeries(utf8.Name + "_contains", utf8.Length);
                        for (int i = 0; i < utf8.Length; i++)
                        {
                            result.Memory.Span[i] = intResult.Memory.Span[i] != 0;
                            if (intResult.ValidityMask.IsNull(i)) result.ValidityMask.SetNull(i);
                        }
                        disposables.Add(intResult);
                        disposables.Add(result);
                        return result;
                    }
                    throw new NotSupportedException("Str.Contains requires Utf8StringSeries or Utf8ViewSeries.");
                }


                else if (mce.Method.Name == "Str_LengthsOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    if (series is Data.Utf8ViewSeries uvLen)
                    {
                        var result = Compute.StringViewKernels.Lengths(uvLen);
                        disposables.Add(result);
                        return result;
                    }
                    if (series is Data.Utf8StringSeries utf8)
                    {
                        var result = new Data.Int32Series(utf8.Name + "_len", utf8.Length);
                        Compute.StringKernels.Lengths(utf8.Offsets.Span, result.Memory.Span);
                        result.ValidityMask.CopyFrom(utf8.ValidityMask);
                        disposables.Add(result);
                        return result;
                    }
                    throw new NotSupportedException("Str.Lengths requires Utf8StringSeries or Utf8ViewSeries.");
                }
                else if (mce.Method.Name == "Str_StartsWithOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    string prefix = (string)((ConstantExpression)mce.Arguments[1]).Value!;
                    if (series is Data.Utf8ViewSeries uvStarts)
                    {
                        var result = Compute.StringViewKernels.StartsWithSeries(uvStarts, System.Text.Encoding.UTF8.GetBytes(prefix));
                        disposables.Add(result);
                        return result;
                    }
                    if (series is Data.Utf8StringSeries utf8)
                    {
                        var intResult = new Data.Int32Series(utf8.Name + "_startswith", utf8.Length);
                        intResult.Memory.Span.Clear(); // NativeMemory.Alloc doesn't zero; ensure non-matches are 0
                        Compute.StringKernels.StartsWith(utf8.DataBytes.Span, utf8.Offsets.Span, prefix, intResult.Memory.Span);
                        intResult.ValidityMask.CopyFrom(utf8.ValidityMask);
                        // Convert Int32Series (0/1) to BooleanSeries
                        var result = new Data.BooleanSeries(utf8.Name + "_startswith", utf8.Length);
                        for (int i = 0; i < utf8.Length; i++)
                        {
                            result.Memory.Span[i] = intResult.Memory.Span[i] != 0;
                            if (intResult.ValidityMask.IsNull(i)) result.ValidityMask.SetNull(i);
                        }
                        disposables.Add(intResult);
                        disposables.Add(result);
                        return result;
                    }
                    throw new NotSupportedException("Str.StartsWith requires Utf8StringSeries or Utf8ViewSeries.");
                }
                else if (mce.Method.Name == "Str_EndsWithOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    string suffix = (string)((ConstantExpression)mce.Arguments[1]).Value!;
                    if (series is Data.Utf8ViewSeries uvEnds)
                    {
                        var result = Compute.StringViewKernels.EndsWithSeries(uvEnds, System.Text.Encoding.UTF8.GetBytes(suffix));
                        disposables.Add(result);
                        return result;
                    }
                    if (series is Data.Utf8StringSeries utf8)
                    {
                        var intResult = new Data.Int32Series(utf8.Name + "_endswith", utf8.Length);
                        intResult.Memory.Span.Clear(); // NativeMemory.Alloc doesn't zero; ensure non-matches are 0
                        Compute.StringKernels.EndsWith(utf8.DataBytes.Span, utf8.Offsets.Span, suffix, intResult.Memory.Span);
                        intResult.ValidityMask.CopyFrom(utf8.ValidityMask);
                        // Convert Int32Series (0/1) to BooleanSeries
                        var result = new Data.BooleanSeries(utf8.Name + "_endswith", utf8.Length);
                        for (int i = 0; i < utf8.Length; i++)
                        {
                            result.Memory.Span[i] = intResult.Memory.Span[i] != 0;
                            if (intResult.ValidityMask.IsNull(i)) result.ValidityMask.SetNull(i);
                        }
                        disposables.Add(intResult);
                        disposables.Add(result);
                        return result;
                    }
                    throw new NotSupportedException("Str.EndsWith requires Utf8StringSeries or Utf8ViewSeries.");
                }

                else if (mce.Method.Name == "Str_ToViewOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    Data.Utf8ViewSeries result;
                    if (series is Data.Utf8ViewSeries uvExisting)
                    {
                        result = (Data.Utf8ViewSeries)uvExisting.Clone();
                    }
                    else if (series is Data.Utf8StringSeries u8Src)
                    {
                        result = Data.Utf8ViewSeries.FromUtf8Series(u8Src);
                    }
                    else
                    {
                        using var tmp = CastToUtf8String(series);
                        result = Data.Utf8ViewSeries.FromUtf8Series(tmp);
                    }
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "Str_ToUpperOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    if (series is Data.Utf8ViewSeries uvUpper)
                    {
                        using var tmp = uvUpper.ToUtf8StringSeries();
                        using var upper = Compute.StringKernels.ToUppercase(tmp);
                        upper.ValidityMask.CopyFrom(uvUpper.ValidityMask);
                        var result = Data.Utf8ViewSeries.FromUtf8Series(upper);
                        disposables.Add(result);
                        return result;
                    }
                    if (series is Data.Utf8StringSeries utf8)
                    {
                        var result = Compute.StringKernels.ToUppercase(utf8);
                        disposables.Add(result);
                        return result;
                    }
                    throw new NotSupportedException("Str.ToUppercase requires Utf8StringSeries or Utf8ViewSeries.");
                }
                else if (mce.Method.Name == "Str_ToLowerOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    if (series is Data.Utf8ViewSeries uvLower)
                    {
                        using var tmp = uvLower.ToUtf8StringSeries();
                        using var lower = Compute.StringKernels.ToLowercase(tmp);
                        lower.ValidityMask.CopyFrom(uvLower.ValidityMask);
                        var result = Data.Utf8ViewSeries.FromUtf8Series(lower);
                        disposables.Add(result);
                        return result;
                    }
                    if (series is Data.Utf8StringSeries utf8)
                    {
                        var result = Compute.StringKernels.ToLowercase(utf8);
                        disposables.Add(result);
                        return result;
                    }
                    throw new NotSupportedException("Str.ToLowercase requires Utf8StringSeries or Utf8ViewSeries.");
                }
                else if (mce.Method.Name == "RegexMatchOp")
                {
                    string colName = (string)((ConstantExpression)mce.Arguments[0]).Value!;
                    string pattern = (string)((ConstantExpression)mce.Arguments[1]).Value!;
                    var series = df.GetColumn(colName);
                    if (series is Data.Utf8ViewSeries uvRegex)
                    {
                        using var tmp = uvRegex.ToUtf8StringSeries();
                        using var intResult = new Data.Int32Series(uvRegex.Name + "_match", uvRegex.Length);
                        intResult.Memory.Span.Clear();
                        Compute.StringKernels.RegexMatch(tmp.DataBytes.Span, tmp.Offsets.Span, pattern, intResult.Memory.Span);
                        intResult.ValidityMask.CopyFrom(uvRegex.ValidityMask);
                        var result = new Data.BooleanSeries(uvRegex.Name + "_match", uvRegex.Length);
                        for (int i = 0; i < uvRegex.Length; i++)
                        {
                            result.Memory.Span[i] = intResult.Memory.Span[i] != 0;
                            if (intResult.ValidityMask.IsNull(i)) result.ValidityMask.SetNull(i);
                        }
                        disposables.Add(result);
                        return result;
                    }
                    if (series is Data.Utf8StringSeries utf8)
                    {
                        var intResult = new Data.Int32Series(utf8.Name + "_match", utf8.Length);
                        intResult.Memory.Span.Clear();
                        Compute.StringKernels.RegexMatch(utf8.DataBytes.Span, utf8.Offsets.Span, pattern, intResult.Memory.Span);
                        intResult.ValidityMask.CopyFrom(utf8.ValidityMask);
                        // Convert Int32Series (0/1) to BooleanSeries
                        var result = new Data.BooleanSeries(utf8.Name + "_match", utf8.Length);
                        for (int i = 0; i < utf8.Length; i++)
                        {
                            result.Memory.Span[i] = intResult.Memory.Span[i] != 0;
                            if (intResult.ValidityMask.IsNull(i)) result.ValidityMask.SetNull(i);
                        }
                        disposables.Add(intResult);
                        disposables.Add(result);
                        return result;
                    }
                    throw new NotSupportedException("RegexMatch requires Utf8StringSeries or Utf8ViewSeries.");
                }
                else if (mce.Method.Name == "WhenThenOtherwiseOp")
                {
                    var conditionExpr = mce.Arguments[0];
                    var thenExpr = mce.Arguments[1];
                    var otherwiseExpr = mce.Arguments[2];

                    var conditionSeries = EvaluateExpression(conditionExpr, df, disposables);
                    var thenSeries = EvaluateExpression(thenExpr, df, disposables);
                    var otherwiseSeries = EvaluateExpression(otherwiseExpr, df, disposables);

                    var result = Compute.ConditionalKernels.Select(conditionSeries, thenSeries, otherwiseSeries);
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "IsNullOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var result = new Data.BooleanSeries(series.Name + "_isnull", series.Length);
                    var resSpan = result.Memory.Span;
                    for (int i = 0; i < series.Length; i++) resSpan[i] = series.ValidityMask.IsNull(i);
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "IsNotNullOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var result = new Data.BooleanSeries(series.Name + "_isnotnull", series.Length);
                    var resSpan = result.Memory.Span;
                    for (int i = 0; i < series.Length; i++) resSpan[i] = series.ValidityMask.IsValid(i);
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "AllOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var result = Compute.AggregationKernels.All(series);
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "AnyOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var result = Compute.AggregationKernels.Any(series);
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "IsInOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var values = (object[])((ConstantExpression)mce.Arguments[1]).Value!;
                    var result = Compute.PredicateKernels.IsIn(series, values);
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "IsInExprOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var targetSeries = EvaluateExpression(mce.Arguments[1], df, disposables);
                    var result = Compute.PredicateKernels.IsIn(series, targetSeries);
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "IsBetweenOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var lower = ((ConstantExpression)mce.Arguments[1]).Value!;
                    var upper = ((ConstantExpression)mce.Arguments[2]).Value!;
                    string closed = (string)((ConstantExpression)mce.Arguments[3]).Value!;
                    var result = Compute.PredicateKernels.IsBetween(series, lower, upper, closed);
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "IsBetweenExprOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var lowerSeries = EvaluateExpression(mce.Arguments[1], df, disposables);
                    var upperSeries = EvaluateExpression(mce.Arguments[2], df, disposables);
                    string closed = (string)((ConstantExpression)mce.Arguments[3]).Value!;
                    var result = Compute.PredicateKernels.IsBetween(series, lowerSeries, upperSeries, closed);
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "IsNanOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var result = Compute.PredicateKernels.IsNan(series);
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "IsNotNanOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var result = Compute.PredicateKernels.IsNotNan(series);
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "IsFiniteOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var result = Compute.PredicateKernels.IsFinite(series);
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "IsInfiniteOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var result = Compute.PredicateKernels.IsInfinite(series);
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "SignOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var result = Compute.MathKernels.Sign(series);
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "PowOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    double exponent = Convert.ToDouble(((ConstantExpression)mce.Arguments[1]).Value!);
                    var result = Compute.MathKernels.Pow(series, exponent);
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "PowExprOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var expSeries = EvaluateExpression(mce.Arguments[1], df, disposables);
                    var result = Compute.MathKernels.Pow(series, expSeries);
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "Log1pOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var result = Compute.MathKernels.Log1p(series);
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "CbrtOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var result = Compute.MathKernels.Cbrt(series);
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "DotOp")
                {
                    var left = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var right = EvaluateExpression(mce.Arguments[1], df, disposables);
                    var result = Compute.MathKernels.Dot(left, right);
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "CoalesceOp")
                {
                    if (!OptimizerAnalysis.TryExtractExprArray(mce.Arguments[0], out var coalesceExprs))
                        throw new NotSupportedException("Cannot extract Expr[] for CoalesceOp.");
                    var evaluatedSeries = new List<ISeries>(coalesceExprs.Length);
                    foreach (var polarisExpr in coalesceExprs)
                    {
                        var s = EvaluateExpression(polarisExpr.Expression, df, disposables);
                        evaluatedSeries.Add(s);
                    }
                    var result = Compute.MathKernels.Coalesce(evaluatedSeries.ToArray());
                    disposables.Add(result);
                    return result;
                }
                else if (mce.Method.Name == "CastOp")
                {
                    var series = EvaluateExpression(mce.Arguments[0], df, disposables);
                    var targetType = (Type)((ConstantExpression)mce.Arguments[1]).Value!;

                    if ((targetType == typeof(double) || targetType == typeof(Data.Float64Series)) && series is Data.Utf8ViewSeries uvDouble)
                    {
                        var result = new Data.Float64Series(uvDouble.Name + "_cast", uvDouble.Length);
                        for (int i = 0; i < uvDouble.Length; i++)
                        {
                            if (uvDouble.ValidityMask.IsValid(i) &&
                                double.TryParse(uvDouble.GetSpan(i), System.Globalization.NumberStyles.Any, System.Globalization.CultureInfo.InvariantCulture, out double parsedVal))
                            {
                                result.Memory.Span[i] = parsedVal;
                            }
                            else
                            {
                                result.ValidityMask.SetNull(i);
                            }
                        }
                        disposables.Add(result);
                        return result;
                    }
                    if ((targetType == typeof(float) || targetType == typeof(Data.Float32Series)) && series is Data.Utf8ViewSeries uvFloat)
                    {
                        var result = new Data.Float32Series(uvFloat.Name + "_cast", uvFloat.Length);
                        for (int i = 0; i < uvFloat.Length; i++)
                        {
                            if (uvFloat.ValidityMask.IsValid(i) &&
                                float.TryParse(uvFloat.GetSpan(i), System.Globalization.NumberStyles.Any, System.Globalization.CultureInfo.InvariantCulture, out float parsedVal))
                            {
                                result.Memory.Span[i] = parsedVal;
                            }
                            else
                            {
                                result.ValidityMask.SetNull(i);
                            }
                        }
                        disposables.Add(result);
                        return result;
                    }
                    if ((targetType == typeof(long) || targetType == typeof(Data.Int64Series)) && series is Data.Utf8ViewSeries uvLong)
                    {
                        var result = new Data.Int64Series(uvLong.Name + "_cast", uvLong.Length);
                        for (int i = 0; i < uvLong.Length; i++)
                        {
                            if (uvLong.ValidityMask.IsValid(i) &&
                                long.TryParse(uvLong.GetSpan(i), System.Globalization.NumberStyles.Any, System.Globalization.CultureInfo.InvariantCulture, out long parsedVal))
                            {
                                result.Memory.Span[i] = parsedVal;
                            }
                            else
                            {
                                result.ValidityMask.SetNull(i);
                            }
                        }
                        disposables.Add(result);
                        return result;
                    }
                    if ((targetType == typeof(int) || targetType == typeof(Data.Int32Series)) && series is Data.Utf8ViewSeries uvInt)
                    {
                        var result = new Data.Int32Series(uvInt.Name + "_cast", uvInt.Length);
                        for (int i = 0; i < uvInt.Length; i++)
                        {
                            if (uvInt.ValidityMask.IsValid(i) &&
                                int.TryParse(uvInt.GetSpan(i), System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out int parsedVal))
                            {
                                result.Memory.Span[i] = parsedVal;
                            }
                            else
                            {
                                result.ValidityMask.SetNull(i);
                            }
                        }
                        disposables.Add(result);
                        return result;
                    }
                    if ((targetType == typeof(double) || targetType == typeof(Data.Float64Series)) && series is Data.Utf8StringSeries utf8Double)
                    {
                        var result = new Data.Float64Series(utf8Double.Name + "_cast", utf8Double.Length);
                        for (int i = 0; i < utf8Double.Length; i++)
                        {
                            if (utf8Double.ValidityMask.IsValid(i))
                            {
                                var str = System.Text.Encoding.UTF8.GetString(utf8Double.GetStringSpan(i));
                                if (double.TryParse(str, System.Globalization.NumberStyles.Any, System.Globalization.CultureInfo.InvariantCulture, out double parsedVal))
                                {
                                    result.Memory.Span[i] = parsedVal;
                                }
                                else
                                {
                                    result.ValidityMask.SetNull(i);
                                }
                            }
                            else
                            {
                                result.ValidityMask.SetNull(i);
                            }
                        }
                        disposables.Add(result);
                        return result;
                    }
                    else if ((targetType == typeof(float) || targetType == typeof(Data.Float32Series)) && series is Data.Utf8StringSeries utf8Float)
                    {
                        var result = new Data.Float32Series(utf8Float.Name + "_cast", utf8Float.Length);
                        for (int i = 0; i < utf8Float.Length; i++)
                        {
                            if (utf8Float.ValidityMask.IsValid(i))
                            {
                                var str = System.Text.Encoding.UTF8.GetString(utf8Float.GetStringSpan(i));
                                if (float.TryParse(str, System.Globalization.NumberStyles.Any, System.Globalization.CultureInfo.InvariantCulture, out float parsedVal))
                                {
                                    result.Memory.Span[i] = parsedVal;
                                }
                                else
                                {
                                    result.ValidityMask.SetNull(i);
                                }
                            }
                            else
                            {
                                result.ValidityMask.SetNull(i);
                            }
                        }
                        disposables.Add(result);
                        return result;
                    }
                    else if ((targetType == typeof(long) || targetType == typeof(Data.Int64Series)) && series is Data.Utf8StringSeries utf8Long)
                    {
                        var result = new Data.Int64Series(utf8Long.Name + "_cast", utf8Long.Length);
                        for (int i = 0; i < utf8Long.Length; i++)
                        {
                            if (utf8Long.ValidityMask.IsValid(i))
                            {
                                var str = System.Text.Encoding.UTF8.GetString(utf8Long.GetStringSpan(i));
                                if (long.TryParse(str, System.Globalization.NumberStyles.Any, System.Globalization.CultureInfo.InvariantCulture, out long parsedVal))
                                {
                                    result.Memory.Span[i] = parsedVal;
                                }
                                else
                                {
                                    result.ValidityMask.SetNull(i);
                                }
                            }
                            else
                            {
                                result.ValidityMask.SetNull(i);
                            }
                        }
                        disposables.Add(result);
                        return result;
                    }
                    else if (targetType == typeof(double) || targetType == typeof(Data.Float64Series))
                    {
                        var result = PromoteToFloat64(series);
                        disposables.Add(result);
                        return result;
                    }
                    else if (targetType == typeof(float) || targetType == typeof(Data.Float32Series))
                    {
                        var result = PromoteToFloat32(series);
                        disposables.Add(result);
                        return result;
                    }
                    else if (targetType == typeof(long) || targetType == typeof(Data.Int64Series))
                    {
                        var result = PromoteToInt64(series);
                        disposables.Add(result);
                        return result;
                    }
                    else if (targetType == typeof(string) || targetType == typeof(Data.Utf8StringSeries))
                    {
                        var result = CastToUtf8String(series);
                        disposables.Add(result);
                        return result;
                    }
                    else if (targetType == typeof(Data.Utf8ViewSeries))
                    {
                        Data.Utf8ViewSeries result;
                        if (series is Data.Utf8ViewSeries uvSelf)
                            result = (Data.Utf8ViewSeries)uvSelf.Clone();
                        else if (series is Data.Utf8StringSeries u8Cast)
                            result = Data.Utf8ViewSeries.FromUtf8Series(u8Cast);
                        else
                        {
                            using var tmp = CastToUtf8String(series);
                            result = Data.Utf8ViewSeries.FromUtf8Series(tmp);
                        }
                        disposables.Add(result);
                        return result;
                    }
                    else if (targetType == typeof(CategoricalSeries))
                    {
                        if (series is Data.Utf8ViewSeries uvCat)
                        {
                            var strings = new string?[uvCat.Length];
                            for (int i = 0; i < uvCat.Length; i++)
                                strings[i] = uvCat.ValidityMask.IsValid(i) ? uvCat.GetString(i) : null;
                            var result = CategoricalSeries.FromStrings(uvCat.Name, strings);
                            disposables.Add(result);
                            return result;
                        }
                        if (series is Data.Utf8StringSeries utf8)
                        {
                            var strings = new string?[utf8.Length];
                            for (int i = 0; i < utf8.Length; i++)
                            {
                                if (utf8.ValidityMask.IsValid(i))
                                    strings[i] = System.Text.Encoding.UTF8.GetString(utf8.GetStringSpan(i));
                                else
                                    strings[i] = null;
                            }
                            var result = CategoricalSeries.FromStrings(utf8.Name, strings);
                            disposables.Add(result);
                            return result;
                        }
                    }
                    throw new NotSupportedException($"Cast to {targetType.Name} not yet implemented.");
                }
            return null;
        }

        private static Data.Utf8StringSeries CastToUtf8String(ISeries series)
        {
            if (series is Data.Utf8ViewSeries uv)
            {
                return uv.ToUtf8StringSeries();
            }
            if (series is Data.Utf8StringSeries utf8)
            {
                int totalBytes = 0;
                for (int i = 0; i < utf8.Length; i++)
                {
                    if (utf8.ValidityMask.IsValid(i))
                        totalBytes += utf8.GetStringSpan(i).Length;
                }

                var copy = new Data.Utf8StringSeries(utf8.Name, utf8.Length, totalBytes);
                copy.ValidityMask.CopyFrom(utf8.ValidityMask);
                var dstOffsets = copy.Offsets.Span;
                var dstData = copy.DataBytes.Span;
                int currentOffset = 0;
                for (int i = 0; i < utf8.Length; i++)
                {
                    dstOffsets[i] = currentOffset;
                    if (utf8.ValidityMask.IsValid(i))
                    {
                        var srcSpan = utf8.GetStringSpan(i);
                        srcSpan.CopyTo(dstData.Slice(currentOffset));
                        currentOffset += srcSpan.Length;
                    }
                }
                dstOffsets[utf8.Length] = currentOffset;
                return copy;
            }

            var culture = System.Globalization.CultureInfo.InvariantCulture;
            var values = new string?[series.Length];

            switch (series)
            {
                case Data.Int64Series s:
                    {
                        var span = s.Memory.Span;
                        for (int i = 0; i < s.Length; i++)
                            if (s.ValidityMask.IsValid(i)) values[i] = span[i].ToString(culture);
                        break;
                    }
                case Data.Int32Series s:
                    {
                        var span = s.Memory.Span;
                        for (int i = 0; i < s.Length; i++)
                            if (s.ValidityMask.IsValid(i)) values[i] = span[i].ToString(culture);
                        break;
                    }
                case Data.Int16Series s:
                    {
                        var span = s.Memory.Span;
                        for (int i = 0; i < s.Length; i++)
                            if (s.ValidityMask.IsValid(i)) values[i] = span[i].ToString(culture);
                        break;
                    }
                case Data.Int8Series s:
                    {
                        var span = s.Memory.Span;
                        for (int i = 0; i < s.Length; i++)
                            if (s.ValidityMask.IsValid(i)) values[i] = span[i].ToString(culture);
                        break;
                    }
                case Data.UInt64Series s:
                    {
                        var span = s.Memory.Span;
                        for (int i = 0; i < s.Length; i++)
                            if (s.ValidityMask.IsValid(i)) values[i] = span[i].ToString(culture);
                        break;
                    }
                case Data.UInt32Series s:
                    {
                        var span = s.Memory.Span;
                        for (int i = 0; i < s.Length; i++)
                            if (s.ValidityMask.IsValid(i)) values[i] = span[i].ToString(culture);
                        break;
                    }
                case Data.UInt16Series s:
                    {
                        var span = s.Memory.Span;
                        for (int i = 0; i < s.Length; i++)
                            if (s.ValidityMask.IsValid(i)) values[i] = span[i].ToString(culture);
                        break;
                    }
                case Data.UInt8Series s:
                    {
                        var span = s.Memory.Span;
                        for (int i = 0; i < s.Length; i++)
                            if (s.ValidityMask.IsValid(i)) values[i] = span[i].ToString(culture);
                        break;
                    }
                case Data.Float64Series s:
                    {
                        var span = s.Memory.Span;
                        for (int i = 0; i < s.Length; i++)
                            if (s.ValidityMask.IsValid(i)) values[i] = span[i].ToString(culture);
                        break;
                    }
                case Data.Float32Series s:
                    {
                        var span = s.Memory.Span;
                        for (int i = 0; i < s.Length; i++)
                            if (s.ValidityMask.IsValid(i)) values[i] = span[i].ToString(culture);
                        break;
                    }
                case Data.DecimalSeries s:
                    {
                        var span = s.Memory.Span;
                        for (int i = 0; i < s.Length; i++)
                            if (s.ValidityMask.IsValid(i)) values[i] = span[i].ToString(culture);
                        break;
                    }
                case Data.BooleanSeries s:
                    {
                        var span = s.Memory.Span;
                        for (int i = 0; i < s.Length; i++)
                            if (s.ValidityMask.IsValid(i)) values[i] = span[i] ? "true" : "false";
                        break;
                    }
                case Data.DateSeries s:
                    {
                        var epoch = new DateTime(1970, 1, 1, 0, 0, 0, DateTimeKind.Utc);
                        int minDaysFromEpoch = (DateTime.MinValue - epoch).Days;
                        int maxDaysFromEpoch = (DateTime.MaxValue - epoch).Days;
                        var span = s.Memory.Span;
                        for (int i = 0; i < s.Length; i++)
                        {
                            if (s.ValidityMask.IsValid(i))
                            {
                                int days = span[i];
                                DateTime dt = days < minDaysFromEpoch
                                    ? DateTime.MinValue
                                    : days > maxDaysFromEpoch
                                        ? DateTime.MaxValue
                                        : epoch.AddDays(days);
                                values[i] = dt.ToString("yyyy-MM-dd", culture);
                            }
                        }
                        break;
                    }
                case Data.DatetimeSeries s:
                    {
                        var epoch = new DateTime(1970, 1, 1, 0, 0, 0, DateTimeKind.Utc);
                        long minTicksFromEpoch = DateTime.MinValue.Ticks - epoch.Ticks;
                        long maxTicksFromEpoch = DateTime.MaxValue.Ticks - epoch.Ticks;
                        var span = s.Memory.Span;
                        for (int i = 0; i < s.Length; i++)
                        {
                            if (s.ValidityMask.IsValid(i))
                            {
                                long nanos = span[i];
                                long ticks = nanos >= 0
                                    ? nanos / 100
                                    : (long)(((Int128)nanos - 99) / 100);
                                DateTime dt = ticks < minTicksFromEpoch
                                    ? DateTime.MinValue
                                    : ticks > maxTicksFromEpoch
                                        ? DateTime.MaxValue
                                        : epoch.AddTicks(ticks);
                                values[i] = dt.ToString("yyyy-MM-dd HH:mm:ss.fffffff", culture);
                            }
                        }
                        break;
                    }
                case Data.TimeSeries s:
                    {
                        var span = s.Memory.Span;
                        for (int i = 0; i < s.Length; i++)
                            if (s.ValidityMask.IsValid(i)) values[i] = new TimeSpan(span[i] / 100).ToString("c", culture);
                        break;
                    }
                case Data.DurationSeries s:
                    {
                        var span = s.Memory.Span;
                        for (int i = 0; i < s.Length; i++)
                            if (s.ValidityMask.IsValid(i)) values[i] = TimeSpan.FromTicks(span[i] / 100).ToString("c", culture);
                        break;
                    }
                case Data.CategoricalSeries s:
                    {
                        for (int i = 0; i < s.Length; i++)
                            if (s.ValidityMask.IsValid(i)) values[i] = s.Get(i)?.ToString();
                        break;
                    }
                case Data.EnumSeries s:
                    {
                        for (int i = 0; i < s.Length; i++)
                            if (s.ValidityMask.IsValid(i)) values[i] = s.Get(i)?.ToString();
                        break;
                    }
                case Data.NullSeries:
                    break;
                default:
                    throw new NotSupportedException($"Cast from {series.GetType().Name} to String is not supported.");
            }

            return Data.Utf8StringSeries.FromStrings(series.Name, values);
        }
    }
}
