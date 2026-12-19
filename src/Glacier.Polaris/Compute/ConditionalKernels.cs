using System;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Glacier.Polaris.Data;

namespace Glacier.Polaris.Compute
{
    public static class ConditionalKernels
    {
        public static ISeries Select(ISeries condition, ISeries thenResult, ISeries otherwiseResult)
        {
            if (condition is BooleanSeries condBool)
            {
                int length = condBool.Length;
                if (thenResult.Length != length || otherwiseResult.Length != length)
                    throw new ArgumentException("Condition, thenResult, and otherwiseResult must have equal lengths.");

                var condSpan = condBool.Memory.Span;
                var condMask = condBool.ValidityMask;

                if (thenResult is Utf8ViewSeries tView && otherwiseResult is Utf8ViewSeries oView)
                {
                    return SelectStringViews(condSpan, condMask, tView, oView);
                }
                if (thenResult is Utf8ViewSeries tViewMix && otherwiseResult is Utf8StringSeries oStrMix)
                {
                    using var oAsView = Utf8ViewSeries.FromUtf8Series(oStrMix);
                    return SelectStringViews(condSpan, condMask, tViewMix, oAsView);
                }
                if (thenResult is Utf8StringSeries tStrMix && otherwiseResult is Utf8ViewSeries oViewMix)
                {
                    using var tAsView = Utf8ViewSeries.FromUtf8Series(tStrMix);
                    return SelectStringViews(condSpan, condMask, tAsView, oViewMix);
                }
                if (thenResult is Utf8StringSeries tStr && otherwiseResult is Utf8StringSeries oStr)
                {
                    return SelectStrings(condSpan, condMask, tStr, oStr);
                }

                var result = thenResult.CloneEmpty(length);

                if (thenResult is Series<int> t32 && otherwiseResult is Series<int> o32)
                    SelectGeneric(condSpan, condMask, t32.Memory.Span, t32.ValidityMask, o32.Memory.Span, o32.ValidityMask, ((Series<int>)result).Memory.Span, result.ValidityMask);
                else if (thenResult is Series<long> t64 && otherwiseResult is Series<long> o64)
                    SelectGeneric(condSpan, condMask, t64.Memory.Span, t64.ValidityMask, o64.Memory.Span, o64.ValidityMask, ((Series<long>)result).Memory.Span, result.ValidityMask);
                else if (thenResult is Series<double> tDbl && otherwiseResult is Series<double> oDbl)
                    SelectGeneric(condSpan, condMask, tDbl.Memory.Span, tDbl.ValidityMask, oDbl.Memory.Span, oDbl.ValidityMask, ((Series<double>)result).Memory.Span, result.ValidityMask);
                else if (thenResult is Series<float> tFlt && otherwiseResult is Series<float> oFlt)
                    SelectGeneric(condSpan, condMask, tFlt.Memory.Span, tFlt.ValidityMask, oFlt.Memory.Span, oFlt.ValidityMask, ((Series<float>)result).Memory.Span, result.ValidityMask);
                else if (thenResult is Series<bool> tBool && otherwiseResult is Series<bool> oBool)
                    SelectGeneric(condSpan, condMask, tBool.Memory.Span, tBool.ValidityMask, oBool.Memory.Span, oBool.ValidityMask, ((Series<bool>)result).Memory.Span, result.ValidityMask);
                else
                {
                    result.Dispose();
                    throw new NotSupportedException($"Conditional select not supported for {thenResult.GetType().Name}.");
                }

                return result;
            }

            // Fallback for Int32 masks (legacy)
            if (condition is Int32Series condI32)
            {
                var condSpan = condI32.Memory.Span;
                using var boolMask = new BooleanSeries("mask", condSpan.Length);
                var boolSpan = boolMask.Memory.Span;
                for (int i = 0; i < condSpan.Length; i++)
                {
                    if (condI32.ValidityMask.IsNull(i))
                    {
                        boolMask.ValidityMask.SetNull(i);
                        boolSpan[i] = false;
                    }
                    else
                    {
                        boolSpan[i] = condSpan[i] != 0;
                    }
                }
                return Select(boolMask, thenResult, otherwiseResult);
            }

            throw new NotSupportedException("Conditional select requires BooleanSeries mask.");
        }

        private static void SelectGeneric<T>(
            ReadOnlySpan<bool> condition,
            Memory.ValidityMask condMask,
            ReadOnlySpan<T> thenSpan,
            Memory.ValidityMask thenMask,
            ReadOnlySpan<T> otherwiseSpan,
            Memory.ValidityMask otherwiseMask,
            Span<T> resultSpan,
            Memory.ValidityMask resultMask) where T : unmanaged
        {
            for (int i = 0; i < condition.Length; i++)
            {
                if (condMask.IsValid(i) && condition[i])
                {
                    resultSpan[i] = thenSpan[i];
                    if (thenMask.IsNull(i)) resultMask.SetNull(i);
                }
                else
                {
                    resultSpan[i] = otherwiseSpan[i];
                    if (otherwiseMask.IsNull(i)) resultMask.SetNull(i);
                }
            }
        }

        private static ISeries SelectStringViews(
            ReadOnlySpan<bool> condition,
            Memory.ValidityMask condMask,
            Utf8ViewSeries thenView,
            Utf8ViewSeries otherwiseView)
        {
            int length = condition.Length;
            var result = new Utf8ViewSeries(thenView.Name, length);
            try
            {
                result.AttachSourceBuffers(thenView.DataBuffers.ToArray(), out var thenRemap);
                result.AttachSourceBuffers(otherwiseView.DataBuffers.ToArray(), out var otherwiseRemap);
                var tViews = thenView.Views;
                var oViews = otherwiseView.Views;
                var dstViews = result.ViewsMemory.Span;
                var resMask = result.ValidityMask;

                for (int i = 0; i < length; i++)
                {
                    bool pickThen = condMask.IsValid(i) && condition[i];
                    if (pickThen)
                    {
                        if (thenView.ValidityMask.IsNull(i))
                        {
                            resMask.SetNull(i);
                            dstViews[i] = default;
                        }
                        else
                        {
                            dstViews[i] = Utf8ViewSeries.RemapView(in tViews[i], thenRemap);
                        }
                    }
                    else
                    {
                        if (otherwiseView.ValidityMask.IsNull(i))
                        {
                            resMask.SetNull(i);
                            dstViews[i] = default;
                        }
                        else
                        {
                            dstViews[i] = Utf8ViewSeries.RemapView(in oViews[i], otherwiseRemap);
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

        private static ISeries SelectStrings(
            ReadOnlySpan<bool> condition,
            Memory.ValidityMask condMask,
            Utf8StringSeries thenStr,
            Utf8StringSeries otherwiseStr)
        {
            int length = condition.Length;
            int totalBytes = 0;
            var tOffsets = thenStr.Offsets.Span;
            var oOffsets = otherwiseStr.Offsets.Span;

            for (int i = 0; i < length; i++)
            {
                bool pickThen = condMask.IsValid(i) && condition[i];
                if (pickThen)
                {
                    if (!thenStr.ValidityMask.IsNull(i))
                        totalBytes = checked(totalBytes + (tOffsets[i + 1] - tOffsets[i]));
                }
                else
                {
                    if (!otherwiseStr.ValidityMask.IsNull(i))
                        totalBytes = checked(totalBytes + (oOffsets[i + 1] - oOffsets[i]));
                }
            }

            var result = new Utf8StringSeries(thenStr.Name, length, totalBytes);
            var resData = result.DataBytes.Span;
            var resOffsets = result.Offsets.Span;
            var tData = thenStr.DataBytes.Span;
            var oData = otherwiseStr.DataBytes.Span;

            int currentOffset = 0;
            for (int i = 0; i < length; i++)
            {
                resOffsets[i] = currentOffset;
                bool pickThen = condMask.IsValid(i) && condition[i];
                if (pickThen)
                {
                    if (thenStr.ValidityMask.IsNull(i))
                    {
                        result.ValidityMask.SetNull(i);
                    }
                    else
                    {
                        var len = tOffsets[i + 1] - tOffsets[i];
                        tData.Slice(tOffsets[i], len).CopyTo(resData.Slice(currentOffset));
                        currentOffset += len;
                    }
                }
                else
                {
                    if (otherwiseStr.ValidityMask.IsNull(i))
                    {
                        result.ValidityMask.SetNull(i);
                    }
                    else
                    {
                        var len = oOffsets[i + 1] - oOffsets[i];
                        oData.Slice(oOffsets[i], len).CopyTo(resData.Slice(currentOffset));
                        currentOffset += len;
                    }
                }
            }
            resOffsets[length] = currentOffset;
            return result;
        }
    }

    public static class ComparisonKernels
    {
        public static BooleanSeries Compare<T>(Series<T> left, Series<T> right, FilterOperation op) where T : unmanaged, IComparable<T>
        {
            if (left.Length != right.Length)
                throw new ArgumentException("Left and right series must have equal lengths.", nameof(right));

            var result = new BooleanSeries(left.Name + "_bool", left.Length);
            var lSpan = left.Memory.Span;
            var rSpan = right.Memory.Span;
            var resSpan = result.Memory.Span;
            var lMask = left.ValidityMask;
            var rMask = right.ValidityMask;
            var resMask = result.ValidityMask;

            if (typeof(T) == typeof(double))
            {
                var ld = MemoryMarshal.Cast<T, double>(lSpan);
                var rd = MemoryMarshal.Cast<T, double>(rSpan);
                for (int i = 0; i < ld.Length; i++)
                {
                    if (lMask.IsNull(i) || rMask.IsNull(i)) { resMask.SetNull(i); continue; }
                    resSpan[i] = EvaluateFloat64(ld[i], rd[i], op);
                }
            }
            else if (typeof(T) == typeof(float))
            {
                var lf = MemoryMarshal.Cast<T, float>(lSpan);
                var rf = MemoryMarshal.Cast<T, float>(rSpan);
                for (int i = 0; i < lf.Length; i++)
                {
                    if (lMask.IsNull(i) || rMask.IsNull(i)) { resMask.SetNull(i); continue; }
                    resSpan[i] = EvaluateFloat32(lf[i], rf[i], op);
                }
            }
            else if (typeof(T) == typeof(Half))
            {
                var lh = MemoryMarshal.Cast<T, Half>(lSpan);
                var rh = MemoryMarshal.Cast<T, Half>(rSpan);
                for (int i = 0; i < lh.Length; i++)
                {
                    if (lMask.IsNull(i) || rMask.IsNull(i)) { resMask.SetNull(i); continue; }
                    resSpan[i] = EvaluateFloat32((float)lh[i], (float)rh[i], op);
                }
            }
            else
            {
                for (int i = 0; i < lSpan.Length; i++)
                {
                    if (lMask.IsNull(i) || rMask.IsNull(i)) { resMask.SetNull(i); continue; }
                    resSpan[i] = Evaluate(lSpan[i], rSpan[i], op);
                }
            }
            return result;
        }

        public static BooleanSeries CompareScalar<T>(Series<T> left, T right, FilterOperation op) where T : unmanaged, IComparable<T>
        {
            var result = new BooleanSeries(left.Name + "_bool", left.Length);
            var lSpan = left.Memory.Span;
            var resSpan = result.Memory.Span;
            var lMask = left.ValidityMask;
            var resMask = result.ValidityMask;

            if (typeof(T) == typeof(double))
            {
                var ld = MemoryMarshal.Cast<T, double>(lSpan);
                double rd = Unsafe.As<T, double>(ref right);
                for (int i = 0; i < ld.Length; i++)
                {
                    if (lMask.IsNull(i)) { resMask.SetNull(i); continue; }
                    resSpan[i] = EvaluateFloat64(ld[i], rd, op);
                }
            }
            else if (typeof(T) == typeof(float))
            {
                var lf = MemoryMarshal.Cast<T, float>(lSpan);
                float rf = Unsafe.As<T, float>(ref right);
                for (int i = 0; i < lf.Length; i++)
                {
                    if (lMask.IsNull(i)) { resMask.SetNull(i); continue; }
                    resSpan[i] = EvaluateFloat32(lf[i], rf, op);
                }
            }
            else if (typeof(T) == typeof(Half))
            {
                var lh = MemoryMarshal.Cast<T, Half>(lSpan);
                float rh = (float)Unsafe.As<T, Half>(ref right);
                for (int i = 0; i < lh.Length; i++)
                {
                    if (lMask.IsNull(i)) { resMask.SetNull(i); continue; }
                    resSpan[i] = EvaluateFloat32((float)lh[i], rh, op);
                }
            }
            else
            {
                for (int i = 0; i < lSpan.Length; i++)
                {
                    if (lMask.IsNull(i)) { resMask.SetNull(i); continue; }
                    resSpan[i] = Evaluate(lSpan[i], right, op);
                }
            }
            return result;
        }

        private static bool EvaluateFloat64(double left, double right, FilterOperation op) => op switch
        {
            FilterOperation.Equal => left == right,
            FilterOperation.NotEqual => left != right,
            FilterOperation.GreaterThan => left > right,
            FilterOperation.GreaterThanOrEqual => left >= right,
            FilterOperation.LessThan => left < right,
            FilterOperation.LessThanOrEqual => left <= right,
            _ => false
        };

        private static bool EvaluateFloat32(float left, float right, FilterOperation op) => op switch
        {
            FilterOperation.Equal => left == right,
            FilterOperation.NotEqual => left != right,
            FilterOperation.GreaterThan => left > right,
            FilterOperation.GreaterThanOrEqual => left >= right,
            FilterOperation.LessThan => left < right,
            FilterOperation.LessThanOrEqual => left <= right,
            _ => false
        };

        private static bool Evaluate<T>(T left, T right, FilterOperation op) where T : IComparable<T>
        {
            int cmp = left.CompareTo(right);
            return op switch
            {
                FilterOperation.Equal => cmp == 0,
                FilterOperation.NotEqual => cmp != 0,
                FilterOperation.GreaterThan => cmp > 0,
                FilterOperation.GreaterThanOrEqual => cmp >= 0,
                FilterOperation.LessThan => cmp < 0,
                FilterOperation.LessThanOrEqual => cmp <= 0,
                _ => false
            };
        }
    }
}
