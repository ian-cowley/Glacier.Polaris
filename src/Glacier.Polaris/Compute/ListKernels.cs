using System;
using System.Collections.Generic;
using System.Linq;
using Glacier.Polaris.Data;

namespace Glacier.Polaris.Compute
{
    public static class ListKernels
    {
        private static ISeries AllocateForTake(ISeries values, ReadOnlySpan<int> srcIndices)
        {
            if (values is Utf8StringSeries u8)
            {
                int totalBytes = 0;
                for (int i = 0; i < srcIndices.Length; i++)
                {
                    int idx = srcIndices[i];
                    if (idx >= 0 && !u8.ValidityMask.IsNull(idx))
                        totalBytes = checked(totalBytes + u8.GetStringSpan(idx).Length);
                }
                return new Utf8StringSeries(u8.Name, srcIndices.Length, totalBytes);
            }
            if (values is BinarySeries bin)
            {
                int totalBytes = 0;
                for (int i = 0; i < srcIndices.Length; i++)
                {
                    int idx = srcIndices[i];
                    if (idx >= 0 && !bin.ValidityMask.IsNull(idx))
                        totalBytes = checked(totalBytes + bin.GetSpan(idx).Length);
                }
                return new BinarySeries(bin.Name, srcIndices.Length, totalBytes);
            }
            return values.CloneEmpty(srcIndices.Length);
        }

        public static ISeries Sum(Int32Series offsets, ISeries values)
        {
            int length = offsets.Length - 1;
            var result = new Float64Series(values.Name + "_sum", length);
            var offsetsMemory = offsets.Memory;
            var resMem = result.Memory;
            var isNull = new bool[length];

            System.Threading.Tasks.Parallel.For(0, length, i =>
            {
                var offSpanLocal = offsetsMemory.Span;
                int start = offSpanLocal[i];
                int end = offSpanLocal[i + 1];
                double sum = 0;
                bool anyValid = false;
                for (int j = start; j < end; j++)
                {
                    var val = values.Get(j);
                    if (val != null)
                    {
                        sum += Convert.ToDouble(val);
                        anyValid = true;
                    }
                }
                if (anyValid) resMem.Span[i] = sum;
                else isNull[i] = true;
            });

            var mask = result.ValidityMask;
            for (int i = 0; i < length; i++)
            {
                if (isNull[i]) mask.SetNull(i);
            }
            return result;
        }

        public static ISeries Sum(ListSeries list) => Sum(list.Offsets, list.Values);

        public static ISeries Mean(Int32Series offsets, ISeries values)
        {
            int length = offsets.Length - 1;
            var result = new Float64Series(values.Name + "_mean", length);
            var offsetsMemory = offsets.Memory;
            var resMem = result.Memory;
            var isNull = new bool[length];

            System.Threading.Tasks.Parallel.For(0, length, i =>
            {
                var offSpanLocal = offsetsMemory.Span;
                int start = offSpanLocal[i];
                int end = offSpanLocal[i + 1];
                double sum = 0;
                int count = 0;
                for (int j = start; j < end; j++)
                {
                    var val = values.Get(j);
                    if (val != null)
                    {
                        sum += Convert.ToDouble(val);
                        count++;
                    }
                }
                if (count > 0) resMem.Span[i] = sum / count;
                else isNull[i] = true;
            });

            var mask = result.ValidityMask;
            for (int i = 0; i < length; i++)
            {
                if (isNull[i]) mask.SetNull(i);
            }
            return result;
        }

        public static ISeries Mean(ListSeries list) => Mean(list.Offsets, list.Values);

        public static ISeries Min(Int32Series offsets, ISeries values)
        {
            int length = offsets.Length - 1;
            var offsetsMemory = offsets.Memory;
            var chosen = new int[length];

            System.Threading.Tasks.Parallel.For(0, length, i =>
            {
                var offSpanLocal = offsetsMemory.Span;
                int start = offSpanLocal[i];
                int end = offSpanLocal[i + 1];
                int minIdx = -1;
                object? min = null;
                for (int j = start; j < end; j++)
                {
                    var val = values.Get(j);
                    if (val == null) continue;
                    if (min == null || ((IComparable)val).CompareTo(min) < 0) { min = val; minIdx = j; }
                }
                chosen[i] = minIdx;
            });

            var result = AllocateForTake(values, chosen);
            if (length > 0)
            {
                values.Take(result, chosen);
            }
            return result;
        }

        public static ISeries Min(ListSeries list) => Min(list.Offsets, list.Values);

        public static ISeries Max(Int32Series offsets, ISeries values)
        {
            int length = offsets.Length - 1;
            var offsetsMemory = offsets.Memory;
            var chosen = new int[length];

            System.Threading.Tasks.Parallel.For(0, length, i =>
            {
                var offSpanLocal = offsetsMemory.Span;
                int start = offSpanLocal[i];
                int end = offSpanLocal[i + 1];
                int maxIdx = -1;
                object? max = null;
                for (int j = start; j < end; j++)
                {
                    var val = values.Get(j);
                    if (val == null) continue;
                    if (max == null || ((IComparable)val).CompareTo(max) > 0) { max = val; maxIdx = j; }
                }
                chosen[i] = maxIdx;
            });

            var result = AllocateForTake(values, chosen);
            if (length > 0)
            {
                values.Take(result, chosen);
            }
            return result;
        }

        public static ISeries Max(ListSeries list) => Max(list.Offsets, list.Values);

        public static ISeries Lengths(Int32Series offsets)
        {
            int length = offsets.Length - 1;
            var result = new Int32Series(offsets.Name + "_len", length);
            var src = offsets.Memory.Span;
            var dst = result.Memory.Span;
            for (int i = 0; i < length; i++)
            {
                dst[i] = src[i + 1] - src[i];
            }
            return result;
        }

        public static ISeries Lengths(ListSeries list) => Lengths(list.Offsets);

        public static ISeries GetItem(Int32Series offsets, ISeries values, int index)
        {
            int length = offsets.Length - 1;
            var offSpan = offsets.Memory.Span;
            var chosen = new int[length];

            for (int i = 0; i < length; i++)
            {
                int start = offSpan[i];
                int end = offSpan[i + 1];
                int len = end - start;

                int actualIdx = index < 0 ? len + index : index;
                chosen[i] = (actualIdx >= 0 && actualIdx < len) ? start + actualIdx : -1;
            }

            var result = AllocateForTake(values, chosen);
            if (length > 0)
            {
                values.Take(result, chosen);
            }
            return result;
        }

        public static ISeries GetItem(ListSeries list, int index) => GetItem(list.Offsets, list.Values, index);

        public static ISeries Contains(Int32Series offsets, ISeries values, object element)
        {
            int length = offsets.Length - 1;
            var result = new BooleanSeries(values.Name + "_contains", length);
            var offSpan = offsets.Memory.Span;
            var resMem = result.Memory;

            for (int i = 0; i < length; i++)
            {
                int start = offSpan[i];
                int end = offSpan[i + 1];
                bool found = false;
                for (int j = start; j < end; j++)
                {
                    var val = values.Get(j);
                    if (val != null && val.Equals(element)) { found = true; break; }
                }
                resMem.Span[i] = found;
            }
            return result;
        }

        public static ISeries Contains(ListSeries list, object element) => Contains(list.Offsets, list.Values, element);

        public static ISeries Join(Int32Series offsets, ISeries values, string sep)
        {
            int length = offsets.Length - 1;
            var resultName = values.Name + "_join";
            var offSpan = offsets.Memory.Span;

            var strings = new string?[length];
            for (int i = 0; i < length; i++)
            {
                int start = offSpan[i];
                int end = offSpan[i + 1];
                var listElements = new List<string>();
                for (int j = start; j < end; j++)
                {
                    var val = values.Get(j);
                    if (val != null) listElements.Add(val.ToString()!);
                }
                strings[i] = string.Join(sep, listElements);
            }
            return Utf8StringSeries.FromStrings(resultName, strings);
        }

        public static ISeries Join(ListSeries list, string sep) => Join(list.Offsets, list.Values, sep);

        public static ListSeries Unique(Int32Series offsets, ISeries values)
        {
            int length = offsets.Length - 1;
            var srcOffsets = offsets.Memory.Span;
            var srcIndices = new List<int>();
            var newOffsetData = new int[length + 1];
            newOffsetData[0] = 0;

            for (int i = 0; i < length; i++)
            {
                int start = srcOffsets[i];
                int end = srcOffsets[i + 1];
                var seen = new HashSet<object?>(EqualityComparer<object?>.Default);
                for (int j = start; j < end; j++)
                {
                    var v = values.Get(j);
                    if (seen.Add(v))
                        srcIndices.Add(j);
                }
                newOffsetData[i + 1] = srcIndices.Count;
            }

            var indexArray = srcIndices.ToArray();
            var newValues = AllocateForTake(values, indexArray);
            if (indexArray.Length > 0)
            {
                values.Take(newValues, indexArray);
            }

            var newOffsets = new Int32Series(offsets.Name, newOffsetData);
            return new ListSeries(values.Name, newOffsets, newValues);
        }

        public static ListSeries Unique(ListSeries list) => Unique(list.Offsets, list.Values);

        /// <summary>Sorts each list element in ascending (or descending) order.</summary>
        public static ListSeries Sort(Int32Series offsets, ISeries values, bool descending = false)
        {
            int length = offsets.Length - 1;
            var srcOffsets = offsets.Memory.Span;
            var srcIndices = new List<int>();
            var newOffsetData = new int[length + 1];
            newOffsetData[0] = 0;

            for (int i = 0; i < length; i++)
            {
                int start = srcOffsets[i];
                int end = srcOffsets[i + 1];
                int subLen = end - start;
                var rowEntries = new List<(int idx, object? val)>(subLen);
                for (int j = start; j < end; j++)
                {
                    rowEntries.Add((j, values.Get(j)));
                }
                rowEntries.Sort((a, b) =>
                {
                    if (a.val == null && b.val == null) return 0;
                    if (a.val == null) return descending ? -1 : 1;
                    if (b.val == null) return descending ? 1 : -1;
                    int cmp = Comparer<object>.Default.Compare(a.val, b.val);
                    return descending ? -cmp : cmp;
                });

                for (int j = 0; j < rowEntries.Count; j++)
                {
                    srcIndices.Add(rowEntries[j].val == null ? -1 : rowEntries[j].idx);
                }
                newOffsetData[i + 1] = srcIndices.Count;
            }

            var indexArray = srcIndices.ToArray();
            var newValues = AllocateForTake(values, indexArray);
            if (indexArray.Length > 0)
            {
                values.Take(newValues, indexArray);
            }

            var newOffsets = new Int32Series(offsets.Name, newOffsetData);
            return new ListSeries(values.Name, newOffsets, newValues);
        }

        public static ListSeries Sort(ListSeries list, bool descending = false) => Sort(list.Offsets, list.Values, descending);

        /// <summary>Reverses each list element.</summary>
        public static ListSeries Reverse(Int32Series offsets, ISeries values)
        {
            int length = offsets.Length - 1;
            var srcOffsets = offsets.Memory.Span;
            var srcIndices = new List<int>();
            var newOffsetData = new int[length + 1];
            newOffsetData[0] = 0;

            for (int i = 0; i < length; i++)
            {
                int start = srcOffsets[i];
                int end = srcOffsets[i + 1];
                for (int j = end - 1; j >= start; j--)
                {
                    srcIndices.Add(values.ValidityMask.IsNull(j) ? -1 : j);
                }
                newOffsetData[i + 1] = srcIndices.Count;
            }

            var indexArray = srcIndices.ToArray();
            var newValues = AllocateForTake(values, indexArray);
            if (indexArray.Length > 0)
            {
                values.Take(newValues, indexArray);
            }

            var newOffsets = new Int32Series(offsets.Name, newOffsetData);
            return new ListSeries(values.Name, newOffsets, newValues);
        }

        public static ListSeries Reverse(ListSeries list) => Reverse(list.Offsets, list.Values);

        /// <summary>Applies an expression element-wise to each list, returning a new ListSeries with transformed elements. Equivalent to Python Polars' list.eval().</summary>
        public static ListSeries Eval(ListSeries list, Func<DataFrame, ISeries> evalFunc)
        {
            int length = list.Length;
            var srcOffsets = list.Offsets.Memory.Span;
            var rowResults = new List<ISeries?>(length);
            var newOffsetData = new int[length + 1];
            newOffsetData[0] = 0;
            int totalElements = 0;
            ISeries? templateSeries = null;

            try
            {
                for (int i = 0; i < length; i++)
                {
                    if (list.ValidityMask.IsNull(i))
                    {
                        rowResults.Add(null);
                        newOffsetData[i + 1] = totalElements;
                        continue;
                    }

                    int start = srcOffsets[i];
                    int end = srcOffsets[i + 1];
                    int subLen = end - start;
                    var subIndices = new int[subLen];
                    for (int j = 0; j < subLen; j++)
                    {
                        subIndices[j] = list.Values.ValidityMask.IsNull(start + j) ? -1 : start + j;
                    }

                    using var subValues = AllocateForTake(list.Values, subIndices);
                    if (subLen > 0)
                    {
                        list.Values.Take(subValues, subIndices);
                    }
                    subValues.Rename("element");
                    using var subDf = new DataFrame(new[] { subValues });

                    var result = evalFunc(subDf);
                    rowResults.Add(result);
                    if (templateSeries == null && result.Length > 0)
                        templateSeries = result;
                    totalElements = checked(totalElements + result.Length);
                    newOffsetData[i + 1] = totalElements;
                }

                ISeries newValues;
                if (templateSeries is Utf8StringSeries)
                {
                    var strings = new string?[totalElements];
                    int pos = 0;
                    foreach (var row in rowResults)
                    {
                        if (row == null) continue;
                        var u8Row = (Utf8StringSeries)row;
                        for (int j = 0; j < u8Row.Length; j++)
                        {
                            strings[pos++] = u8Row.ValidityMask.IsNull(j) ? null : u8Row.GetString(j);
                        }
                    }
                    newValues = Utf8StringSeries.FromStrings(list.Values.Name, strings);
                }
                else if (templateSeries is BinarySeries)
                {
                    int totalBytes = 0;
                    foreach (var row in rowResults)
                    {
                        if (row is BinarySeries bRow)
                        {
                            for (int j = 0; j < bRow.Length; j++)
                            {
                                if (!bRow.ValidityMask.IsNull(j))
                                    totalBytes = checked(totalBytes + bRow.GetSpan(j).Length);
                            }
                        }
                    }
                    var newBin = new BinarySeries(list.Values.Name, totalElements, totalBytes);
                    int pos = 0;
                    foreach (var row in rowResults)
                    {
                        if (row == null) continue;
                        var bRow = (BinarySeries)row;
                        for (int j = 0; j < bRow.Length; j++)
                        {
                            bRow.Take(newBin, j, pos++);
                        }
                    }
                    newValues = newBin;
                }
                else
                {
                    var baseTemplate = templateSeries ?? list.Values;
                    newValues = baseTemplate.CloneEmpty(totalElements);
                    newValues.Rename(list.Values.Name);
                    int pos = 0;
                    foreach (var row in rowResults)
                    {
                        if (row == null) continue;
                        for (int j = 0; j < row.Length; j++)
                        {
                            if (row.ValidityMask.IsNull(j))
                                newValues.ValidityMask.SetNull(pos);
                            else
                                row.Take(newValues, j, pos);
                            pos++;
                        }
                    }
                }

                var newOffsets = new Int32Series(list.Offsets.Name, newOffsetData);
                return new ListSeries(list.Name, newOffsets, newValues);
            }
            finally
            {
                foreach (var r in rowResults)
                {
                    r?.Dispose();
                }
            }
        }

        /// <summary>Returns the index of the minimum value in each list element.</summary>
        public static ISeries ArgMin(Int32Series offsets, ISeries values)
        {
            int length = offsets.Length - 1;
            var result = new Int32Series(values.Name + "_arg_min", length);
            var offsetsMemory = offsets.Memory;
            var mask = result.ValidityMask;
            var resMem = result.Memory;
            for (int i = 0; i < length; i++)
            {
                var offSpanLocal = offsetsMemory.Span;
                int start = offSpanLocal[i];
                int end = offSpanLocal[i + 1];
                int minIdx = -1;
                object? min = null;
                for (int j = start; j < end; j++)
                {
                    var val = values.Get(j);
                    if (val == null) continue;
                    if (min == null || ((IComparable)val).CompareTo(min) < 0) { min = val; minIdx = j - start; }
                }
                if (minIdx != -1) resMem.Span[i] = minIdx;
                else mask.SetNull(i);
            }
            return result;
        }

        public static ISeries ArgMin(ListSeries list) => ArgMin(list.Offsets, list.Values);

        /// <summary>Returns the index of the maximum value in each list element.</summary>
        public static ISeries ArgMax(Int32Series offsets, ISeries values)
        {
            int length = offsets.Length - 1;
            var result = new Int32Series(values.Name + "_arg_max", length);
            var offsetsMemory = offsets.Memory;
            var mask = result.ValidityMask;
            var resMem = result.Memory;
            for (int i = 0; i < length; i++)
            {
                var offSpanLocal = offsetsMemory.Span;
                int start = offSpanLocal[i];
                int end = offSpanLocal[i + 1];
                int maxIdx = -1;
                object? max = null;
                for (int j = start; j < end; j++)
                {
                    var val = values.Get(j);
                    if (val == null) continue;
                    if (max == null || ((IComparable)val).CompareTo(max) > 0) { max = val; maxIdx = j - start; }
                }
                if (maxIdx != -1) resMem.Span[i] = maxIdx;
                else mask.SetNull(i);
            }
            return result;
        }

        public static ISeries ArgMax(ListSeries list) => ArgMax(list.Offsets, list.Values);

        /// <summary>Computes the n-th order discrete difference for each list element.</summary>
        public static ListSeries Diff(Int32Series offsets, ISeries values, int n)
        {
            int length = offsets.Length - 1;
            var srcOffsets = offsets.Memory.Span;
            var diffRows = new List<List<double?>>(length);
            int total = 0;

            for (int i = 0; i < length; i++)
            {
                int start = srcOffsets[i];
                int end = srcOffsets[i + 1];
                int subLen = end - start;
                var elements = new object?[subLen];
                for (int j = 0; j < subLen; j++)
                    elements[j] = values.Get(start + j);

                var diffed = new List<double?>(subLen);
                for (int j = 0; j < subLen; j++)
                {
                    int prevIdx = j - n;
                    if (prevIdx < 0 || prevIdx >= subLen)
                    {
                        diffed.Add(null);
                    }
                    else
                    {
                        var prev = elements[prevIdx];
                        var curr = elements[j];
                        if (prev == null || curr == null) diffed.Add(null);
                        else diffed.Add(Convert.ToDouble(curr) - Convert.ToDouble(prev));
                    }
                }
                total = checked(total + diffed.Count);
                diffRows.Add(diffed);
            }

            var newValues = new Float64Series(values.Name + "_diff", total);
            var newOffsetData = new int[length + 1];
            newOffsetData[0] = 0;

            int pos = 0;
            for (int i = 0; i < length; i++)
            {
                foreach (var elem in diffRows[i])
                {
                    if (elem.HasValue)
                        newValues.Memory.Span[pos] = elem.Value;
                    else
                        newValues.ValidityMask.SetNull(pos);
                    pos++;
                }
                newOffsetData[i + 1] = pos;
            }

            var newOffsets = new Int32Series(offsets.Name, newOffsetData);
            return new ListSeries(values.Name, newOffsets, newValues);
        }

        public static ListSeries Diff(ListSeries list, int n) => Diff(list.Offsets, list.Values, n);

        /// <summary>Shifts values within each list element by n positions.</summary>
        public static ListSeries Shift(Int32Series offsets, ISeries values, int n)
        {
            int length = offsets.Length - 1;
            var srcOffsets = offsets.Memory.Span;
            var srcIndices = new List<int>();
            var newOffsetData = new int[length + 1];
            newOffsetData[0] = 0;

            for (int i = 0; i < length; i++)
            {
                int start = srcOffsets[i];
                int end = srcOffsets[i + 1];
                int subLen = end - start;

                for (int j = 0; j < subLen; j++)
                {
                    long srcIdx = (long)j - n;
                    if (srcIdx < 0 || srcIdx >= subLen)
                    {
                        srcIndices.Add(-1);
                    }
                    else
                    {
                        int absIdx = start + (int)srcIdx;
                        srcIndices.Add(values.ValidityMask.IsNull(absIdx) ? -1 : absIdx);
                    }
                }
                newOffsetData[i + 1] = srcIndices.Count;
            }

            var indexArray = srcIndices.ToArray();
            var newValues = AllocateForTake(values, indexArray);
            if (indexArray.Length > 0)
            {
                values.Take(newValues, indexArray);
            }

            var newOffsets = new Int32Series(offsets.Name, newOffsetData);
            return new ListSeries(values.Name, newOffsets, newValues);
        }

        public static ListSeries Shift(ListSeries list, int n) => Shift(list.Offsets, list.Values, n);

        /// <summary>Slices each list element. Supports negative offset.</summary>
        public static ListSeries Slice(Int32Series offsets, ISeries values, int offset, int? length)
        {
            int len = offsets.Length - 1;
            var srcOffsets = offsets.Memory.Span;
            var srcIndices = new List<int>();
            var newOffsetData = new int[len + 1];
            newOffsetData[0] = 0;

            for (int i = 0; i < len; i++)
            {
                int start = srcOffsets[i];
                int end = srcOffsets[i + 1];
                int subLen = end - start;

                long rawOffset = offset < 0 ? (long)subLen + offset : offset;
                int actualOffset = (int)Math.Clamp(rawOffset, 0L, subLen);

                int remaining = subLen - actualOffset;
                int actualLength = length.HasValue ? Math.Max(0, length.Value) : remaining;
                if (actualLength > remaining)
                    actualLength = remaining;

                for (int j = 0; j < actualLength; j++)
                {
                    int absIdx = start + actualOffset + j;
                    srcIndices.Add(values.ValidityMask.IsNull(absIdx) ? -1 : absIdx);
                }
                newOffsetData[i + 1] = srcIndices.Count;
            }

            var indexArray = srcIndices.ToArray();
            var newValues = AllocateForTake(values, indexArray);
            if (indexArray.Length > 0)
            {
                values.Take(newValues, indexArray);
            }

            var newOffsets = new Int32Series(offsets.Name, newOffsetData);
            return new ListSeries(values.Name, newOffsets, newValues);
        }

        public static ListSeries Slice(ListSeries list, int offset, int? length) => Slice(list.Offsets, list.Values, offset, length);
    }
}
