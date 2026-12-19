using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using Glacier.Polaris.Data;

namespace Glacier.Polaris.Compute
{
    /// <summary>
    /// Prefix short-circuiting compute kernels for 16-byte German-style <see cref="Utf8ViewSeries"/>.
    /// Rejects non-matching rows in a single register comparison without dereferencing out-of-line buffers.
    /// </summary>
    public static class StringViewKernels
    {
        /// <summary>Exact UTF-8 equality against <paramref name="target"/> using 8-byte (Length+Prefix) short-circuiting.</summary>
        public static void Equals(Utf8ViewSeries column, ReadOnlySpan<byte> target, Span<bool> results)
        {
            ArgumentNullException.ThrowIfNull(column);
            if (results.Length < column.Length)
                throw new ArgumentException("Results span must be at least as long as column length.", nameof(results));

            int len = column.Length;
            var views = column.Views;
            var buffers = column.DataBuffers;
            var mask = column.ValidityMask;

            int targetLen = target.Length;
            uint targetPrefix = StringView16.ReadPrefix(target);
            ulong targetLo64 = (uint)targetLen | ((ulong)targetPrefix << 32);

            if (targetLen <= StringView16.InlineCapacity)
            {
                var targetView = StringView16.FromInline(target);
                ulong targetHi64 = targetView.Hi64;
                if (!mask.HasNulls)
                {
                    for (int i = 0; i < len; i++)
                    {
                        ref readonly var v = ref views[i];
                        results[i] = v.Lo64 == targetLo64 && v.Hi64 == targetHi64;
                    }
                }
                else
                {
                    for (int i = 0; i < len; i++)
                    {
                        if (mask.IsNull(i)) { results[i] = false; continue; }
                        ref readonly var v = ref views[i];
                        results[i] = v.Lo64 == targetLo64 && v.Hi64 == targetHi64;
                    }
                }
                return;
            }

            // Out-of-line target (> 12 bytes): short-circuit on Length + 4-byte Prefix before buffer dereference.
            for (int i = 0; i < len; i++)
            {
                if (mask.IsNull(i)) { results[i] = false; continue; }
                ref readonly var v = ref views[i];
                if (v.Lo64 != targetLo64) { results[i] = false; continue; }
                results[i] = StringView16.ResolveSpan(in v, buffers).SequenceEqual(target);
            }
        }

        /// <summary>UTF-8 prefix match against <paramref name="prefix"/> using a masked 4-byte prefix short-circuit.</summary>
        public static void StartsWith(Utf8ViewSeries column, ReadOnlySpan<byte> prefix, Span<bool> results)
        {
            ArgumentNullException.ThrowIfNull(column);
            if (results.Length < column.Length)
                throw new ArgumentException("Results span must be at least as long as column length.", nameof(results));

            int len = column.Length;
            var views = column.Views;
            var buffers = column.DataBuffers;
            var mask = column.ValidityMask;

            int prefixLen = prefix.Length;
            if (prefixLen == 0)
            {
                for (int i = 0; i < len; i++) results[i] = mask.IsValid(i);
                return;
            }

            uint targetPrefix = StringView16.ReadPrefix(prefix);
            uint prefixMask = prefixLen >= 4 ? uint.MaxValue : ((1u << (prefixLen * 8)) - 1u);

            for (int i = 0; i < len; i++)
            {
                if (mask.IsNull(i)) { results[i] = false; continue; }
                ref readonly var v = ref views[i];
                if (v.Length < prefixLen) { results[i] = false; continue; }
                if ((v.Prefix & prefixMask) != targetPrefix) { results[i] = false; continue; }
                if (prefixLen <= 4) { results[i] = true; continue; }

                results[i] = StringView16.ResolveSpan(in v, buffers).StartsWith(prefix);
            }
        }

        /// <summary>UTF-8 suffix match against <paramref name="suffix"/> using length and inline descriptor short-circuiting.</summary>
        public static void EndsWith(Utf8ViewSeries column, ReadOnlySpan<byte> suffix, Span<bool> results)
        {
            ArgumentNullException.ThrowIfNull(column);
            if (results.Length < column.Length)
                throw new ArgumentException("Results span must be at least as long as column length.", nameof(results));

            int len = column.Length;
            var views = column.Views;
            var buffers = column.DataBuffers;
            var mask = column.ValidityMask;

            int suffixLen = suffix.Length;
            if (suffixLen == 0)
            {
                for (int i = 0; i < len; i++) results[i] = mask.IsValid(i);
                return;
            }

            uint targetPrefix = StringView16.ReadPrefix(suffix);
            ulong targetLo64 = (uint)suffixLen | ((ulong)targetPrefix << 32);
            bool isInline = suffixLen <= StringView16.InlineCapacity;
            ulong targetHi64 = isInline ? StringView16.FromInline(suffix).Hi64 : 0UL;

            for (int i = 0; i < len; i++)
            {
                if (mask.IsNull(i)) { results[i] = false; continue; }
                ref readonly var v = ref views[i];
                if (v.Length < suffixLen) { results[i] = false; continue; }
                if (v.Length == suffixLen)
                {
                    if (v.Lo64 != targetLo64) { results[i] = false; continue; }
                    results[i] = isInline ? v.Hi64 == targetHi64 : StringView16.ResolveSpan(in v, buffers).SequenceEqual(suffix);
                    continue;
                }

                results[i] = StringView16.ResolveSpan(in v, buffers).EndsWith(suffix);
            }
        }

        /// <summary>UTF-8 substring match against <paramref name="needle"/> using length and inline descriptor short-circuiting.</summary>
        public static void Contains(Utf8ViewSeries column, ReadOnlySpan<byte> needle, Span<bool> results)
        {
            ArgumentNullException.ThrowIfNull(column);
            if (results.Length < column.Length)
                throw new ArgumentException("Results span must be at least as long as column length.", nameof(results));

            int len = column.Length;
            var views = column.Views;
            var buffers = column.DataBuffers;
            var mask = column.ValidityMask;

            int needleLen = needle.Length;
            if (needleLen == 0)
            {
                for (int i = 0; i < len; i++) results[i] = mask.IsValid(i);
                return;
            }

            uint targetPrefix = StringView16.ReadPrefix(needle);
            ulong targetLo64 = (uint)needleLen | ((ulong)targetPrefix << 32);
            bool isInline = needleLen <= StringView16.InlineCapacity;
            ulong targetHi64 = isInline ? StringView16.FromInline(needle).Hi64 : 0UL;

            for (int i = 0; i < len; i++)
            {
                if (mask.IsNull(i)) { results[i] = false; continue; }
                ref readonly var v = ref views[i];
                if (v.Length < needleLen) { results[i] = false; continue; }
                if (v.Length == needleLen)
                {
                    if (v.Lo64 != targetLo64) { results[i] = false; continue; }
                    results[i] = isInline ? v.Hi64 == targetHi64 : StringView16.ResolveSpan(in v, buffers).SequenceEqual(needle);
                    continue;
                }

                results[i] = StringView16.ResolveSpan(in v, buffers).IndexOf(needle) >= 0;
            }
        }

        /// <summary>Returns a <see cref="BooleanSeries"/> prefix match result preserving null entries.</summary>
        public static BooleanSeries StartsWithSeries(Utf8ViewSeries column, ReadOnlySpan<byte> prefix)
        {
            ArgumentNullException.ThrowIfNull(column);
            var result = new BooleanSeries(column.Name + "_startswith", column.Length);
            StartsWith(column, prefix, result.Memory.Span);
            if (column.ValidityMask.HasNulls)
                result.ValidityMask.CopyFrom(column.ValidityMask);
            return result;
        }

        /// <summary>Returns a <see cref="BooleanSeries"/> suffix match result preserving null entries.</summary>
        public static BooleanSeries EndsWithSeries(Utf8ViewSeries column, ReadOnlySpan<byte> suffix)
        {
            ArgumentNullException.ThrowIfNull(column);
            var result = new BooleanSeries(column.Name + "_endswith", column.Length);
            EndsWith(column, suffix, result.Memory.Span);
            if (column.ValidityMask.HasNulls)
                result.ValidityMask.CopyFrom(column.ValidityMask);
            return result;
        }

        /// <summary>Returns a <see cref="BooleanSeries"/> substring match result preserving null entries.</summary>
        public static BooleanSeries ContainsSeries(Utf8ViewSeries column, ReadOnlySpan<byte> needle)
        {
            ArgumentNullException.ThrowIfNull(column);
            var result = new BooleanSeries(column.Name + "_contains", column.Length);
            Contains(column, needle, result.Memory.Span);
            if (column.ValidityMask.HasNulls)
                result.ValidityMask.CopyFrom(column.ValidityMask);
            return result;
        }

        /// <summary>Returns UTF-8 byte lengths directly from <see cref="StringView16.Length"/> with zero buffer dereferences.</summary>
        public static Int32Series Lengths(Utf8ViewSeries column)
        {
            ArgumentNullException.ThrowIfNull(column);
            int len = column.Length;
            var result = new Int32Series(column.Name + "_len", len);
            var views = column.Views;
            var dst = result.Memory.Span;
            var mask = column.ValidityMask;

            if (!mask.HasNulls)
            {
                for (int i = 0; i < len; i++)
                    dst[i] = views[i].Length;
            }
            else
            {
                var resMask = result.ValidityMask;
                for (int i = 0; i < len; i++)
                {
                    if (mask.IsNull(i))
                    {
                        dst[i] = 0;
                        resMask.SetNull(i);
                    }
                    else
                    {
                        dst[i] = views[i].Length;
                    }
                }
            }
            return result;
        }

        /// <summary>Scalar UTF-8 comparison with Kleene null propagation and 4-byte prefix / 8-byte Lo64 short-circuiting.</summary>
        public static BooleanSeries CompareScalar(Utf8ViewSeries left, ReadOnlySpan<byte> rightUtf8, FilterOperation op)
        {
            ArgumentNullException.ThrowIfNull(left);
            int len = left.Length;
            var result = new BooleanSeries(left.Name + "_cmp", len);
            var views = left.Views;
            var buffers = left.DataBuffers;
            var lMask = left.ValidityMask;
            var resSpan = result.Memory.Span;
            var resMask = result.ValidityMask;

            int rightLen = rightUtf8.Length;
            uint rightPrefix = StringView16.ReadPrefix(rightUtf8);
            ulong rightLo64 = (uint)rightLen | ((ulong)rightPrefix << 32);

            if (op == FilterOperation.Equal || op == FilterOperation.NotEqual)
            {
                bool negate = op == FilterOperation.NotEqual;
                if (rightLen <= StringView16.InlineCapacity)
                {
                    ulong rightHi64 = StringView16.FromInline(rightUtf8).Hi64;
                    if (!lMask.HasNulls)
                    {
                        for (int i = 0; i < len; i++)
                        {
                            ref readonly var v = ref views[i];
                            bool eq = v.Lo64 == rightLo64 && v.Hi64 == rightHi64;
                            resSpan[i] = negate ? !eq : eq;
                        }
                    }
                    else
                    {
                        for (int i = 0; i < len; i++)
                        {
                            if (lMask.IsNull(i)) { resMask.SetNull(i); continue; }
                            ref readonly var v = ref views[i];
                            bool eq = v.Lo64 == rightLo64 && v.Hi64 == rightHi64;
                            resSpan[i] = negate ? !eq : eq;
                        }
                    }
                }
                else
                {
                    for (int i = 0; i < len; i++)
                    {
                        if (lMask.IsNull(i)) { resMask.SetNull(i); continue; }
                        ref readonly var v = ref views[i];
                        bool eq = v.Lo64 == rightLo64 && StringView16.ResolveSpan(in v, buffers).SequenceEqual(rightUtf8);
                        resSpan[i] = negate ? !eq : eq;
                    }
                }
                return result;
            }

            uint rightSortable = BitConverter.IsLittleEndian ? BinaryPrimitives.ReverseEndianness(rightPrefix) : rightPrefix;
            for (int i = 0; i < len; i++)
            {
                if (lMask.IsNull(i)) { resMask.SetNull(i); continue; }
                ref readonly var v = ref views[i];
                uint ap = v.GetSortablePrefix();
                int cmp;
                if (ap != rightSortable)
                {
                    cmp = ap < rightSortable ? -1 : 1;
                }
                else if (Math.Min(v.Length, rightLen) <= 4)
                {
                    cmp = v.Length.CompareTo(rightLen);
                }
                else
                {
                    cmp = StringView16.ResolveSpan(in v, buffers).SequenceCompareTo(rightUtf8);
                }

                resSpan[i] = EvaluateOrderedOp(cmp, op);
            }
            return result;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool EvaluateOrderedOp(int cmp, FilterOperation op) => op switch
        {
            FilterOperation.Equal => cmp == 0,
            FilterOperation.NotEqual => cmp != 0,
            FilterOperation.GreaterThan => cmp > 0,
            FilterOperation.GreaterThanOrEqual => cmp >= 0,
            FilterOperation.LessThan => cmp < 0,
            FilterOperation.LessThanOrEqual => cmp <= 0,
            _ => false
        };

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static FilterOperation FlipComparisonOp(FilterOperation op) => op switch
        {
            FilterOperation.GreaterThan => FilterOperation.LessThan,
            FilterOperation.GreaterThanOrEqual => FilterOperation.LessThanOrEqual,
            FilterOperation.LessThan => FilterOperation.GreaterThan,
            FilterOperation.LessThanOrEqual => FilterOperation.GreaterThanOrEqual,
            _ => op
        };

        /// <summary>Element-wise UTF-8 comparison with Kleene null propagation, scalar broadcast, and prefix short-circuiting.</summary>
        public static BooleanSeries Compare(Utf8ViewSeries left, Utf8ViewSeries right, FilterOperation op)
        {
            ArgumentNullException.ThrowIfNull(left);
            ArgumentNullException.ThrowIfNull(right);

            if (right.Length == 1 && left.Length != 1)
            {
                if (right.ValidityMask.IsNull(0))
                {
                    var nullRes = new BooleanSeries(left.Name + "_cmp", left.Length);
                    nullRes.ValidityMask.SetAllNull();
                    return nullRes;
                }
                return CompareScalar(left, right.GetSpan(0), op);
            }

            if (left.Length == 1 && right.Length != 1)
            {
                if (left.ValidityMask.IsNull(0))
                {
                    var nullRes = new BooleanSeries(left.Name + "_cmp", right.Length);
                    nullRes.ValidityMask.SetAllNull();
                    return nullRes;
                }
                var flipped = CompareScalar(right, left.GetSpan(0), FlipComparisonOp(op));
                flipped.Rename(left.Name + "_cmp");
                return flipped;
            }

            if (left.Length != right.Length)
                throw new ArgumentException("Left and right Utf8ViewSeries must have equal lengths.", nameof(right));

            int len = left.Length;
            var result = new BooleanSeries(left.Name + "_cmp", len);
            var lViews = left.Views;
            var rViews = right.Views;
            var lBufs = left.DataBuffers;
            var rBufs = right.DataBuffers;
            var lMask = left.ValidityMask;
            var rMask = right.ValidityMask;
            var resSpan = result.Memory.Span;
            var resMask = result.ValidityMask;

            for (int i = 0; i < len; i++)
            {
                if (lMask.IsNull(i) || rMask.IsNull(i))
                {
                    resMask.SetNull(i);
                    continue;
                }

                if (op == FilterOperation.Equal)
                {
                    resSpan[i] = StringView16.Equals(in lViews[i], lBufs, in rViews[i], rBufs);
                }
                else if (op == FilterOperation.NotEqual)
                {
                    resSpan[i] = !StringView16.Equals(in lViews[i], lBufs, in rViews[i], rBufs);
                }
                else
                {
                    int cmp = StringView16.Compare(in lViews[i], lBufs, in rViews[i], rBufs);
                    resSpan[i] = EvaluateOrderedOp(cmp, op);
                }
            }
            return result;
        }

        /// <summary>Compares a <see cref="Utf8ViewSeries"/> against a <see cref="Utf8StringSeries"/> with scalar broadcast and prefix short-circuiting.</summary>
        public static BooleanSeries CompareMixed(Utf8ViewSeries left, Utf8StringSeries right, FilterOperation op)
        {
            ArgumentNullException.ThrowIfNull(left);
            ArgumentNullException.ThrowIfNull(right);

            if (right.Length == 1 && left.Length != 1)
            {
                if (right.ValidityMask.IsNull(0))
                {
                    var nullRes = new BooleanSeries(left.Name + "_cmp", left.Length);
                    nullRes.ValidityMask.SetAllNull();
                    return nullRes;
                }
                return CompareScalar(left, right.GetStringSpan(0), op);
            }

            bool leftScalar = left.Length == 1 && right.Length != 1;
            if (!leftScalar && left.Length != right.Length)
                throw new ArgumentException("Left and right string series must have equal lengths.", nameof(right));

            int len = Math.Max(left.Length, right.Length);
            var result = new BooleanSeries(left.Name + "_cmp", len);
            var lViews = left.Views;
            var lBufs = left.DataBuffers;
            var lMask = left.ValidityMask;
            var rMask = right.ValidityMask;
            var resSpan = result.Memory.Span;
            var resMask = result.ValidityMask;

            if (leftScalar && lMask.IsNull(0))
            {
                resMask.SetAllNull();
                return result;
            }

            for (int i = 0; i < len; i++)
            {
                int li = leftScalar ? 0 : i;
                if (lMask.IsNull(li) || rMask.IsNull(i))
                {
                    resMask.SetNull(i);
                    continue;
                }

                ref readonly var lv = ref lViews[li];
                ReadOnlySpan<byte> rSpan = right.GetStringSpan(i);
                uint rp = StringView16.ReadPrefix(rSpan);

                if (op == FilterOperation.Equal || op == FilterOperation.NotEqual)
                {
                    bool eq = lv.Length == rSpan.Length &&
                              lv.Prefix == rp &&
                              StringView16.ResolveSpan(in lv, lBufs).SequenceEqual(rSpan);
                    resSpan[i] = op == FilterOperation.NotEqual ? !eq : eq;
                }
                else
                {
                    uint lSort = lv.GetSortablePrefix();
                    uint rSort = BitConverter.IsLittleEndian ? BinaryPrimitives.ReverseEndianness(rp) : rp;
                    int cmp;
                    if (lSort != rSort)
                        cmp = lSort < rSort ? -1 : 1;
                    else if (Math.Min(lv.Length, rSpan.Length) <= 4)
                        cmp = lv.Length.CompareTo(rSpan.Length);
                    else
                        cmp = StringView16.ResolveSpan(in lv, lBufs).SequenceCompareTo(rSpan);

                    resSpan[i] = EvaluateOrderedOp(cmp, op);
                }
            }
            return result;
        }

        /// <summary>Compares a <see cref="Utf8StringSeries"/> against a <see cref="Utf8ViewSeries"/> with scalar broadcast and prefix short-circuiting.</summary>
        public static BooleanSeries CompareMixed(Utf8StringSeries left, Utf8ViewSeries right, FilterOperation op)
        {
            var res = CompareMixed(right, left, FlipComparisonOp(op));
            res.Rename(left.Name + "_cmp");
            return res;
        }

        /// <summary>Filters a <see cref="Utf8ViewSeries"/> by copying only matching 16-byte <see cref="StringView16"/> descriptors.</summary>
        public static Utf8ViewSeries Filter(Utf8ViewSeries column, ReadOnlySpan<bool> mask)
        {
            ArgumentNullException.ThrowIfNull(column);
            if (mask.Length < column.Length)
                throw new ArgumentException("Filter mask must be at least as long as column length.", nameof(mask));

            int len = column.Length;
            int kept = 0;
            for (int i = 0; i < len; i++)
            {
                if (mask[i]) kept++;
            }

            if (kept == 0)
                return new Utf8ViewSeries(column.Name, 0);

            int[] indices = new int[kept];
            int pos = 0;
            for (int i = 0; i < len; i++)
            {
                if (mask[i]) indices[pos++] = i;
            }
            return column.TakeView(indices);
        }

        /// <summary>Returns sorted row indices using 4-byte prefix short-circuiting <see cref="StringView16.Compare"/> (nulls last).</summary>
        public static int[] ArgSort(Utf8ViewSeries column, bool descending = false)
        {
            ArgumentNullException.ThrowIfNull(column);
            int len = column.Length;
            if (len == 0) return Array.Empty<int>();

            int[] indices = new int[len];
            for (int i = 0; i < len; i++) indices[i] = i;

            var viewsMem = column.ViewsMemory;
            var buffers = column.DataBuffers.ToArray();
            var validity = column.ValidityMask;

            Array.Sort(indices, (a, b) =>
            {
                bool na = validity.IsNull(a);
                bool nb = validity.IsNull(b);
                if (na && nb) return a.CompareTo(b);
                if (na) return 1;  // nulls last
                if (nb) return -1;

                var vs = viewsMem.Span;
                int cmp = StringView16.Compare(in vs[a], buffers, in vs[b], buffers);
                if (cmp != 0) return descending ? -cmp : cmp;
                return a.CompareTo(b);
            });

            return indices;
        }
    }
}
