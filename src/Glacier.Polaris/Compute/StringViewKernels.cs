using System;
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

        /// <summary>Element-wise UTF-8 comparison with Kleene null propagation and prefix short-circuiting.</summary>
        public static BooleanSeries Compare(Utf8ViewSeries left, Utf8ViewSeries right, FilterOperation op)
        {
            ArgumentNullException.ThrowIfNull(left);
            ArgumentNullException.ThrowIfNull(right);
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
                    resSpan[i] = op switch
                    {
                        FilterOperation.GreaterThan => cmp > 0,
                        FilterOperation.GreaterThanOrEqual => cmp >= 0,
                        FilterOperation.LessThan => cmp < 0,
                        FilterOperation.LessThanOrEqual => cmp <= 0,
                        _ => false
                    };
                }
            }
            return result;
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
