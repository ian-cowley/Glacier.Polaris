using System;
using System.Buffers;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using Glacier.Formats.Arrow;
using Glacier.Polaris.Memory;

namespace Glacier.Polaris.Data
{
    /// <summary>
    /// Columnar UTF-8 string series backed by 16-byte Umbra/German-style <see cref="StringView16"/> descriptors
    /// and immutable chunked UTF-8 byte buffers for out-of-line strings (&gt; 12 bytes).
    /// </summary>
    public sealed class Utf8ViewSeries : ISeries
    {
        public string Name { get; private set; }
        public void Rename(string name) => Name = name;
        public Type DataType => typeof(string);
        public int Length { get; }

        private readonly IMemoryOwner<StringView16> _views;
        private byte[][] _buffers;
        private readonly ValidityMask _validityMask;
        private int _disposed;

        public ValidityMask ValidityMask
        {
            get
            {
                ObjectDisposedException.ThrowIf(_disposed != 0, this);
                return _validityMask;
            }
        }

        public ReadOnlySpan<StringView16> Views
        {
            get
            {
                ObjectDisposedException.ThrowIf(_disposed != 0, this);
                return _views.Memory.Span.Slice(0, Length);
            }
        }

        public Memory<StringView16> ViewsMemory
        {
            get
            {
                ObjectDisposedException.ThrowIf(_disposed != 0, this);
                return _views.Memory.Slice(0, Length);
            }
        }

        public ReadOnlySpan<byte[]> DataBuffers
        {
            get
            {
                ObjectDisposedException.ThrowIf(_disposed != 0, this);
                return _buffers;
            }
        }

        public Utf8ViewSeries(string name, int length)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(length);
            Name = name;
            Length = length;
            _views = new MemoryOwnerColumn<StringView16>(length, clear: true);
            _buffers = Array.Empty<byte[]>();
            _validityMask = new ValidityMask(length);
        }

        internal Utf8ViewSeries(string name, int length, IMemoryOwner<StringView16> views, byte[][] buffers, ValidityMask validityMask)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(length);
            Name = name;
            Length = length;
            _views = views;
            _buffers = buffers;
            _validityMask = validityMask;
        }

        /// <summary>Constructs a <see cref="Utf8ViewSeries"/> from managed strings, inlining all &lt;= 12 UTF-8 byte values.</summary>
        public static Utf8ViewSeries FromStrings(string name, string?[] values)
        {
            ArgumentNullException.ThrowIfNull(values);
            int len = values.Length;
            var viewsOwner = new MemoryOwnerColumn<StringView16>(len, clear: true);
            var views = viewsOwner.Memory.Span;
            var mask = new ValidityMask(len);

            long outlineBytes = 0;
            for (int i = 0; i < len; i++)
            {
                string? s = values[i];
                if (s == null) continue;
                int byteLen = Encoding.UTF8.GetByteCount(s);
                if (byteLen > StringView16.InlineCapacity)
                    outlineBytes = checked(outlineBytes + byteLen);
            }

            if (outlineBytes > Array.MaxLength)
            {
                viewsOwner.Dispose();
                throw new InvalidOperationException("Total out-of-line UTF-8 bytes exceed maximum single array size.");
            }

            byte[] outlineBuf = outlineBytes > 0 ? new byte[(int)outlineBytes] : Array.Empty<byte>();
            Span<byte> inlineScratch = stackalloc byte[StringView16.InlineCapacity];
            int cursor = 0;

            for (int i = 0; i < len; i++)
            {
                string? s = values[i];
                if (s == null)
                {
                    mask.SetNull(i);
                    continue;
                }

                int byteLen = Encoding.UTF8.GetByteCount(s);
                if (byteLen <= StringView16.InlineCapacity)
                {
                    int written = Encoding.UTF8.GetBytes(s.AsSpan(), inlineScratch);
                    views[i] = StringView16.FromInline(inlineScratch.Slice(0, written));
                }
                else
                {
                    int written = Encoding.UTF8.GetBytes(s.AsSpan(), outlineBuf.AsSpan(cursor, byteLen));
                    uint prefix = StringView16.ReadPrefix(outlineBuf.AsSpan(cursor, written));
                    views[i] = StringView16.FromOutline(written, prefix, 0, cursor);
                    cursor += written;
                }
            }

            var buffers = outlineBuf.Length > 0 ? new[] { outlineBuf } : Array.Empty<byte[]>();
            return new Utf8ViewSeries(name, len, viewsOwner, buffers, mask);
        }

        /// <summary>Creates an independently owned <see cref="Utf8ViewSeries"/> copied from a <see cref="Utf8StringSeries"/>.</summary>
        public static Utf8ViewSeries FromUtf8Series(Utf8StringSeries source)
        {
            ArgumentNullException.ThrowIfNull(source);
            int len = source.Length;
            var viewsOwner = new MemoryOwnerColumn<StringView16>(len, clear: true);
            var views = viewsOwner.Memory.Span;
            var mask = new ValidityMask(len);
            if (source.ValidityMask.HasNulls)
                mask.CopyFrom(source.ValidityMask);

            long outlineBytes = 0;
            for (int i = 0; i < len; i++)
            {
                if (source.ValidityMask.IsNull(i)) continue;
                int bl = source.GetStringSpan(i).Length;
                if (bl > StringView16.InlineCapacity)
                    outlineBytes = checked(outlineBytes + bl);
            }

            if (outlineBytes > Array.MaxLength)
            {
                viewsOwner.Dispose();
                throw new InvalidOperationException("Total out-of-line UTF-8 bytes exceed maximum single array size.");
            }

            byte[] outlineBuf = outlineBytes > 0 ? new byte[(int)outlineBytes] : Array.Empty<byte>();
            int cursor = 0;

            for (int i = 0; i < len; i++)
            {
                if (source.ValidityMask.IsNull(i)) continue;
                ReadOnlySpan<byte> span = source.GetStringSpan(i);
                if (span.Length <= StringView16.InlineCapacity)
                {
                    views[i] = StringView16.FromInline(span);
                }
                else
                {
                    span.CopyTo(outlineBuf.AsSpan(cursor, span.Length));
                    uint prefix = StringView16.ReadPrefix(span);
                    views[i] = StringView16.FromOutline(span.Length, prefix, 0, cursor);
                    cursor += span.Length;
                }
            }

            var buffers = outlineBuf.Length > 0 ? new[] { outlineBuf } : Array.Empty<byte[]>();
            return new Utf8ViewSeries(source.Name, len, viewsOwner, buffers, mask);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ReadOnlySpan<byte> GetSpan(int i)
        {
            ObjectDisposedException.ThrowIf(_disposed != 0, this);
            if ((uint)i >= (uint)Length) throw new ArgumentOutOfRangeException(nameof(i));
            if (_validityMask.IsNull(i)) return ReadOnlySpan<byte>.Empty;
            return StringView16.ResolveSpan(in _views.Memory.Span[i], _buffers);
        }

        public string? GetString(int i)
        {
            ObjectDisposedException.ThrowIf(_disposed != 0, this);
            if ((uint)i >= (uint)Length) throw new ArgumentOutOfRangeException(nameof(i));
            if (_validityMask.IsNull(i)) return null;
            return Encoding.UTF8.GetString(StringView16.ResolveSpan(in _views.Memory.Span[i], _buffers));
        }

        public object? Get(int i) => GetString(i);

        public ISeries CloneEmpty(int length)
        {
            ObjectDisposedException.ThrowIf(_disposed != 0, this);
            return new Utf8ViewSeries(Name, length);
        }

        public Utf8ViewSeries TakeView(ReadOnlySpan<int> indices)
        {
            ObjectDisposedException.ThrowIf(_disposed != 0, this);
            int n = indices.Length;
            var viewsOwner = new MemoryOwnerColumn<StringView16>(n, clear: true);
            var dstViews = viewsOwner.Memory.Span;
            var srcViews = _views.Memory.Span;
            var dstMask = new ValidityMask(n);

            for (int i = 0; i < n; i++)
            {
                int idx = indices[i];
                if (idx == -1)
                {
                    dstMask.SetNull(i);
                }
                else if ((uint)idx >= (uint)Length)
                {
                    viewsOwner.Dispose();
                    throw new ArgumentOutOfRangeException(nameof(indices), $"Index {idx} out of range for Utf8ViewSeries length {Length}.");
                }
                else if (_validityMask.IsNull(idx))
                {
                    dstMask.SetNull(i);
                }
                else
                {
                    dstViews[i] = srcViews[idx];
                }
            }

            return new Utf8ViewSeries(Name, n, viewsOwner, _buffers, dstMask);
        }

        /// <summary>
        /// Attaches <paramref name="srcBuffers"/> to this series' immutable chunk list without copying UTF-8 bytes.
        /// Sets <paramref name="bufferRemap"/> to null when source buffer indices already match identity positions.
        /// </summary>
        internal void AttachSourceBuffers(byte[][] srcBuffers, out int[]? bufferRemap)
        {
            if (srcBuffers.Length == 0)
            {
                bufferRemap = null;
                return;
            }

            if (_buffers.Length == 0)
            {
                _buffers = (byte[][])srcBuffers.Clone();
                bufferRemap = null;
                return;
            }

            if (ReferenceEquals(_buffers, srcBuffers))
            {
                bufferRemap = null;
                return;
            }

            if (_buffers.Length >= srcBuffers.Length)
            {
                bool allPrefixMatch = true;
                for (int k = 0; k < srcBuffers.Length; k++)
                {
                    if (!ReferenceEquals(_buffers[k], srcBuffers[k]))
                    {
                        allPrefixMatch = false;
                        break;
                    }
                }
                if (allPrefixMatch)
                {
                    bufferRemap = null;
                    return;
                }
            }

            var remap = new int[srcBuffers.Length];
            bool needsRemap = false;
            var merged = new List<byte[]>(_buffers.Length + srcBuffers.Length);
            merged.AddRange(_buffers);

            for (int k = 0; k < srcBuffers.Length; k++)
            {
                byte[] candidate = srcBuffers[k];
                int existingIdx = -1;
                for (int j = 0; j < merged.Count; j++)
                {
                    if (ReferenceEquals(merged[j], candidate))
                    {
                        existingIdx = j;
                        break;
                    }
                }

                if (existingIdx < 0)
                {
                    existingIdx = merged.Count;
                    merged.Add(candidate);
                }

                remap[k] = existingIdx;
                if (existingIdx != k) needsRemap = true;
            }

            if (merged.Count > _buffers.Length)
            {
                _buffers = merged.ToArray();
            }

            bufferRemap = needsRemap ? remap : null;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static StringView16 RemapView(in StringView16 v, int[]? bufferRemap)
        {
            if (bufferRemap == null || v.IsInline) return v;
            if ((uint)v.BufferIndex >= (uint)bufferRemap.Length)
                throw new InvalidOperationException($"StringView16 buffer index {v.BufferIndex} is out of range ({bufferRemap.Length}).");
            return StringView16.FromOutline(v.Length, v.Prefix, bufferRemap[v.BufferIndex], v.Offset);
        }

        public void CopyTo(ISeries target, int offset)
        {
            ObjectDisposedException.ThrowIf(_disposed != 0, this);
            if (target is Utf8ViewSeries dv)
            {
                ObjectDisposedException.ThrowIf(dv._disposed != 0, dv);
                if (ReferenceEquals(this, dv))
                    throw new ArgumentException("Cannot CopyTo a Utf8ViewSeries into itself.", nameof(target));
                if ((uint)offset > (uint)dv.Length || Length > dv.Length - offset)
                    throw new ArgumentOutOfRangeException(nameof(offset), $"CopyTo slice [{offset}..+{Length}] exceeds target length {dv.Length}.");

                if (Length == 0) return;

                bool anyValidOutline = false;
                var srcViews = _views.Memory.Span.Slice(0, Length);
                if (_buffers.Length > 0)
                {
                    for (int i = 0; i < Length; i++)
                    {
                        if (!_validityMask.IsNull(i) && !srcViews[i].IsInline) { anyValidOutline = true; break; }
                    }
                }

                int[]? remap = null;
                if (anyValidOutline) dv.AttachSourceBuffers(_buffers, out remap);
                var dstViews = dv._views.Memory.Span.Slice(offset, Length);

                if (remap == null)
                {
                    if (!_validityMask.HasNulls)
                    {
                        srcViews.CopyTo(dstViews);
                    }
                    else
                    {
                        for (int i = 0; i < Length; i++)
                            dstViews[i] = _validityMask.IsNull(i) ? default : srcViews[i];
                    }
                }
                else
                {
                    for (int i = 0; i < Length; i++)
                    {
                        dstViews[i] = _validityMask.IsNull(i) ? default : RemapView(in srcViews[i], remap);
                    }
                }

                if (!_validityMask.HasNulls)
                {
                    for (int i = 0; i < Length; i++) dv._validityMask.SetValid(offset + i);
                }
                else
                {
                    for (int i = 0; i < Length; i++)
                    {
                        if (_validityMask.IsNull(i)) dv._validityMask.SetNull(offset + i);
                        else dv._validityMask.SetValid(offset + i);
                    }
                }
                return;
            }

            if (target is not Utf8StringSeries dst)
                throw new NotSupportedException($"CopyTo from Utf8ViewSeries to {target.GetType().Name} is not supported.");

            var dstOffsets = dst.Offsets.Span;
            if ((uint)offset > (uint)dst.Length || Length > dst.Length - offset)
                throw new ArgumentOutOfRangeException(nameof(offset), $"CopyTo slice [{offset}..+{Length}] exceeds target length {dst.Length}.");

            int cursor = Math.Max(dstOffsets[offset], dstOffsets[dst.Length]);
            long requiredBytes = cursor;
            for (int i = 0; i < Length; i++)
            {
                if (!_validityMask.IsNull(i))
                    requiredBytes = checked(requiredBytes + _views.Memory.Span[i].Length);
            }
            if (requiredBytes > Array.MaxLength)
                throw new InvalidOperationException("Total UTF-8 byte length for CopyTo exceeds maximum single array size.");
            dst.EnsureDataCapacity((int)requiredBytes, preserveBytes: cursor, geometric: false);

            for (int k = offset; k > 0 && dstOffsets[k] < cursor; k--)
                dstOffsets[k] = cursor;

            var dstData = dst.DataBytes.Span;
            for (int i = 0; i < Length; i++)
            {
                dstOffsets[offset + i] = cursor;
                if (_validityMask.IsNull(i))
                {
                    dst.ValidityMask.SetNull(offset + i);
                }
                else
                {
                    var span = StringView16.ResolveSpan(in _views.Memory.Span[i], _buffers);
                    span.CopyTo(dstData.Slice(cursor));
                    cursor += span.Length;
                    dst.ValidityMask.SetValid(offset + i);
                }
            }
            dstOffsets[offset + Length] = cursor;
            if (dstOffsets[dst.Length] < cursor)
                dstOffsets[dst.Length] = cursor;
        }

        public void Take(ISeries target, ReadOnlySpan<int> indices)
        {
            ObjectDisposedException.ThrowIf(_disposed != 0, this);
            if (target is Utf8ViewSeries dv)
            {
                ObjectDisposedException.ThrowIf(dv._disposed != 0, dv);
                if (ReferenceEquals(this, dv))
                    throw new ArgumentException("Cannot Take from a Utf8ViewSeries into itself.", nameof(target));
                if (indices.Length > dv.Length)
                    throw new ArgumentException($"Target length {dv.Length} is smaller than indices length {indices.Length}.", nameof(target));

                if (indices.Length == 0) return;

                var srcViews = _views.Memory.Span;
                bool anyValidOutline = false;
                for (int i = 0; i < indices.Length; i++)
                {
                    int idx = indices[i];
                    if (idx == -1) continue;
                    if ((uint)idx >= (uint)Length)
                        throw new ArgumentOutOfRangeException(nameof(indices), $"Index {idx} out of range for Utf8ViewSeries length {Length}.");
                    if (!anyValidOutline && _buffers.Length > 0 && !_validityMask.IsNull(idx) && !srcViews[idx].IsInline)
                        anyValidOutline = true;
                }

                int[]? remap = null;
                if (anyValidOutline) dv.AttachSourceBuffers(_buffers, out remap);
                var dstViews = dv._views.Memory.Span;
                var dstMask = dv._validityMask;

                for (int i = 0; i < indices.Length; i++)
                {
                    int idx = indices[i];
                    if (idx == -1 || _validityMask.IsNull(idx))
                    {
                        dstMask.SetNull(i);
                        dstViews[i] = default;
                    }
                    else
                    {
                        dstViews[i] = RemapView(in srcViews[idx], remap);
                        dstMask.SetValid(i);
                    }
                }
                return;
            }

            if (target is Utf8StringSeries dst)
            {
                var dstOffsets = dst.Offsets.Span;
                if (indices.Length > dst.Length)
                    throw new ArgumentException($"Target length {dst.Length} is smaller than indices length {indices.Length}.", nameof(target));
                if (dstOffsets.Length <= dst.Length)
                    throw new ArgumentException($"Target offsets length {dstOffsets.Length} is too small for target length {dst.Length}.", nameof(target));

                long requiredBytes = 0;
                for (int i = 0; i < indices.Length; i++)
                {
                    int idx = indices[i];
                    if (idx == -1) continue;
                    if ((uint)idx >= (uint)Length)
                        throw new ArgumentOutOfRangeException(nameof(indices), $"Index {idx} out of range for Utf8ViewSeries length {Length}.");
                    if (!_validityMask.IsNull(idx))
                        requiredBytes = checked(requiredBytes + _views.Memory.Span[idx].Length);
                }
                if (requiredBytes > Array.MaxLength)
                    throw new InvalidOperationException("Total UTF-8 byte length for Take exceeds maximum single array size.");

                dst.EnsureDataCapacity((int)requiredBytes, preserveBytes: 0, geometric: false);

                var dstData = dst.DataBytes.Span;
                int cursor = 0;
                for (int i = 0; i < indices.Length; i++)
                {
                    dstOffsets[i] = cursor;
                    int idx = indices[i];
                    if (idx == -1 || _validityMask.IsNull(idx))
                    {
                        dst.ValidityMask.SetNull(i);
                        continue;
                    }
                    var span = StringView16.ResolveSpan(in _views.Memory.Span[idx], _buffers);
                    span.CopyTo(dstData.Slice(cursor));
                    cursor += span.Length;
                    dst.ValidityMask.SetValid(i);
                }
                for (int trail = indices.Length; trail < dst.Length; trail++)
                {
                    dstOffsets[trail] = cursor;
                    dst.ValidityMask.SetNull(trail);
                }
                dstOffsets[dst.Length] = cursor;
                return;
            }
            throw new NotSupportedException($"Take from Utf8ViewSeries into {target.GetType().Name} is not supported.");
        }

        public void Take(ISeries target, int srcIdx, int targetIdx)
        {
            ObjectDisposedException.ThrowIf(_disposed != 0, this);
            if ((uint)srcIdx >= (uint)Length) throw new ArgumentOutOfRangeException(nameof(srcIdx));
            if (target is Utf8ViewSeries dv)
            {
                ObjectDisposedException.ThrowIf(dv._disposed != 0, dv);
                if (ReferenceEquals(this, dv))
                    throw new ArgumentException("Cannot Take from a Utf8ViewSeries into itself.", nameof(target));
                if ((uint)targetIdx >= (uint)dv.Length)
                    throw new ArgumentOutOfRangeException(nameof(targetIdx));

                if (_validityMask.IsNull(srcIdx))
                {
                    dv._validityMask.SetNull(targetIdx);
                    dv._views.Memory.Span[targetIdx] = default;
                    return;
                }

                ref readonly var srcView = ref _views.Memory.Span[srcIdx];
                if (srcView.IsInline)
                {
                    dv._views.Memory.Span[targetIdx] = srcView;
                }
                else
                {
                    dv.AttachSourceBuffers(_buffers, out var remap);
                    dv._views.Memory.Span[targetIdx] = RemapView(in srcView, remap);
                }
                dv._validityMask.SetValid(targetIdx);
                return;
            }

            if (target is Utf8StringSeries dst)
            {
                var dstOffsets = dst.Offsets.Span;
                if ((uint)targetIdx >= (uint)dst.Length)
                    throw new ArgumentOutOfRangeException(nameof(targetIdx));
                int cursor = dstOffsets[dst.Length];
                if (_validityMask.IsNull(srcIdx))
                {
                    for (int k = targetIdx; k > 0 && dstOffsets[k] < cursor; k--)
                        dstOffsets[k] = cursor;
                    dst.ValidityMask.SetNull(targetIdx);
                    dstOffsets[targetIdx] = cursor;
                    if (dstOffsets[targetIdx + 1] < cursor)
                        dstOffsets[targetIdx + 1] = cursor;
                    return;
                }
                var span = StringView16.ResolveSpan(in _views.Memory.Span[srcIdx], _buffers);
                long neededLong = checked((long)cursor + span.Length);
                if (neededLong > Array.MaxLength)
                    throw new InvalidOperationException("Total UTF-8 byte length for Take exceeds maximum single array size.");
                int needed = (int)neededLong;
                if (needed > dst.DataBytes.Length)
                {
                    dst.EnsureDataCapacity(needed, preserveBytes: cursor, geometric: true);
                }
                for (int k = targetIdx; k > 0 && dstOffsets[k] < cursor; k--)
                    dstOffsets[k] = cursor;
                var dstData = dst.DataBytes.Span;
                dstOffsets[targetIdx] = cursor;
                span.CopyTo(dstData.Slice(cursor));
                cursor = needed;
                dstOffsets[targetIdx + 1] = cursor;
                dstOffsets[dst.Length] = cursor;
                dst.ValidityMask.SetValid(targetIdx);
                return;
            }
            throw new NotSupportedException($"Take from Utf8ViewSeries into {target.GetType().Name} is not supported.");
        }

        public ArrowColumn ToArrowColumn()
        {
            ObjectDisposedException.ThrowIf(_disposed != 0, this);
            using var utf8 = ToUtf8StringSeries();
            return utf8.ToArrowColumn();
        }

        public Utf8StringSeries ToUtf8StringSeries()
        {
            ObjectDisposedException.ThrowIf(_disposed != 0, this);
            int totalBytes = 0;
            var views = _views.Memory.Span;
            for (int i = 0; i < Length; i++)
            {
                if (!_validityMask.IsNull(i))
                    totalBytes = checked(totalBytes + views[i].Length);
            }

            var result = new Utf8StringSeries(Name, Length, totalBytes);
            var dstData = result.DataBytes.Span;
            var dstOffsets = result.Offsets.Span;
            int cursor = 0;
            for (int i = 0; i < Length; i++)
            {
                dstOffsets[i] = cursor;
                if (_validityMask.IsNull(i))
                {
                    result.ValidityMask.SetNull(i);
                }
                else
                {
                    var span = StringView16.ResolveSpan(in views[i], _buffers);
                    span.CopyTo(dstData.Slice(cursor));
                    cursor += span.Length;
                }
            }
            dstOffsets[Length] = cursor;
            return result;
        }

        public DataFrame ValueCounts(bool sort = false, bool parallel = true) => Compute.UniqueKernels.ValueCounts(this, sort, parallel);
        public ISeries IsFirst() => Compute.UniqueKernels.IsFirst(this);
        public double Entropy() => Compute.AggregationKernels.Entropy(this);
        public int ApproxNUnique() => Compute.UniqueKernels.ApproxNUnique(this);
        public ISeries MapElements(Func<object?, object?> mapping, Type returnType) => Compute.ComputeKernels.MapElements(this, mapping, returnType);

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                _views.Dispose();
            }
        }
    }
}
