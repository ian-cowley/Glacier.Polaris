using System;
using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Glacier.Polaris.Data
{
    /// <summary>
    /// 16-byte Umbra/German-style UTF-8 string view for zero-indirection prefix short-circuiting.
    /// Layout:
    /// - [0..3]   4B UTF-8 byte length (<c>Length</c>, &gt;= 0).
    /// - When <c>Length &lt;= 12</c> (inline): [4..15] 12B inline UTF-8 bytes, zero-padded.
    /// - When <c>Length &gt; 12</c> (out-of-line): [4..7] 4B inline prefix, [8..11] 4B <c>BufferIndex</c>, [12..15] 4B <c>Offset</c>.
    /// </summary>
    [StructLayout(LayoutKind.Explicit, Size = 16)]
    public readonly struct StringView16 : IEquatable<StringView16>
    {
        public const int InlineCapacity = 12;

        [FieldOffset(0)]
        public readonly int Length;

        [FieldOffset(4)]
        public readonly uint Prefix;

        // Inline storage tail (valid when Length <= 12)
        [FieldOffset(8)]
        public readonly ulong InlineTail;

        // Out-of-line descriptor (valid when Length > 12)
        [FieldOffset(8)]
        public readonly int BufferIndex;

        [FieldOffset(12)]
        public readonly int Offset;

        // Raw 64-bit lanes for single-cycle inline equality/comparison
        [FieldOffset(0)]
        internal readonly ulong Lo64;

        [FieldOffset(8)]
        internal readonly ulong Hi64;

        public bool IsInline => (uint)Length <= InlineCapacity;

        public bool IsEmpty => Length == 0;

        private StringView16(int length, uint prefix, ulong inlineTail)
        {
            BufferIndex = 0;
            Offset = 0;
            Length = length;
            Prefix = prefix;
            InlineTail = inlineTail;
        }

        private StringView16(int length, uint prefix, int bufferIndex, int offset)
        {
            InlineTail = 0;
            Length = length;
            Prefix = prefix;
            BufferIndex = bufferIndex;
            Offset = offset;
        }

        /// <summary>Creates an inline <see cref="StringView16"/> for a UTF-8 span of length 0..12.</summary>
        public static StringView16 FromInline(ReadOnlySpan<byte> utf8)
        {
            if ((uint)utf8.Length > InlineCapacity)
                throw new ArgumentOutOfRangeException(nameof(utf8), $"Inline StringView16 supports at most {InlineCapacity} UTF-8 bytes.");

            Span<byte> buf = stackalloc byte[16];
            buf.Clear();
            Unsafe.WriteUnaligned(ref buf[0], utf8.Length);
            if (!utf8.IsEmpty)
                utf8.CopyTo(buf.Slice(4));

            return Unsafe.ReadUnaligned<StringView16>(ref buf[0]);
        }

        /// <summary>Creates an out-of-line <see cref="StringView16"/> referencing a chunk buffer slice.</summary>
        public static StringView16 FromOutline(int length, uint prefix, int bufferIndex, int offset)
        {
            if (length <= InlineCapacity)
                throw new ArgumentOutOfRangeException(nameof(length), $"Out-of-line StringView16 requires length > {InlineCapacity}.");
            if (bufferIndex < 0)
                throw new ArgumentOutOfRangeException(nameof(bufferIndex));
            if (offset < 0)
                throw new ArgumentOutOfRangeException(nameof(offset));

            return new StringView16(length, prefix, bufferIndex, offset);
        }

        /// <summary>Reads the first up to 4 bytes of <paramref name="utf8"/> into a prefix word (zero-padded).</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static uint ReadPrefix(ReadOnlySpan<byte> utf8)
        {
            if (utf8.Length >= 4)
                return Unsafe.ReadUnaligned<uint>(ref MemoryMarshal.GetReference(utf8));

            uint p = 0;
            for (int i = 0; i < utf8.Length; i++)
                p |= (uint)utf8[i] << (i * 8);
            return p;
        }

        /// <summary>Returns a big-endian representation of <see cref="Prefix"/> for unsigned lexicographical ordering.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public uint GetSortablePrefix()
        {
            return BitConverter.IsLittleEndian ? BinaryPrimitives.ReverseEndianness(Prefix) : Prefix;
        }

        /// <summary>Returns a read-only UTF-8 span pointing either inline into <paramref name="self"/> or into <paramref name="buffers"/>.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static ReadOnlySpan<byte> ResolveSpan(in StringView16 self, ReadOnlySpan<byte[]> buffers)
        {
            if (self.Length == 0) return ReadOnlySpan<byte>.Empty;
            if (self.IsInline)
            {
                ref byte start = ref Unsafe.Add(ref Unsafe.As<StringView16, byte>(ref Unsafe.AsRef(in self)), 4);
                return MemoryMarshal.CreateReadOnlySpan(ref start, self.Length);
            }

            if ((uint)self.BufferIndex >= (uint)buffers.Length)
                throw new InvalidOperationException($"StringView16 buffer index {self.BufferIndex} is out of range ({buffers.Length}).");

            byte[] buf = buffers[self.BufferIndex];
            if ((uint)self.Offset > (uint)buf.Length || (uint)self.Length > (uint)(buf.Length - self.Offset))
                throw new InvalidOperationException($"StringView16 slice [{self.Offset}..+{self.Length}] exceeds buffer length {buf.Length}.");

            return buf.AsSpan(self.Offset, self.Length);
        }

        /// <summary>Fast exact equality check when both views are inline (zero dereferences).</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool EqualsInline(StringView16 other) => Lo64 == other.Lo64 && Hi64 == other.Hi64;

        /// <summary>Compares two string views for exact UTF-8 byte equality with prefix short-circuiting.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static bool Equals(in StringView16 a, ReadOnlySpan<byte[]> aBuffers, in StringView16 b, ReadOnlySpan<byte[]> bBuffers)
        {
            // Length + 4-byte Prefix are packed together in Lo64!
            if (a.Lo64 != b.Lo64) return false;
            if (a.IsInline) return a.Hi64 == b.Hi64;
            return ResolveSpan(in a, aBuffers).SequenceEqual(ResolveSpan(in b, bBuffers));
        }

        /// <summary>Lexicographical unsigned UTF-8 byte comparison with 4-byte prefix short-circuiting.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static int Compare(in StringView16 a, ReadOnlySpan<byte[]> aBuffers, in StringView16 b, ReadOnlySpan<byte[]> bBuffers)
        {
            uint ap = a.GetSortablePrefix();
            uint bp = b.GetSortablePrefix();
            if (ap != bp) return ap < bp ? -1 : 1;

            int minLen = Math.Min(a.Length, b.Length);
            if (minLen <= 4) return a.Length.CompareTo(b.Length);

            return ResolveSpan(in a, aBuffers).SequenceCompareTo(ResolveSpan(in b, bBuffers));
        }

        /// <summary>Bitwise equality of the 16-byte struct layout (useful for inline equality &amp; dictionary keys of inline views).</summary>
        public bool Equals(StringView16 other) => Lo64 == other.Lo64 && Hi64 == other.Hi64;

        public override bool Equals(object? obj) => obj is StringView16 other && Equals(other);

        public override int GetHashCode() => HashCode.Combine(Lo64, Hi64);

        public static bool operator ==(StringView16 left, StringView16 right) => left.Equals(right);
        public static bool operator !=(StringView16 left, StringView16 right) => !left.Equals(right);
    }
}
