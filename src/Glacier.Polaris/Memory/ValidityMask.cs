using System;
using System.Buffers;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Glacier.Polaris.Memory
{
    /// <summary>
    /// Bit-packed validity mask using an Apache Arrow-style little-endian bitmap layout.
    /// Each bit = 1 (Valid) or 0 (Null/NA).
    /// Optimized with bitmap-level operations for bulk fills and scanning.
    /// </summary>
    public sealed class ValidityMask
    {
        private readonly ulong[] _mask;
        public int Length { get; }
        private int UlongCount => (Length + 63) / 64;

        /// <summary>Returns the raw mask words span for zero-copy SIMD processing.</summary>
        public ReadOnlySpan<ulong> AsSpan() => _mask;

        /// <summary>Returns the writable mask words span for zero-copy deserialization.</summary>
        public Span<ulong> AsWritableSpan() => _mask;

        private void MaskUnusedTailBits()
        {
            int rem = Length % 64;
            if (rem != 0 && _mask.Length > 0)
            {
                _mask[^1] |= ~((1UL << rem) - 1UL);
            }
        }

        private ulong GetEffectiveWord(int index)
        {
            ulong word = _mask[index];
            if (index == UlongCount - 1)
            {
                int rem = Length % 64;
                if (rem != 0)
                {
                    word |= ~((1UL << rem) - 1UL);
                }
            }
            return word;
        }

        /// <summary>Returns the 64-bit mask word at the given word index.</summary>
        public ulong GetWord(int index)
        {
            if ((uint)index >= (uint)WordCount) throw new ArgumentOutOfRangeException(nameof(index));
            return GetEffectiveWord(index);
        }

        /// <summary>Sets the 64-bit mask word at the given word index.</summary>
        public void SetWord(int index, ulong word)
        {
            if ((uint)index >= (uint)WordCount) throw new ArgumentOutOfRangeException(nameof(index));
            if (index == WordCount - 1)
            {
                int rem = Length % 64;
                if (rem != 0)
                {
                    word |= ~((1UL << rem) - 1UL);
                }
            }
            _mask[index] = word;
        }

        /// <summary>Total number of 64-bit mask words.</summary>
        public int WordCount => UlongCount;

        public ValidityMask(int length) : this(length, true) { }

        public ValidityMask(int length, bool setAllValid)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(length);
            Length = length;
            int ulongCount = (length + 63) / 64;
            _mask = new ulong[ulongCount];
            if (setAllValid)
            {
                Array.Fill(_mask, ulong.MaxValue);
            }
            else
            {
                MaskUnusedTailBits();
            }
        }

        public bool HasNulls
        {
            get
            {
                for (int i = 0; i < UlongCount; i++)
                {
                    if (GetEffectiveWord(i) != ulong.MaxValue) return true;
                }
                return false;
            }
        }

        public int NullCount
        {
            get
            {
                int count = 0;
                for (int i = 0; i < UlongCount; i++)
                {
                    count += 64 - System.Numerics.BitOperations.PopCount(GetEffectiveWord(i));
                }
                return count;
            }
        }

        public bool IsValid(int index)
        {
            if (index < 0 || index >= Length) throw new ArgumentOutOfRangeException(nameof(index));
            int wordIndex = index / 64;
            int bitIndex = index % 64;
            return (_mask[wordIndex] & (1UL << bitIndex)) != 0;
        }

        public void SetNull(int index)
        {
            if (index < 0 || index >= Length) throw new ArgumentOutOfRangeException(nameof(index));
            int wordIndex = index / 64;
            int bitIndex = index % 64;
            _mask[wordIndex] &= ~(1UL << bitIndex);
        }

        public bool IsNull(int index) => !IsValid(index);

        public void SetValid(int index)
        {
            if (index < 0 || index >= Length) throw new ArgumentOutOfRangeException(nameof(index));
            int wordIndex = index / 64;
            int bitIndex = index % 64;
            _mask[wordIndex] |= (1UL << bitIndex);
        }

        /// <summary>Returns a reference to the first element of the raw bitmap for unsafe access.</summary>
        internal ref ulong GetRawBitsRef()
        {
            if (_mask.Length == 0)
                return ref Unsafe.NullRef<ulong>();
            return ref MemoryMarshal.GetArrayDataReference(_mask);
        }

        public void SetAllValid()
        {
            Array.Fill(_mask, ulong.MaxValue);
        }

        public void SetAllNull()
        {
            Array.Fill(_mask, 0UL);
            MaskUnusedTailBits();
        }

        public void And(ValidityMask other)
        {
            if (other.Length != this.Length) throw new ArgumentException("Length mismatch");
            for (int i = 0; i < UlongCount; i++) _mask[i] &= other._mask[i];
            MaskUnusedTailBits();
        }

        public void Or(ValidityMask other)
        {
            if (other.Length != this.Length) throw new ArgumentException("Length mismatch");
            for (int i = 0; i < UlongCount; i++) _mask[i] |= other._mask[i];
            MaskUnusedTailBits();
        }

        public void Not()
        {
            for (int i = 0; i < UlongCount; i++) _mask[i] = ~_mask[i];
            MaskUnusedTailBits();
        }

        public void CopyFrom(ValidityMask other)
        {
            if (other.Length != this.Length) throw new ArgumentException("Length mismatch");
            Array.Copy(other._mask, _mask, UlongCount);
            MaskUnusedTailBits();
        }

        /// <summary>Fast bulk-enabled Take using bitmap scan for null propagation.</summary>
        public void Take(ValidityMask target, ReadOnlySpan<int> indices)
        {
            if (target.Length != indices.Length) throw new ArgumentException("Target length mismatch");
            if (!HasNulls)
            {
                target.SetAllValid();
                for (int i = 0; i < indices.Length; i++)
                {
                    if (indices[i] < 0)
                    {
                        target.SetNull(i);
                    }
                }
                return;
            }

            for (int i = 0; i < indices.Length; i++)
            {
                int idx = indices[i];
                if (idx < 0 || IsNull(idx))
                {
                    target.SetNull(i);
                }
                else
                {
                    target.SetValid(i);
                }
            }
        }

        public void CopyTo(ValidityMask target, int offset)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(offset);
            if (offset > target.Length - Length) throw new ArgumentOutOfRangeException(nameof(offset));
            CopyToBulk(target, offset);
        }

        /// <summary>
        /// Bulk-copy validity from source to target at given offset, using 64-bit word operations.
        /// Only propagates nulls; assumes target starts fully valid.
        /// </summary>
        public void CopyToBulk(ValidityMask target, int targetOffset)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(targetOffset);
            if (targetOffset > target.Length - Length) throw new ArgumentOutOfRangeException(nameof(targetOffset));
            if (Length == 0 || !HasNulls) return;

            int srcWords = UlongCount;
            int dstWord = targetOffset >> 6;
            int dstBit = targetOffset & 63;

            if (dstBit == 0)
            {
                for (int w = 0; w < srcWords; w++)
                {
                    ulong nullBits = ~GetEffectiveWord(w);
                    if (nullBits != 0)
                    {
                        target._mask[dstWord + w] &= ~nullBits;
                    }
                }
            }
            else
            {
                int shiftRight = 64 - dstBit;
                for (int w = 0; w < srcWords; w++)
                {
                    ulong nullBits = ~GetEffectiveWord(w);
                    if (nullBits == 0) continue;

                    target._mask[dstWord + w] &= ~(nullBits << dstBit);
                    ulong hiNulls = nullBits >> shiftRight;
                    if (hiNulls != 0)
                    {
                        target._mask[dstWord + w + 1] &= ~hiNulls;
                    }
                }
            }
        }

        /// <summary>
        /// Overwrites the target validity bits in [targetOffset, targetOffset + Length) with this mask's bits,
        /// leaving all bits outside that range untouched.
        /// </summary>
        internal void CopyRangeTo(ValidityMask target, int targetOffset)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(targetOffset);
            if (targetOffset > target.Length - Length) throw new ArgumentOutOfRangeException(nameof(targetOffset));
            if (Length == 0 || ReferenceEquals(this, target)) return;

            if (!HasNulls)
            {
                if (target.HasNulls)
                {
                    SetRangeValid(target, targetOffset, Length);
                }
                return;
            }

            int srcWords = UlongCount;
            int dstWord = targetOffset >> 6;
            int dstBit = targetOffset & 63;

            if (dstBit == 0)
            {
                for (int w = 0; w < srcWords; w++)
                {
                    int validBitsInWord = (w == srcWords - 1 && (Length & 63) != 0) ? (Length & 63) : 64;
                    ulong rangeMask = validBitsInWord == 64 ? ulong.MaxValue : ((1UL << validBitsInWord) - 1UL);
                    ulong srcWord = _mask[w] & rangeMask;
                    target._mask[dstWord + w] = (target._mask[dstWord + w] & ~rangeMask) | srcWord;
                }
            }
            else
            {
                int shiftRight = 64 - dstBit;
                for (int w = 0; w < srcWords; w++)
                {
                    int validBitsInWord = (w == srcWords - 1 && (Length & 63) != 0) ? (Length & 63) : 64;
                    ulong rangeMask = validBitsInWord == 64 ? ulong.MaxValue : ((1UL << validBitsInWord) - 1UL);
                    ulong srcWord = _mask[w] & rangeMask;

                    ulong loMask = rangeMask << dstBit;
                    target._mask[dstWord + w] = (target._mask[dstWord + w] & ~loMask) | (srcWord << dstBit);

                    ulong hiMask = rangeMask >> shiftRight;
                    if (hiMask != 0)
                    {
                        target._mask[dstWord + w + 1] = (target._mask[dstWord + w + 1] & ~hiMask) | (srcWord >> shiftRight);
                    }
                }
            }
        }

        private static void SetRangeValid(ValidityMask target, int targetOffset, int length)
        {
            int startWord = targetOffset >> 6;
            int startBit = targetOffset & 63;
            int endIndex = targetOffset + length;
            int endWord = (endIndex - 1) >> 6;
            int endBit = ((endIndex - 1) & 63) + 1;

            ulong firstMask = ulong.MaxValue << startBit;
            ulong lastMask = endBit == 64 ? ulong.MaxValue : ((1UL << endBit) - 1UL);

            if (startWord == endWord)
            {
                target._mask[startWord] |= (firstMask & lastMask);
                return;
            }

            target._mask[startWord] |= firstMask;
            for (int w = startWord + 1; w < endWord; w++)
            {
                target._mask[w] = ulong.MaxValue;
            }
            target._mask[endWord] |= lastMask;
        }

        /// <summary>
        /// Enumerate all null indices using bit-scanning (fast for sparse nulls).
        /// Returns -1 when enumeration is exhausted.
        /// </summary>
        public int GetNextNull(int startIndex)
        {
            if (startIndex < 0) startIndex = 0;
            if (startIndex >= Length) return -1;
            int wordIndex = startIndex / 64;
            int bitIndex = startIndex % 64;

            for (int w = wordIndex; w < UlongCount; w++)
            {
                // Invert bits: 1 where null, 0 where valid
                ulong nullBits = ~GetEffectiveWord(w);
                // Mask off bits before bitIndex in the first word
                if (w == wordIndex) nullBits &= ~((1UL << bitIndex) - 1);

                while (nullBits != 0)
                {
                    int nullBit = System.Numerics.BitOperations.TrailingZeroCount(nullBits);
                    int result = w * 64 + nullBit;
                    if (result >= Length) return -1;
                    nullBits &= nullBits - 1; // clear lowest set bit
                    return result;
                }
            }
            return -1;
        }

        /// <summary>
        /// Applies a bulk fill to the target span: copies source data entirely, then
        /// writes fillValue at every null position (found via bitmap scan).
        /// Sets the result mask to all-valid.
        /// </summary>
        public static void BulkFillNulls<T>(
            ReadOnlySpan<T> source, Span<T> destination,
            ValidityMask sourceMask, T fillValue,
            ValidityMask resultMask) where T : unmanaged
        {
            // 1. Bulk copy all source data
            source.CopyTo(destination);

            // 2. Bitmap scan: find each null position and fill
            if (!sourceMask.HasNulls)
            {
                resultMask.SetAllValid();
                return;
            }

            int idx = sourceMask.GetNextNull(0);
            while (idx >= 0)
            {
                destination[idx] = fillValue;
                idx = sourceMask.GetNextNull(idx + 1);
            }

            // 3. Set all valid
            resultMask.SetAllValid();
        }

        /// <summary>
        /// Constructs a ValidityMask from a Glacier Compact Columnar IPC v1 null bitmap via direct little-endian bit blit.
        /// </summary>
        public static ValidityMask FromNullBitmap(int length, ReadOnlySpan<byte> nullBitmap)
        {
            var mask = new ValidityMask(length, setAllValid: false);
            if (length == 0) return mask;

            int bytesToCopy = Math.Min(nullBitmap.Length, (length + 7) / 8);
            if (bytesToCopy > 0)
            {
                Span<byte> maskBytes = MemoryMarshal.AsBytes(mask.AsWritableSpan());
                nullBitmap[..bytesToCopy].CopyTo(maskBytes);
            }

            mask.MaskUnusedTailBits();
            return mask;
        }

        /// <summary>
        /// Returns a managed ReadOnlyMemory copy of the null bitmap for Glacier Compact Columnar IPC v1 streaming without pinning.
        /// Returns ReadOnlyMemory.Empty if there are no nulls.
        /// </summary>
        public ReadOnlyMemory<byte> GetNullBitmapMemory()
        {
            if (!HasNulls || Length == 0) return ReadOnlyMemory<byte>.Empty;
            int nullBytes = (Length + 7) / 8;
            var bitmap = new byte[nullBytes];
            CopyToNullBitmap(bitmap);
            return bitmap;
        }

        /// <summary>
        /// Copies the little-endian validity bitmap bytes to a destination span.
        /// </summary>
        public void CopyToNullBitmap(Span<byte> destination)
        {
            int requiredBytes = (Length + 7) / 8;
            int bytesToCopy = Math.Min(destination.Length, requiredBytes);
            if (bytesToCopy > 0)
            {
                MemoryMarshal.AsBytes(AsSpan())[..bytesToCopy].CopyTo(destination);
                if (bytesToCopy == requiredBytes)
                {
                    int bitRem = Length % 8;
                    if (bitRem != 0)
                    {
                        destination[bytesToCopy - 1] |= (byte)~((1 << bitRem) - 1);
                    }
                }
            }
        }
    }
}
