using System;
using System.Numerics;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;

namespace Glacier.Polaris.Compute
{
    /// <summary>
    /// Highly optimized SIMD arithmetic kernels using C# 11 Generic Math.
    /// Supports Int32, Float64, and any unmanaged type that implements INumber.
    /// </summary>
    public static class ArithmeticKernels
    {
        private static void ValidateBinaryLengths<T>(ReadOnlySpan<T> left, ReadOnlySpan<T> right, Span<T> result)
        {
            if (right.Length < left.Length)
                throw new ArgumentException("Right span must be at least as long as left span.", nameof(right));
            if (result.Length < left.Length)
                throw new ArgumentException("Result span must be at least as long as left span.", nameof(result));
        }

        private static void ValidateScalarLengths<T>(ReadOnlySpan<T> left, Span<T> result)
        {
            if (result.Length < left.Length)
                throw new ArgumentException("Result span must be at least as long as left span.", nameof(result));
        }

        public static void Add<T>(ReadOnlySpan<T> left, ReadOnlySpan<T> right, Span<T> result) where T : unmanaged, INumber<T>
        {
            ValidateBinaryLengths(left, right, result);
            int i = 0;
            if (Vector512.IsHardwareAccelerated && left.Length >= Vector512<T>.Count)
            {
                int step = Vector512<T>.Count;
                for (; i <= left.Length - step; i += step)
                {
                    var vLeft = Vector512.LoadUnsafe(ref MemoryMarshal.GetReference(left.Slice(i)));
                    var vRight = Vector512.LoadUnsafe(ref MemoryMarshal.GetReference(right.Slice(i)));
                    (vLeft + vRight).StoreUnsafe(ref MemoryMarshal.GetReference(result.Slice(i)));
                }
            }
            if (Vector256.IsHardwareAccelerated && (left.Length - i) >= Vector256<T>.Count)
            {
                int step = Vector256<T>.Count;
                for (; i <= left.Length - step; i += step)
                {
                    var vLeft = Vector256.LoadUnsafe(ref MemoryMarshal.GetReference(left.Slice(i)));
                    var vRight = Vector256.LoadUnsafe(ref MemoryMarshal.GetReference(right.Slice(i)));
                    (vLeft + vRight).StoreUnsafe(ref MemoryMarshal.GetReference(result.Slice(i)));
                }
            }
            if (Vector128.IsHardwareAccelerated && (left.Length - i) >= Vector128<T>.Count)
            {
                int step = Vector128<T>.Count;
                for (; i <= left.Length - step; i += step)
                {
                    var vLeft = Vector128.LoadUnsafe(ref MemoryMarshal.GetReference(left.Slice(i)));
                    var vRight = Vector128.LoadUnsafe(ref MemoryMarshal.GetReference(right.Slice(i)));
                    (vLeft + vRight).StoreUnsafe(ref MemoryMarshal.GetReference(result.Slice(i)));
                }
            }
            for (; i < left.Length; i++) result[i] = left[i] + right[i];
        }

        public static void Subtract<T>(ReadOnlySpan<T> left, ReadOnlySpan<T> right, Span<T> result) where T : unmanaged, INumber<T>
        {
            ValidateBinaryLengths(left, right, result);
            int i = 0;
            if (Vector512.IsHardwareAccelerated && left.Length >= Vector512<T>.Count)
            {
                int step = Vector512<T>.Count;
                for (; i <= left.Length - step; i += step)
                {
                    var vLeft = Vector512.LoadUnsafe(ref MemoryMarshal.GetReference(left.Slice(i)));
                    var vRight = Vector512.LoadUnsafe(ref MemoryMarshal.GetReference(right.Slice(i)));
                    (vLeft - vRight).StoreUnsafe(ref MemoryMarshal.GetReference(result.Slice(i)));
                }
            }
            if (Vector256.IsHardwareAccelerated && (left.Length - i) >= Vector256<T>.Count)
            {
                int step = Vector256<T>.Count;
                for (; i <= left.Length - step; i += step)
                {
                    var vLeft = Vector256.LoadUnsafe(ref MemoryMarshal.GetReference(left.Slice(i)));
                    var vRight = Vector256.LoadUnsafe(ref MemoryMarshal.GetReference(right.Slice(i)));
                    (vLeft - vRight).StoreUnsafe(ref MemoryMarshal.GetReference(result.Slice(i)));
                }
            }
            if (Vector128.IsHardwareAccelerated && (left.Length - i) >= Vector128<T>.Count)
            {
                int step = Vector128<T>.Count;
                for (; i <= left.Length - step; i += step)
                {
                    var vLeft = Vector128.LoadUnsafe(ref MemoryMarshal.GetReference(left.Slice(i)));
                    var vRight = Vector128.LoadUnsafe(ref MemoryMarshal.GetReference(right.Slice(i)));
                    (vLeft - vRight).StoreUnsafe(ref MemoryMarshal.GetReference(result.Slice(i)));
                }
            }
            for (; i < left.Length; i++) result[i] = left[i] - right[i];
        }

        public static void Multiply<T>(ReadOnlySpan<T> left, ReadOnlySpan<T> right, Span<T> result) where T : unmanaged, INumber<T>
        {
            ValidateBinaryLengths(left, right, result);
            int i = 0;
            if (Vector512.IsHardwareAccelerated && left.Length >= Vector512<T>.Count)
            {
                int step = Vector512<T>.Count;
                for (; i <= left.Length - step; i += step)
                {
                    var vLeft = Vector512.LoadUnsafe(ref MemoryMarshal.GetReference(left.Slice(i)));
                    var vRight = Vector512.LoadUnsafe(ref MemoryMarshal.GetReference(right.Slice(i)));
                    (vLeft * vRight).StoreUnsafe(ref MemoryMarshal.GetReference(result.Slice(i)));
                }
            }
            if (Vector256.IsHardwareAccelerated && (left.Length - i) >= Vector256<T>.Count)
            {
                int step = Vector256<T>.Count;
                for (; i <= left.Length - step; i += step)
                {
                    var vLeft = Vector256.LoadUnsafe(ref MemoryMarshal.GetReference(left.Slice(i)));
                    var vRight = Vector256.LoadUnsafe(ref MemoryMarshal.GetReference(right.Slice(i)));
                    (vLeft * vRight).StoreUnsafe(ref MemoryMarshal.GetReference(result.Slice(i)));
                }
            }
            if (Vector128.IsHardwareAccelerated && (left.Length - i) >= Vector128<T>.Count)
            {
                int step = Vector128<T>.Count;
                for (; i <= left.Length - step; i += step)
                {
                    var vLeft = Vector128.LoadUnsafe(ref MemoryMarshal.GetReference(left.Slice(i)));
                    var vRight = Vector128.LoadUnsafe(ref MemoryMarshal.GetReference(right.Slice(i)));
                    (vLeft * vRight).StoreUnsafe(ref MemoryMarshal.GetReference(result.Slice(i)));
                }
            }
            for (; i < left.Length; i++) result[i] = left[i] * right[i];
        }

        public static void Divide<T>(ReadOnlySpan<T> left, ReadOnlySpan<T> right, Span<T> result) where T : unmanaged, INumber<T>
        {
            ValidateBinaryLengths(left, right, result);
            int i = 0;
            if (Vector512.IsHardwareAccelerated && left.Length >= Vector512<T>.Count)
            {
                int step = Vector512<T>.Count;
                for (; i <= left.Length - step; i += step)
                {
                    var vLeft = Vector512.LoadUnsafe(ref MemoryMarshal.GetReference(left.Slice(i)));
                    var vRight = Vector512.LoadUnsafe(ref MemoryMarshal.GetReference(right.Slice(i)));
                    (vLeft / vRight).StoreUnsafe(ref MemoryMarshal.GetReference(result.Slice(i)));
                }
            }
            if (Vector256.IsHardwareAccelerated && (left.Length - i) >= Vector256<T>.Count)
            {
                int step = Vector256<T>.Count;
                for (; i <= left.Length - step; i += step)
                {
                    var vLeft = Vector256.LoadUnsafe(ref MemoryMarshal.GetReference(left.Slice(i)));
                    var vRight = Vector256.LoadUnsafe(ref MemoryMarshal.GetReference(right.Slice(i)));
                    (vLeft / vRight).StoreUnsafe(ref MemoryMarshal.GetReference(result.Slice(i)));
                }
            }
            if (Vector128.IsHardwareAccelerated && (left.Length - i) >= Vector128<T>.Count)
            {
                int step = Vector128<T>.Count;
                for (; i <= left.Length - step; i += step)
                {
                    var vLeft = Vector128.LoadUnsafe(ref MemoryMarshal.GetReference(left.Slice(i)));
                    var vRight = Vector128.LoadUnsafe(ref MemoryMarshal.GetReference(right.Slice(i)));
                    (vLeft / vRight).StoreUnsafe(ref MemoryMarshal.GetReference(result.Slice(i)));
                }
            }
            for (; i < left.Length; i++) result[i] = left[i] / right[i];
        }

        // Vector-Scalar variants
        public static void AddScalar<T>(ReadOnlySpan<T> left, T right, Span<T> result) where T : unmanaged, INumber<T>
        {
            ValidateScalarLengths(left, result);
            int i = 0;
            if (Vector512.IsHardwareAccelerated && left.Length >= Vector512<T>.Count)
            {
                int step = Vector512<T>.Count;
                var vRight = Vector512.Create(right);
                for (; i <= left.Length - step; i += step)
                {
                    var vLeft = Vector512.LoadUnsafe(ref MemoryMarshal.GetReference(left.Slice(i)));
                    (vLeft + vRight).StoreUnsafe(ref MemoryMarshal.GetReference(result.Slice(i)));
                }
            }
            if (Vector256.IsHardwareAccelerated && (left.Length - i) >= Vector256<T>.Count)
            {
                int step = Vector256<T>.Count;
                var vRight = Vector256.Create(right);
                for (; i <= left.Length - step; i += step)
                {
                    var vLeft = Vector256.LoadUnsafe(ref MemoryMarshal.GetReference(left.Slice(i)));
                    (vLeft + vRight).StoreUnsafe(ref MemoryMarshal.GetReference(result.Slice(i)));
                }
            }
            if (Vector128.IsHardwareAccelerated && (left.Length - i) >= Vector128<T>.Count)
            {
                int step = Vector128<T>.Count;
                var vRight = Vector128.Create(right);
                for (; i <= left.Length - step; i += step)
                {
                    var vLeft = Vector128.LoadUnsafe(ref MemoryMarshal.GetReference(left.Slice(i)));
                    (vLeft + vRight).StoreUnsafe(ref MemoryMarshal.GetReference(result.Slice(i)));
                }
            }
            for (; i < left.Length; i++) result[i] = left[i] + right;
        }

        public static void SubtractScalar<T>(ReadOnlySpan<T> left, T right, Span<T> result) where T : unmanaged, INumber<T>
        {
            ValidateScalarLengths(left, result);
            int i = 0;
            if (Vector512.IsHardwareAccelerated && left.Length >= Vector512<T>.Count)
            {
                int step = Vector512<T>.Count;
                var vRight = Vector512.Create(right);
                for (; i <= left.Length - step; i += step)
                {
                    var vLeft = Vector512.LoadUnsafe(ref MemoryMarshal.GetReference(left.Slice(i)));
                    (vLeft - vRight).StoreUnsafe(ref MemoryMarshal.GetReference(result.Slice(i)));
                }
            }
            if (Vector256.IsHardwareAccelerated && (left.Length - i) >= Vector256<T>.Count)
            {
                int step = Vector256<T>.Count;
                var vRight = Vector256.Create(right);
                for (; i <= left.Length - step; i += step)
                {
                    var vLeft = Vector256.LoadUnsafe(ref MemoryMarshal.GetReference(left.Slice(i)));
                    (vLeft - vRight).StoreUnsafe(ref MemoryMarshal.GetReference(result.Slice(i)));
                }
            }
            if (Vector128.IsHardwareAccelerated && (left.Length - i) >= Vector128<T>.Count)
            {
                int step = Vector128<T>.Count;
                var vRight = Vector128.Create(right);
                for (; i <= left.Length - step; i += step)
                {
                    var vLeft = Vector128.LoadUnsafe(ref MemoryMarshal.GetReference(left.Slice(i)));
                    (vLeft - vRight).StoreUnsafe(ref MemoryMarshal.GetReference(result.Slice(i)));
                }
            }
            for (; i < left.Length; i++) result[i] = left[i] - right;
        }

        public static void MultiplyScalar<T>(ReadOnlySpan<T> left, T right, Span<T> result) where T : unmanaged, INumber<T>
        {
            ValidateScalarLengths(left, result);
            int i = 0;
            if (Vector512.IsHardwareAccelerated && left.Length >= Vector512<T>.Count)
            {
                int step = Vector512<T>.Count;
                var vRight = Vector512.Create(right);
                for (; i <= left.Length - step; i += step)
                {
                    var vLeft = Vector512.LoadUnsafe(ref MemoryMarshal.GetReference(left.Slice(i)));
                    (vLeft * vRight).StoreUnsafe(ref MemoryMarshal.GetReference(result.Slice(i)));
                }
            }
            if (Vector256.IsHardwareAccelerated && (left.Length - i) >= Vector256<T>.Count)
            {
                int step = Vector256<T>.Count;
                var vRight = Vector256.Create(right);
                for (; i <= left.Length - step; i += step)
                {
                    var vLeft = Vector256.LoadUnsafe(ref MemoryMarshal.GetReference(left.Slice(i)));
                    (vLeft * vRight).StoreUnsafe(ref MemoryMarshal.GetReference(result.Slice(i)));
                }
            }
            if (Vector128.IsHardwareAccelerated && (left.Length - i) >= Vector128<T>.Count)
            {
                int step = Vector128<T>.Count;
                var vRight = Vector128.Create(right);
                for (; i <= left.Length - step; i += step)
                {
                    var vLeft = Vector128.LoadUnsafe(ref MemoryMarshal.GetReference(left.Slice(i)));
                    (vLeft * vRight).StoreUnsafe(ref MemoryMarshal.GetReference(result.Slice(i)));
                }
            }
            for (; i < left.Length; i++) result[i] = left[i] * right;
        }

        public static void DivideScalar<T>(ReadOnlySpan<T> left, T right, Span<T> result) where T : unmanaged, INumber<T>
        {
            ValidateScalarLengths(left, result);
            int i = 0;
            if (Vector512.IsHardwareAccelerated && left.Length >= Vector512<T>.Count)
            {
                int step = Vector512<T>.Count;
                var vRight = Vector512.Create(right);
                for (; i <= left.Length - step; i += step)
                {
                    var vLeft = Vector512.LoadUnsafe(ref MemoryMarshal.GetReference(left.Slice(i)));
                    (vLeft / vRight).StoreUnsafe(ref MemoryMarshal.GetReference(result.Slice(i)));
                }
            }
            if (Vector256.IsHardwareAccelerated && (left.Length - i) >= Vector256<T>.Count)
            {
                int step = Vector256<T>.Count;
                var vRight = Vector256.Create(right);
                for (; i <= left.Length - step; i += step)
                {
                    var vLeft = Vector256.LoadUnsafe(ref MemoryMarshal.GetReference(left.Slice(i)));
                    (vLeft / vRight).StoreUnsafe(ref MemoryMarshal.GetReference(result.Slice(i)));
                }
            }
            if (Vector128.IsHardwareAccelerated && (left.Length - i) >= Vector128<T>.Count)
            {
                int step = Vector128<T>.Count;
                var vRight = Vector128.Create(right);
                for (; i <= left.Length - step; i += step)
                {
                    var vLeft = Vector128.LoadUnsafe(ref MemoryMarshal.GetReference(left.Slice(i)));
                    (vLeft / vRight).StoreUnsafe(ref MemoryMarshal.GetReference(result.Slice(i)));
                }
            }
            for (; i < left.Length; i++) result[i] = left[i] / right;
        }

        // GPU Bare-metal hardware accelerated Float32 operations
        public static void Add(ReadOnlySpan<float> left, ReadOnlySpan<float> right, Span<float> result, GpuTarget target = GpuTarget.Auto)
            => GpuPolarisAccelerator.VectorAdd(left, right, result, target);

        public static void Subtract(ReadOnlySpan<float> left, ReadOnlySpan<float> right, Span<float> result, GpuTarget target = GpuTarget.Auto)
            => GpuPolarisAccelerator.VectorSub(left, right, result, target);

        public static void Multiply(ReadOnlySpan<float> left, ReadOnlySpan<float> right, Span<float> result, GpuTarget target = GpuTarget.Auto)
            => GpuPolarisAccelerator.VectorMul(left, right, result, target);

        public static void Divide(ReadOnlySpan<float> left, ReadOnlySpan<float> right, Span<float> result, GpuTarget target = GpuTarget.Auto)
            => GpuPolarisAccelerator.VectorDiv(left, right, result, target);

        public static void FusedMultiplyAdd(ReadOnlySpan<float> a, ReadOnlySpan<float> b, ReadOnlySpan<float> c, Span<float> result, GpuTarget target = GpuTarget.Auto)
            => GpuPolarisAccelerator.VectorFma(a, b, c, result, target);
    }
}
