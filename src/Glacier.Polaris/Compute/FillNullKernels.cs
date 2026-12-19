using System;
using System.Runtime.CompilerServices;

namespace Glacier.Polaris.Compute
{
    /// <summary>FillNull kernels using bitmap-scan for bulk fills (only visits null positions).</summary>
    public static class FillNullKernels
    {
        public static ISeries FillNull(ISeries source, FillStrategy strategy)
        {
            if (source is Data.Int32Series i32) return FillInt32(i32, strategy);
            if (source is Data.Float64Series f64) return FillFloat64(f64, strategy);
            if (source is Data.Utf8ViewSeries uv) return FillUtf8View(uv, strategy);
            if (source is Data.Utf8StringSeries utf8) return FillUtf8(utf8, strategy);
            return source;
        }

        public static ISeries FillWithValue(ISeries source, ISeries value)
        {
            if (source is Data.Int32Series i32 && value is Data.Int32Series v32)
            {
                var result = new Data.Int32Series(source.Name, source.Length);
                var srcSpan = i32.Memory.Span;
                var resSpan = result.Memory.Span;
                int fillVal = v32.Memory.Span[0];
                Memory.ValidityMask.BulkFillNulls(srcSpan, resSpan, source.ValidityMask, fillVal, result.ValidityMask);
                return result;
            }
            if (source is Data.Float64Series f64 && value is Data.Float64Series v64)
            {
                var result = new Data.Float64Series(source.Name, source.Length);
                var srcSpan = f64.Memory.Span;
                var resSpan = result.Memory.Span;
                double fillVal = v64.Memory.Span[0];
                Memory.ValidityMask.BulkFillNulls(srcSpan, resSpan, source.ValidityMask, fillVal, result.ValidityMask);
                return result;
            }
            if (source is Data.Utf8ViewSeries uvFill && (value is Data.Utf8ViewSeries || value is Data.Utf8StringSeries))
            {
                int n = uvFill.Length;
                var result = new Data.Utf8ViewSeries(uvFill.Name, n);
                try
                {
                    var srcViews = uvFill.Views;
                    var dstViews = result.ViewsMemory.Span;
                    var srcMask = uvFill.ValidityMask;
                    var resMask = result.ValidityMask;

                    result.AttachSourceBuffers(uvFill.DataBuffers.ToArray(), out var srcRemap);

                    if (!srcMask.HasNulls)
                    {
                        if (srcRemap == null) srcViews.CopyTo(dstViews);
                        else
                        {
                            for (int i = 0; i < n; i++)
                                dstViews[i] = Data.Utf8ViewSeries.RemapView(in srcViews[i], srcRemap);
                        }
                        return result;
                    }

                    bool fillIsNull = value.Length == 0 || value.ValidityMask.IsNull(0);
                    Data.StringView16 fillView = default;
                    if (!fillIsNull)
                    {
                        if (value is Data.Utf8ViewSeries fv)
                        {
                            result.AttachSourceBuffers(fv.DataBuffers.ToArray(), out var fillRemap);
                            fillView = Data.Utf8ViewSeries.RemapView(in fv.Views[0], fillRemap);
                        }
                        else if (value is Data.Utf8StringSeries fs)
                        {
                            ReadOnlySpan<byte> fillBytes = fs.GetStringSpan(0);
                            if (fillBytes.Length <= Data.StringView16.InlineCapacity)
                            {
                                fillView = Data.StringView16.FromInline(fillBytes);
                            }
                            else
                            {
                                byte[] copyBuf = fillBytes.ToArray();
                                result.AttachSourceBuffers(new[] { copyBuf }, out var copyRemap);
                                var raw = Data.StringView16.FromOutline(copyBuf.Length, Data.StringView16.ReadPrefix(copyBuf), 0, 0);
                                fillView = Data.Utf8ViewSeries.RemapView(in raw, copyRemap);
                            }
                        }
                    }

                    for (int i = 0; i < n; i++)
                    {
                        if (srcMask.IsValid(i))
                        {
                            dstViews[i] = Data.Utf8ViewSeries.RemapView(in srcViews[i], srcRemap);
                        }
                        else if (fillIsNull)
                        {
                            resMask.SetNull(i);
                            dstViews[i] = default;
                        }
                        else
                        {
                            dstViews[i] = fillView;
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
            if (source is Data.Utf8StringSeries utf8 && value is Data.Utf8StringSeries vStr)
            {
                string? fillVal = vStr.GetString(0);
                string?[] data = new string?[source.Length];

                if (!source.ValidityMask.HasNulls)
                {
                    for (int i = 0; i < source.Length; i++) data[i] = utf8.GetString(i);
                    return Data.Utf8StringSeries.FromStrings(source.Name, data);
                }

                for (int i = 0; i < source.Length; i++)
                {
                    data[i] = source.ValidityMask.IsValid(i) ? utf8.GetString(i) : fillVal;
                }
                return Data.Utf8StringSeries.FromStrings(source.Name, data);
            }
            return source;
        }
        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private static unsafe ISeries FillInt32(Data.Int32Series source, FillStrategy strategy)
        {
            int n = source.Length;
            var result = new Data.Int32Series(source.Name, n, clear: false, setAllValid: false);
            if (n == 0)
            {
                return result;
            }
            var srcSpan = source.Memory.Span;
            var resSpan = result.Memory.Span;
            var mask = source.ValidityMask;

            if (strategy == FillStrategy.Forward)
            {
                if (!mask.HasNulls)
                {
                    srcSpan.CopyTo(resSpan);
                    result.ValidityMask.SetAllValid();
                    return result;
                }

                fixed (int* pSrc = srcSpan)
                fixed (int* pDst = resSpan)
                fixed (ulong* pBits = &mask.GetRawBitsRef())
                fixed (ulong* pResBits = &result.ValidityMask.GetRawBitsRef())
                {
                    int wordCount = (n + 63) / 64;
                    int numChunks = Math.Min(Environment.ProcessorCount, (wordCount + 1023) / 1024);
                    if (numChunks <= 1)
                    {
                        ForwardFillChunkInt32(pSrc, pDst, pBits, pResBits, 0, wordCount, n, 0, false, out _, out _);
                    }
                    else
                    {
                        int wordsPerChunk = (wordCount + numChunks - 1) / numChunks;
                        var chunkLastVal = new int[numChunks];
                        var chunkHasValid = new bool[numChunks];
                        IntPtr srcPtr = (IntPtr)pSrc;
                        IntPtr dstPtr = (IntPtr)pDst;
                        IntPtr bitsPtr = (IntPtr)pBits;
                        IntPtr resBitsPtr = (IntPtr)pResBits;

                        Parallel.For(0, numChunks, c =>
                        {
                            int wStart = c * wordsPerChunk;
                            int wEnd = Math.Min(wordCount, wStart + wordsPerChunk);
                            ulong* pB = (ulong*)bitsPtr;
                            int* pS = (int*)srcPtr;
                            for (int w = wEnd - 1; w >= wStart; w--)
                            {
                                ulong wVal = pB[w];
                                if (w == wordCount - 1 && n % 64 != 0)
                                {
                                    wVal &= (1ul << (n % 64)) - 1;
                                }
                                if (wVal != 0)
                                {
                                    int lastBit = 63 - System.Numerics.BitOperations.LeadingZeroCount(wVal);
                                    int idx = w * 64 + lastBit;
                                    if (idx < n)
                                    {
                                        chunkLastVal[c] = pS[idx];
                                        chunkHasValid[c] = true;
                                        break;
                                    }
                                }
                            }
                        });

                        var initVal = new int[numChunks];
                        var hasInitVal = new bool[numChunks];
                        int running = 0;
                        bool hasRunning = false;
                        for (int c = 0; c < numChunks; c++)
                        {
                            initVal[c] = running;
                            hasInitVal[c] = hasRunning;
                            if (chunkHasValid[c])
                            {
                                running = chunkLastVal[c];
                                hasRunning = true;
                            }
                        }

                        Parallel.For(0, numChunks, c =>
                        {
                            int wStart = c * wordsPerChunk;
                            int wEnd = Math.Min(wordCount, wStart + wordsPerChunk);
                            ForwardFillChunkInt32((int*)srcPtr, (int*)dstPtr, (ulong*)bitsPtr, (ulong*)resBitsPtr, wStart, wEnd, n, initVal[c], hasInitVal[c], out _, out _);
                        });
                    }
                }
                return result;
            }

            if (strategy == FillStrategy.Backward)
            {
                if (!mask.HasNulls)
                {
                    srcSpan.CopyTo(resSpan);
                    result.ValidityMask.SetAllValid();
                    return result;
                }

                fixed (int* pSrc = srcSpan)
                fixed (int* pDst = resSpan)
                fixed (ulong* pBits = &mask.GetRawBitsRef())
                fixed (ulong* pResBits = &result.ValidityMask.GetRawBitsRef())
                {
                    int lastVal = 0;
                    bool hasVal = false;
                    int wordCount = (n + 63) / 64;

                    for (int w = wordCount - 1; w >= 0; w--)
                    {
                        ulong word = pBits[w];
                        int startIdx = w * 64;
                        int endIdx = startIdx + 64 > n ? n : startIdx + 64;
                        int count = endIdx - startIdx;
                        ulong resWord = 0;

                        if (word == 0)
                        {
                            if (hasVal)
                            {
                                new Span<int>(pDst + startIdx, count).Fill(lastVal);
                                resWord = ulong.MaxValue;
                            }
                        }
                        else if (word == ulong.MaxValue && count == 64)
                        {
                            System.Runtime.CompilerServices.Unsafe.CopyBlock(
                                pDst + startIdx, pSrc + startIdx, 64 * sizeof(int));
                            lastVal = pSrc[startIdx];
                            hasVal = true;
                            resWord = ulong.MaxValue;
                        }
                        else
                        {
                            if (hasVal)
                            {
                                resWord = ulong.MaxValue;
                                ulong shiftedWord = count == 64 ? word : (word << (64 - count));
                                ulong maskBit = 1ul << 63;

                                for (int i = endIdx - 1; i >= startIdx; i--)
                                {
                                    if ((shiftedWord & maskBit) != 0)
                                    {
                                        lastVal = pSrc[i];
                                    }
                                    pDst[i] = lastVal;
                                    shiftedWord <<= 1;
                                }
                            }
                            else
                            {
                                ulong shiftedWord = count == 64 ? word : (word << (64 - count));
                                ulong maskBit = 1ul << 63;

                                for (int i = endIdx - 1; i >= startIdx; i--)
                                {
                                    if ((shiftedWord & maskBit) != 0)
                                    {
                                        int v = pSrc[i];
                                        pDst[i] = v;
                                        lastVal = v;
                                        hasVal = true;
                                    }
                                    else if (hasVal)
                                    {
                                        pDst[i] = lastVal;
                                    }

                                    if (hasVal)
                                    {
                                        resWord |= (1ul << (i - startIdx));
                                    }

                                    shiftedWord <<= 1;
                                }
                            }
                        }

                        if (w == wordCount - 1 && n % 64 != 0)
                        {
                            resWord |= (ulong.MaxValue << (n % 64));
                        }
                        pResBits[w] = resWord;
                    }
                }
                return result;
            }

            // Bulk fill strategies
            int fillVal = 0;
            bool found = false;

            if (strategy == FillStrategy.Min)
            {
                int min = int.MaxValue;
                for (int i = 0; i < n; i++) if (mask.IsValid(i)) { min = Math.Min(min, srcSpan[i]); found = true; }
                fillVal = min;
            }
            else if (strategy == FillStrategy.Max)
            {
                int max = int.MinValue;
                for (int i = 0; i < n; i++) if (mask.IsValid(i)) { max = Math.Max(max, srcSpan[i]); found = true; }
                fillVal = max;
            }
            else if (strategy == FillStrategy.Mean)
            {
                long sum = 0; int count = 0;
                for (int i = 0; i < n; i++) if (mask.IsValid(i)) { sum += srcSpan[i]; count++; found = true; }
                if (count > 0) fillVal = (int)(sum / count);
            }
            else if (strategy == FillStrategy.Zero) { fillVal = 0; found = true; }
            else if (strategy == FillStrategy.One) { fillVal = 1; found = true; }

            if (!found) return result;

            Memory.ValidityMask.BulkFillNulls(srcSpan, resSpan, mask, fillVal, result.ValidityMask);
            return result;
        }
        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private static unsafe ISeries FillFloat64(Data.Float64Series source, FillStrategy strategy)
        {
            int n = source.Length;
            var result = new Data.Float64Series(source.Name, n, clear: false, setAllValid: false);
            if (n == 0)
            {
                return result;
            }
            var srcSpan = source.Memory.Span;
            var resSpan = result.Memory.Span;
            var mask = source.ValidityMask;
            var resMask = result.ValidityMask;

            if (strategy == FillStrategy.Forward)
            {
                if (!mask.HasNulls)
                {
                    srcSpan.CopyTo(resSpan);
                    resMask.SetAllValid();
                    return result;
                }

                fixed (double* pSrc = srcSpan)
                fixed (double* pDst = resSpan)
                fixed (ulong* pBits = &mask.GetRawBitsRef())
                fixed (ulong* pResBits = &resMask.GetRawBitsRef())
                {
                    int wordCount = (n + 63) / 64;
                    int numChunks = Math.Min(Environment.ProcessorCount, (wordCount + 1023) / 1024);
                    if (numChunks <= 1)
                    {
                        ForwardFillChunkFloat64(pSrc, pDst, pBits, pResBits, 0, wordCount, n, 0, false, out _, out _);
                    }
                    else
                    {
                        int wordsPerChunk = (wordCount + numChunks - 1) / numChunks;
                        IntPtr srcPtr = (IntPtr)pSrc;
                        IntPtr dstPtr = (IntPtr)pDst;
                        IntPtr bitsPtr = (IntPtr)pBits;
                        IntPtr resBitsPtr = (IntPtr)pResBits;

                        var chunkLastVal = new double[numChunks];
                        var chunkHasValid = new bool[numChunks];

                        Parallel.For(0, numChunks, c =>
                        {
                            int wStart = c * wordsPerChunk;
                            int wEnd = Math.Min(wordCount, wStart + wordsPerChunk);
                            ulong* pB = (ulong*)bitsPtr;
                            double* pS = (double*)srcPtr;
                            for (int w = wEnd - 1; w >= wStart; w--)
                            {
                                ulong wVal = pB[w];
                                if (w == wordCount - 1 && n % 64 != 0)
                                {
                                    wVal &= (1ul << (n % 64)) - 1;
                                }
                                if (wVal != 0)
                                {
                                    int lastBit = 63 - System.Numerics.BitOperations.LeadingZeroCount(wVal);
                                    int idx = w * 64 + lastBit;
                                    if (idx < n)
                                    {
                                        chunkLastVal[c] = pS[idx];
                                        chunkHasValid[c] = true;
                                        break;
                                    }
                                }
                            }
                        });

                        var initVal = new double[numChunks];
                        var hasInitVal = new bool[numChunks];
                        double running = 0;
                        bool hasRunning = false;
                        for (int c = 0; c < numChunks; c++)
                        {
                            initVal[c] = running;
                            hasInitVal[c] = hasRunning;
                            if (chunkHasValid[c])
                            {
                                running = chunkLastVal[c];
                                hasRunning = true;
                            }
                        }

                        Parallel.For(0, numChunks, c =>
                        {
                            int wStart = c * wordsPerChunk;
                            int wEnd = Math.Min(wordCount, wStart + wordsPerChunk);
                            ForwardFillChunkFloat64((double*)srcPtr, (double*)dstPtr, (ulong*)bitsPtr, (ulong*)resBitsPtr, wStart, wEnd, n, initVal[c], hasInitVal[c], out _, out _);
                        });
                    }
                }
                return result;
            }

            if (strategy == FillStrategy.Backward)
            {
                if (!mask.HasNulls)
                {
                    srcSpan.CopyTo(resSpan);
                    resMask.SetAllValid();
                    return result;
                }

                fixed (double* pSrc = srcSpan)
                fixed (double* pDst = resSpan)
                fixed (ulong* pBits = &mask.GetRawBitsRef())
                fixed (ulong* pResBits = &resMask.GetRawBitsRef())
                {
                    double lastVal = 0;
                    bool hasVal = false;
                    int wordCount = (n + 63) / 64;

                    for (int w = wordCount - 1; w >= 0; w--)
                    {
                        ulong word = pBits[w];
                        int startIdx = w * 64;
                        int endIdx = startIdx + 64 > n ? n : startIdx + 64;
                        int count = endIdx - startIdx;
                        ulong resWord = 0;

                        if (word == 0)
                        {
                            if (hasVal)
                            {
                                new Span<double>(pDst + startIdx, count).Fill(lastVal);
                                resWord = ulong.MaxValue;
                            }
                        }
                        else if (word == ulong.MaxValue && count == 64)
                        {
                            System.Runtime.CompilerServices.Unsafe.CopyBlock(
                                pDst + startIdx, pSrc + startIdx, 64 * sizeof(double));
                            lastVal = pSrc[startIdx];
                            hasVal = true;
                            resWord = ulong.MaxValue;
                        }
                        else
                        {
                            if (hasVal)
                            {
                                resWord = ulong.MaxValue;
                                ulong shiftedWord = count == 64 ? word : (word << (64 - count));
                                ulong maskBit = 1ul << 63;

                                for (int i = endIdx - 1; i >= startIdx; i--)
                                {
                                    if ((shiftedWord & maskBit) != 0)
                                    {
                                        lastVal = pSrc[i];
                                    }
                                    pDst[i] = lastVal;
                                    shiftedWord <<= 1;
                                }
                            }
                            else
                            {
                                ulong shiftedWord = count == 64 ? word : (word << (64 - count));
                                ulong maskBit = 1ul << 63;

                                for (int i = endIdx - 1; i >= startIdx; i--)
                                {
                                    if ((shiftedWord & maskBit) != 0)
                                    {
                                        double v = pSrc[i];
                                        pDst[i] = v;
                                        lastVal = v;
                                        hasVal = true;
                                    }
                                    else if (hasVal)
                                    {
                                        pDst[i] = lastVal;
                                    }

                                    if (hasVal)
                                    {
                                        resWord |= (1ul << (i - startIdx));
                                    }

                                    shiftedWord <<= 1;
                                }
                            }
                        }

                        if (w == wordCount - 1 && n % 64 != 0)
                        {
                            resWord |= (ulong.MaxValue << (n % 64));
                        }
                        pResBits[w] = resWord;
                    }
                }
                return result;
            }

            double fillVal = 0;
            bool found = false;

            if (strategy == FillStrategy.Min)
            {
                double min = double.MaxValue;
                for (int i = 0; i < n; i++) if (mask.IsValid(i)) { min = Math.Min(min, srcSpan[i]); found = true; }
                fillVal = min;
            }
            else if (strategy == FillStrategy.Max)
            {
                double max = double.MinValue;
                for (int i = 0; i < n; i++) if (mask.IsValid(i)) { max = Math.Max(max, srcSpan[i]); found = true; }
                fillVal = max;
            }
            else if (strategy == FillStrategy.Mean)
            {
                double sum = 0; int count = 0;
                for (int i = 0; i < n; i++) if (mask.IsValid(i)) { sum += srcSpan[i]; count++; found = true; }
                if (count > 0) fillVal = sum / count;
            }
            else if (strategy == FillStrategy.Zero) { fillVal = 0.0; found = true; }
            else if (strategy == FillStrategy.One) { fillVal = 1.0; found = true; }

            if (!found) return result;

            Memory.ValidityMask.BulkFillNulls(srcSpan, resSpan, mask, fillVal, result.ValidityMask);
            return result;
        }
        private static ISeries FillUtf8View(Data.Utf8ViewSeries source, FillStrategy strategy)
        {
            int n = source.Length;
            var result = new Data.Utf8ViewSeries(source.Name, n);
            if (n == 0) return result;

            result.AttachSourceBuffers(source.DataBuffers.ToArray(), out _);
            var srcViews = source.Views;
            var dstViews = result.ViewsMemory.Span;
            var srcMask = source.ValidityMask;
            var resMask = result.ValidityMask;

            if (strategy == FillStrategy.Forward)
            {
                bool hasLast = false;
                Data.StringView16 last = default;
                for (int i = 0; i < n; i++)
                {
                    if (srcMask.IsValid(i))
                    {
                        last = srcViews[i];
                        hasLast = true;
                        dstViews[i] = last;
                    }
                    else if (hasLast)
                    {
                        dstViews[i] = last;
                    }
                    else
                    {
                        resMask.SetNull(i);
                    }
                }
            }
            else if (strategy == FillStrategy.Backward)
            {
                bool hasLast = false;
                Data.StringView16 last = default;
                for (int i = n - 1; i >= 0; i--)
                {
                    if (srcMask.IsValid(i))
                    {
                        last = srcViews[i];
                        hasLast = true;
                        dstViews[i] = last;
                    }
                    else if (hasLast)
                    {
                        dstViews[i] = last;
                    }
                    else
                    {
                        resMask.SetNull(i);
                    }
                }
            }
            else if (strategy == FillStrategy.Zero)
            {
                var empty = Data.StringView16.FromInline(ReadOnlySpan<byte>.Empty);
                for (int i = 0; i < n; i++)
                {
                    dstViews[i] = srcMask.IsValid(i) ? srcViews[i] : empty;
                }
            }
            else
            {
                for (int i = 0; i < n; i++)
                {
                    if (srcMask.IsValid(i)) dstViews[i] = srcViews[i];
                    else resMask.SetNull(i);
                }
            }
            return result;
        }

        private static ISeries FillUtf8(Data.Utf8StringSeries source, FillStrategy strategy)
        {
            string?[] data = new string?[source.Length];
            string? lastValue = null;

            if (strategy == FillStrategy.Forward)
            {
                for (int i = 0; i < source.Length; i++)
                {
                    if (source.ValidityMask.IsValid(i)) { data[i] = source.GetString(i); lastValue = data[i]; }
                    else data[i] = lastValue;
                }
            }
            else if (strategy == FillStrategy.Backward)
            {
                for (int i = source.Length - 1; i >= 0; i--)
                {
                    if (source.ValidityMask.IsValid(i)) { data[i] = source.GetString(i); lastValue = data[i]; }
                    else data[i] = lastValue;
                }
            }
            else if (strategy == FillStrategy.Zero)
            {
                for (int i = 0; i < source.Length; i++)
                    data[i] = source.ValidityMask.IsValid(i) ? source.GetString(i) : "";
            }
            else
            {
                for (int i = 0; i < source.Length; i++)
                    data[i] = source.ValidityMask.IsValid(i) ? source.GetString(i) : null;
            }

            return Data.Utf8StringSeries.FromStrings(source.Name, data);
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private static unsafe void ForwardFillChunkInt32(
            int* pSrc, int* pDst, ulong* pBits, ulong* pResBits,
            int wStart, int wEnd, int n, int initVal, bool hasInitVal,
            out int outLastVal, out bool outHasVal)
        {
            int lastVal = initVal;
            bool hasVal = hasInitVal;
            int totalWords = (n + 63) / 64;

            for (int w = wStart; w < wEnd; w++)
            {
                ulong word = pBits[w];
                int startIdx = w * 64;
                int endIdx = startIdx + 64 > n ? n : startIdx + 64;
                int count = endIdx - startIdx;
                ulong resWord = 0;

                if (word == 0)
                {
                    if (hasVal)
                    {
                        new Span<int>(pDst + startIdx, count).Fill(lastVal);
                        resWord = ulong.MaxValue;
                    }
                }
                else if (word == ulong.MaxValue && count == 64)
                {
                    System.Runtime.CompilerServices.Unsafe.CopyBlock(
                        pDst + startIdx, pSrc + startIdx, 64 * sizeof(int));
                    lastVal = pSrc[endIdx - 1];
                    hasVal = true;
                    resWord = ulong.MaxValue;
                }
                else
                {
                    if (hasVal)
                    {
                        resWord = ulong.MaxValue;
                        ulong wBits = word;
                        int i = startIdx;
                        int unrolledLimit = startIdx + (count & ~7);
                        for (; i < unrolledLimit; i += 8)
                        {
                            byte b = (byte)wBits;
                            if (b == 0xFF)
                            {
                                pDst[i] = pSrc[i];
                                pDst[i + 1] = pSrc[i + 1];
                                pDst[i + 2] = pSrc[i + 2];
                                pDst[i + 3] = pSrc[i + 3];
                                pDst[i + 4] = pSrc[i + 4];
                                pDst[i + 5] = pSrc[i + 5];
                                pDst[i + 6] = pSrc[i + 6];
                                pDst[i + 7] = pSrc[i + 7];
                                lastVal = pSrc[i + 7];
                            }
                            else if (b == 0)
                            {
                                pDst[i] = lastVal;
                                pDst[i + 1] = lastVal;
                                pDst[i + 2] = lastVal;
                                pDst[i + 3] = lastVal;
                                pDst[i + 4] = lastVal;
                                pDst[i + 5] = lastVal;
                                pDst[i + 6] = lastVal;
                                pDst[i + 7] = lastVal;
                            }
                            else
                            {
                                if ((b & 0x01) != 0) lastVal = pSrc[i];
                                pDst[i] = lastVal;
                                if ((b & 0x02) != 0) lastVal = pSrc[i + 1];
                                pDst[i + 1] = lastVal;
                                if ((b & 0x04) != 0) lastVal = pSrc[i + 2];
                                pDst[i + 2] = lastVal;
                                if ((b & 0x08) != 0) lastVal = pSrc[i + 3];
                                pDst[i + 3] = lastVal;
                                if ((b & 0x10) != 0) lastVal = pSrc[i + 4];
                                pDst[i + 4] = lastVal;
                                if ((b & 0x20) != 0) lastVal = pSrc[i + 5];
                                pDst[i + 5] = lastVal;
                                if ((b & 0x40) != 0) lastVal = pSrc[i + 6];
                                pDst[i + 6] = lastVal;
                                if ((b & 0x80) != 0) lastVal = pSrc[i + 7];
                                pDst[i + 7] = lastVal;
                            }
                            wBits >>= 8;
                        }
                        for (; i < endIdx; i++)
                        {
                            if ((wBits & 1) != 0) lastVal = pSrc[i];
                            pDst[i] = lastVal;
                            wBits >>= 1;
                        }
                    }
                    else
                    {
                        ulong bit = 1;
                        for (int i = startIdx; i < endIdx; i++)
                        {
                            if ((word & 1) == 1)
                            {
                                int v = pSrc[i];
                                pDst[i] = v;
                                lastVal = v;
                                hasVal = true;
                            }
                            else if (hasVal)
                            {
                                pDst[i] = lastVal;
                            }

                            if (hasVal)
                            {
                                resWord |= bit;
                            }

                            word >>= 1;
                            bit <<= 1;
                        }
                    }
                }

                if (w == totalWords - 1 && n % 64 != 0)
                {
                    resWord |= (ulong.MaxValue << (n % 64));
                }
                pResBits[w] = resWord;
            }
            outLastVal = lastVal;
            outHasVal = hasVal;
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private static unsafe void ForwardFillChunkFloat64(
            double* pSrc, double* pDst, ulong* pBits, ulong* pResBits,
            int wStart, int wEnd, int n, double initVal, bool hasInitVal,
            out double outLastVal, out bool outHasVal)
        {
            double lastVal = initVal;
            bool hasVal = hasInitVal;
            int totalWords = (n + 63) / 64;

            for (int w = wStart; w < wEnd; w++)
            {
                ulong word = pBits[w];
                int startIdx = w * 64;
                int endIdx = startIdx + 64 > n ? n : startIdx + 64;
                int count = endIdx - startIdx;
                ulong resWord = 0;

                if (word == 0)
                {
                    if (hasVal)
                    {
                        new Span<double>(pDst + startIdx, count).Fill(lastVal);
                        resWord = ulong.MaxValue;
                    }
                }
                else if (word == ulong.MaxValue && count == 64)
                {
                    System.Runtime.CompilerServices.Unsafe.CopyBlock(
                        pDst + startIdx, pSrc + startIdx, 64 * sizeof(double));
                    lastVal = pSrc[endIdx - 1];
                    hasVal = true;
                    resWord = ulong.MaxValue;
                }
                else
                {
                    if (hasVal)
                    {
                        resWord = ulong.MaxValue;
                        ulong wBits = word;
                        int i = startIdx;
                        int unrolledLimit = startIdx + (count & ~7);
                        for (; i < unrolledLimit; i += 8)
                        {
                            byte b = (byte)wBits;
                            if (b == 0xFF)
                            {
                                pDst[i] = pSrc[i];
                                pDst[i + 1] = pSrc[i + 1];
                                pDst[i + 2] = pSrc[i + 2];
                                pDst[i + 3] = pSrc[i + 3];
                                pDst[i + 4] = pSrc[i + 4];
                                pDst[i + 5] = pSrc[i + 5];
                                pDst[i + 6] = pSrc[i + 6];
                                pDst[i + 7] = pSrc[i + 7];
                                lastVal = pSrc[i + 7];
                            }
                            else if (b == 0)
                            {
                                pDst[i] = lastVal;
                                pDst[i + 1] = lastVal;
                                pDst[i + 2] = lastVal;
                                pDst[i + 3] = lastVal;
                                pDst[i + 4] = lastVal;
                                pDst[i + 5] = lastVal;
                                pDst[i + 6] = lastVal;
                                pDst[i + 7] = lastVal;
                            }
                            else
                            {
                                if ((b & 0x01) != 0) lastVal = pSrc[i];
                                pDst[i] = lastVal;
                                if ((b & 0x02) != 0) lastVal = pSrc[i + 1];
                                pDst[i + 1] = lastVal;
                                if ((b & 0x04) != 0) lastVal = pSrc[i + 2];
                                pDst[i + 2] = lastVal;
                                if ((b & 0x08) != 0) lastVal = pSrc[i + 3];
                                pDst[i + 3] = lastVal;
                                if ((b & 0x10) != 0) lastVal = pSrc[i + 4];
                                pDst[i + 4] = lastVal;
                                if ((b & 0x20) != 0) lastVal = pSrc[i + 5];
                                pDst[i + 5] = lastVal;
                                if ((b & 0x40) != 0) lastVal = pSrc[i + 6];
                                pDst[i + 6] = lastVal;
                                if ((b & 0x80) != 0) lastVal = pSrc[i + 7];
                                pDst[i + 7] = lastVal;
                            }
                            wBits >>= 8;
                        }
                        for (; i < endIdx; i++)
                        {
                            if ((wBits & 1) != 0) lastVal = pSrc[i];
                            pDst[i] = lastVal;
                            wBits >>= 1;
                        }
                    }
                    else
                    {
                        ulong bit = 1;
                        for (int i = startIdx; i < endIdx; i++)
                        {
                            if ((word & 1) == 1)
                            {
                                double v = pSrc[i];
                                pDst[i] = v;
                                lastVal = v;
                                hasVal = true;
                            }
                            else if (hasVal)
                            {
                                pDst[i] = lastVal;
                            }

                            if (hasVal)
                            {
                                resWord |= bit;
                            }

                            word >>= 1;
                            bit <<= 1;
                        }
                    }
                }

                if (w == totalWords - 1 && n % 64 != 0)
                {
                    resWord |= (ulong.MaxValue << (n % 64));
                }
                pResBits[w] = resWord;
            }
            outLastVal = lastVal;
            outHasVal = hasVal;
        }
    }
}
