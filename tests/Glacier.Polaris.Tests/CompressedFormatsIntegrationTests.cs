using System;
using System.IO;
using System.Linq;
using System.Text;
using CsCheck;
using Glacier.Formats.Encoding;
using Glacier.Polaris.Compute;
using Glacier.Polaris.Data;
using Glacier.Polaris.Memory;
using Xunit;

namespace Glacier.Polaris.Tests;

public sealed class CompressedFormatsIntegrationTests
{
    private static readonly int[] PrimeAndBoundaryLengths =
        [0, 1, 2, 3, 7, 17, 31, 63, 64, 65, 127, 257, 1021, 1023, 1024, 1025, 2047, 2048, 2049, 2053];

    private static readonly FilterOperation[] AllOps =
    [
        FilterOperation.Equal,
        FilterOperation.NotEqual,
        FilterOperation.GreaterThan,
        FilterOperation.GreaterThanOrEqual,
        FilterOperation.LessThan,
        FilterOperation.LessThanOrEqual
    ];

    private static bool EvalDouble(double value, double threshold, FilterOperation op) => op switch
    {
        FilterOperation.Equal => value == threshold,
        FilterOperation.NotEqual => value != threshold,
        FilterOperation.GreaterThan => value > threshold,
        FilterOperation.GreaterThanOrEqual => value >= threshold,
        FilterOperation.LessThan => value < threshold,
        FilterOperation.LessThanOrEqual => value <= threshold,
        _ => throw new ArgumentOutOfRangeException(nameof(op))
    };

    private static bool EvalInt(int value, int threshold, FilterOperation op) => op switch
    {
        FilterOperation.Equal => value == threshold,
        FilterOperation.NotEqual => value != threshold,
        FilterOperation.GreaterThan => value > threshold,
        FilterOperation.GreaterThanOrEqual => value >= threshold,
        FilterOperation.LessThan => value < threshold,
        FilterOperation.LessThanOrEqual => value <= threshold,
        _ => throw new ArgumentOutOfRangeException(nameof(op))
    };

    // =========================================================================
    // 1. ALP (AlpCodec) tests
    // =========================================================================

    [Fact]
    public void Alp_TryReadZoneMap_HandlesValidTruncatedAndCorruptBuffers()
    {
        byte[] valid = CompressedColumnBridge.EncodeAlpDoubles([-12.5, 0.0, 42.25]);
        Assert.True(CompressedColumnBridge.TryReadZoneMap(valid, out var zm));
        Assert.Equal(-12.5, zm.Min);
        Assert.Equal(42.25, zm.Max);
        Assert.True(zm.HasAnyFinite);
        Assert.False(zm.HasNaN);
        Assert.False(zm.HasNonFinite);

        byte[] empty = CompressedColumnBridge.EncodeAlpDoubles([]);
        Assert.True(CompressedColumnBridge.TryReadZoneMap(empty, out var emptyZm));
        Assert.False(emptyZm.HasAnyFinite);
        Assert.False(emptyZm.HasNaN);
        Assert.False(emptyZm.HasNonFinite);

        // Truncated
        Assert.False(CompressedColumnBridge.TryReadZoneMap(valid.AsSpan(0, AlpCodec.HeaderSize - 1), out _));

        // Corrupt magic
        byte[] badMagic = (byte[])valid.Clone();
        badMagic[0] ^= 0xFF;
        Assert.False(CompressedColumnBridge.TryReadZoneMap(badMagic, out _));

        // Invalid reserved flag bit
        byte[] badFlags = (byte[])valid.Clone();
        badFlags[9] = 0x80;
        Assert.False(CompressedColumnBridge.TryReadZoneMap(badFlags, out _));

        // Float32 ALP1 stream rejected by double decoder and filter (even when prunable)
        byte[] float32Stream = AlpCodec.CompressFloats([1.0f, 2.0f, 3.0f]);
        Assert.True(CompressedColumnBridge.TryReadZoneMap(float32Stream, out _));
        Assert.Throws<InvalidDataException>(() => CompressedColumnBridge.DecodeAlpDoubles(float32Stream));
        Assert.Throws<InvalidDataException>(() =>
            CompressedColumnBridge.FilterAlpDoubles(float32Stream, 100.0, FilterOperation.GreaterThan, null, out _));
    }

    [Fact]
    public void Alp_ZoneMapPruning_SkipsDecompressionOnSkipAndAllMatch_AndHandlesSpecialDoubles()
    {
        // Finite block [10.0, 50.0] with nulls (null slots canonicalized to valid value so zone map stays tight).
        double?[] finiteWithNulls = [null, 10.0, 20.0, null, 50.0, 30.0];
        using var finiteSeries = Float64Series.FromValues("x", finiteWithNulls);
        var block = CompressedColumnBridge.EncodeAlpDoubles(finiteSeries);

        // Pruned -> Decompressed == false
        using (var res = CompressedColumnBridge.FilterAlpDoubles(block, 50.0, FilterOperation.GreaterThan, out var stats))
        {
            Assert.Equal(BlockPruneResult.Skip, stats.PruneResult);
            Assert.False(stats.Decompressed);
            Assert.Equal(0, stats.MatchCount);
            Assert.True(res.ValidityMask.IsNull(0));
            Assert.True(res.ValidityMask.IsNull(3));
            Assert.False(res[1]);
        }

        // AllMatch with nulls -> Decompressed == false, valid rows true, null rows null/false
        using (var res = CompressedColumnBridge.FilterAlpDoubles(block, 10.0, FilterOperation.GreaterThanOrEqual, out var stats))
        {
            Assert.Equal(BlockPruneResult.AllMatch, stats.PruneResult);
            Assert.False(stats.Decompressed);
            Assert.Equal(4, stats.MatchCount);
            Assert.True(res.ValidityMask.IsNull(0));
            Assert.False(res[0]);
            Assert.True(res.ValidityMask.IsNull(3));
            Assert.False(res[3]);
            Assert.True(res[1]);
            Assert.True(res[2]);
            Assert.True(res[4]);
            Assert.True(res[5]);
        }

        // Partial -> Decompressed == true
        using (var res = CompressedColumnBridge.FilterAlpDoubles(block, 20.0, FilterOperation.GreaterThan, out var stats))
        {
            Assert.Equal(BlockPruneResult.Partial, stats.PruneResult);
            Assert.True(stats.Decompressed);
            Assert.Equal(2, stats.MatchCount);
            Assert.True(res.ValidityMask.IsNull(0));
            Assert.False(res[1]);
            Assert.False(res[2]);
            Assert.True(res.ValidityMask.IsNull(3));
            Assert.True(res[4]);
            Assert.True(res[5]);
        }

        // NaN threshold semantics
        using (var resEq = CompressedColumnBridge.FilterAlpDoubles(block, double.NaN, FilterOperation.Equal, out var eqStats))
        {
            Assert.Equal(BlockPruneResult.Skip, eqStats.PruneResult);
            Assert.False(eqStats.Decompressed);
            Assert.Equal(0, eqStats.MatchCount);
        }
        using (var resNe = CompressedColumnBridge.FilterAlpDoubles(block, double.NaN, FilterOperation.NotEqual, out var neStats))
        {
            Assert.Equal(BlockPruneResult.AllMatch, neStats.PruneResult);
            Assert.False(neStats.Decompressed);
            Assert.Equal(4, neStats.MatchCount);
            Assert.True(resNe.ValidityMask.IsNull(0));
        }

        // ±Infinity thresholds on finite block
        using (var r = CompressedColumnBridge.FilterAlpDoubles(block, double.PositiveInfinity, FilterOperation.GreaterThan, out var s))
        {
            Assert.Equal(BlockPruneResult.Skip, s.PruneResult);
            Assert.False(s.Decompressed);
        }
        using (var r = CompressedColumnBridge.FilterAlpDoubles(block, double.PositiveInfinity, FilterOperation.LessThan, out var s))
        {
            Assert.Equal(BlockPruneResult.AllMatch, s.PruneResult);
            Assert.False(s.Decompressed);
            Assert.Equal(4, s.MatchCount);
        }
        using (var r = CompressedColumnBridge.FilterAlpDoubles(block, double.NegativeInfinity, FilterOperation.LessThan, out var s))
        {
            Assert.Equal(BlockPruneResult.Skip, s.PruneResult);
            Assert.False(s.Decompressed);
        }
        using (var r = CompressedColumnBridge.FilterAlpDoubles(block, double.NegativeInfinity, FilterOperation.GreaterThan, out var s))
        {
            Assert.Equal(BlockPruneResult.AllMatch, s.PruneResult);
            Assert.False(s.Decompressed);
            Assert.Equal(4, s.MatchCount);
        }

        // Signed zeros [-0.0, +0.0]
        double[] signedZeros = [-0.0, +0.0, -0.0];
        using var zeroSeries = new Float64Series("z", signedZeros);
        var zeroBlock = CompressedColumnBridge.EncodeAlpDoubles(zeroSeries);
        using (var r = CompressedColumnBridge.FilterAlpDoubles(zeroBlock, +0.0, FilterOperation.Equal, out var s))
        {
            Assert.Equal(BlockPruneResult.AllMatch, s.PruneResult);
            Assert.False(s.Decompressed);
            Assert.Equal(3, s.MatchCount);
        }
        using (var r = CompressedColumnBridge.FilterAlpDoubles(zeroBlock, -0.0, FilterOperation.GreaterThan, out var s))
        {
            Assert.Equal(BlockPruneResult.Skip, s.PruneResult);
            Assert.False(s.Decompressed);
            Assert.Equal(0, s.MatchCount);
        }
        using (var r = CompressedColumnBridge.FilterAlpDoubles(zeroBlock, -0.0, FilterOperation.LessThan, out var s))
        {
            Assert.Equal(BlockPruneResult.Skip, s.PruneResult);
            Assert.False(s.Decompressed);
            Assert.Equal(0, s.MatchCount);
        }

        // Non-finite + finite block: == outside finite range is Skip; != outside finite range is AllMatch;
        // ordered comparisons against finite threshold are Partial; > +Inf is Skip; <= +Inf with NaN is Partial.
        double[] mixedNonFinite = [1.0, 2.0, double.PositiveInfinity, double.NegativeInfinity, double.NaN];
        using var mixedSeries = new Float64Series("m", mixedNonFinite);
        var mixedBlock = CompressedColumnBridge.EncodeAlpDoubles(mixedSeries);
        var mixedZm = mixedBlock.ReadZoneMap();
        Assert.True(mixedZm.HasAnyFinite);
        Assert.True(mixedZm.HasNonFinite);
        Assert.True(mixedZm.HasNaN);

        Assert.Equal(BlockPruneResult.Skip, CompressedColumnBridge.PruneBlock(in mixedZm, 5, 0, 99.0, FilterOperation.Equal));
        Assert.Equal(BlockPruneResult.AllMatch, CompressedColumnBridge.PruneBlock(in mixedZm, 5, 0, 99.0, FilterOperation.NotEqual));
        Assert.Equal(BlockPruneResult.Partial, CompressedColumnBridge.PruneBlock(in mixedZm, 5, 0, 99.0, FilterOperation.GreaterThan));
        Assert.Equal(BlockPruneResult.Skip, CompressedColumnBridge.PruneBlock(in mixedZm, 5, 0, double.PositiveInfinity, FilterOperation.GreaterThan));
        Assert.Equal(BlockPruneResult.Partial, CompressedColumnBridge.PruneBlock(in mixedZm, 5, 0, double.PositiveInfinity, FilterOperation.LessThanOrEqual));
        Assert.Equal(BlockPruneResult.Skip, CompressedColumnBridge.PruneBlock(in mixedZm, 5, 0, double.NegativeInfinity, FilterOperation.LessThan));
        Assert.Equal(BlockPruneResult.Partial, CompressedColumnBridge.PruneBlock(in mixedZm, 5, 0, double.NegativeInfinity, FilterOperation.GreaterThanOrEqual));

        // Non-finite WITHOUT NaN: <= +Inf and >= -Inf are AllMatch!
        double[] infOnly = [1.0, double.PositiveInfinity, double.NegativeInfinity];
        byte[] infBytes = CompressedColumnBridge.EncodeAlpDoubles(infOnly);
        Assert.True(CompressedColumnBridge.TryReadZoneMap(infBytes, out var infZm));
        Assert.True(infZm.HasNonFinite);
        Assert.False(infZm.HasNaN);
        Assert.Equal(BlockPruneResult.AllMatch, CompressedColumnBridge.PruneBlock(in infZm, 3, 0, double.PositiveInfinity, FilterOperation.LessThanOrEqual));
        Assert.Equal(BlockPruneResult.AllMatch, CompressedColumnBridge.PruneBlock(in infZm, 3, 0, double.NegativeInfinity, FilterOperation.GreaterThanOrEqual));
        Assert.Equal(BlockPruneResult.AllMatch, CompressedColumnBridge.PruneBlockRange(in infZm, 3, 0, double.NegativeInfinity, double.PositiveInfinity));
        Assert.Equal(BlockPruneResult.Partial, CompressedColumnBridge.PruneBlockRange(in mixedZm, 5, 0, double.NegativeInfinity, double.PositiveInfinity));

        // Range pruning checks
        var finiteZm = block.ReadZoneMap();
        Assert.Equal(BlockPruneResult.Skip, CompressedColumnBridge.PruneBlockRange(in finiteZm, 6, 2, 100.0, 200.0));
        Assert.Equal(BlockPruneResult.Skip, CompressedColumnBridge.PruneBlockRange(in finiteZm, 6, 2, double.NaN, 200.0));
        Assert.Equal(BlockPruneResult.Skip, CompressedColumnBridge.PruneBlockRange(in finiteZm, 6, 2, 40.0, 20.0));
        Assert.Equal(BlockPruneResult.AllMatch, CompressedColumnBridge.PruneBlockRange(in finiteZm, 6, 2, 5.0, 55.0));
        Assert.Equal(BlockPruneResult.Partial, CompressedColumnBridge.PruneBlockRange(in finiteZm, 6, 2, 15.0, 25.0));

        // All-null block
        using var allNullSeries = Float64Series.FromValues("n", [null, null, null]);
        var allNullBlock = CompressedColumnBridge.EncodeAlpDoubles(allNullSeries);
        using var allNullFiltered = CompressedColumnBridge.FilterAlpDoubles(allNullBlock, double.NaN, FilterOperation.NotEqual, out var allNullStats);
        Assert.Equal(BlockPruneResult.Skip, allNullStats.PruneResult);
        Assert.False(allNullStats.Decompressed);
        Assert.Equal(0, allNullStats.MatchCount);
        Assert.Equal(3, allNullFiltered.ValidityMask.NullCount);
    }

    [Fact]
    public void Alp_CsCheck_LosslessRoundTripAndFilterParity_AcrossPrimeLengthsAndSpecialValues()
    {
        var specialDoubleGen = Gen.OneOf(
            0.0, -0.0, 1.0, -1.0, 123.45, -9876.54321,
            double.NaN, double.PositiveInfinity, double.NegativeInfinity,
            double.Epsilon, -double.Epsilon, 1e100, -1e100, double.MaxValue, double.MinValue);

        var rowGen = Gen.OneOf(PrimeAndBoundaryLengths).SelectMany(len =>
            Gen.Select(
                Gen.Frequency(
                    (6, Gen.Double[-1000.0, 1000.0]),
                    (2, specialDoubleGen)).Array[len],
                Gen.Bool.Array[len], // true = valid, false = null
                Gen.Frequency(
                    (3, Gen.Double[-1000.0, 1000.0]),
                    (2, Gen.OneOf(0.0, -0.0, 10.0, -10.0, double.NaN, double.PositiveInfinity, double.NegativeInfinity))),
                Gen.OneOf(AllOps)));

        rowGen.Sample((values, validFlags, threshold, op) =>
        {
            int n = values.Length;
            using var series = new Float64Series("col", n);
            var span = series.Memory.Span;
            for (int i = 0; i < n; i++)
            {
                if (validFlags[i])
                {
                    span[i] = values[i];
                }
                else
                {
                    span[i] = double.NaN; // deliberate poison in null slot
                    series.ValidityMask.SetNull(i);
                }
            }

            var block = CompressedColumnBridge.EncodeAlpDoubles(series);
            using var decoded = CompressedColumnBridge.DecodeAlpDoubles(block, "col");
            Assert.Equal(n, decoded.Length);

            for (int i = 0; i < n; i++)
            {
                Assert.Equal(series.ValidityMask.IsNull(i), decoded.ValidityMask.IsNull(i));
                if (validFlags[i])
                {
                    ulong expectedBits = BitConverter.DoubleToUInt64Bits(values[i]);
                    ulong actualBits = BitConverter.DoubleToUInt64Bits(decoded[i]);
                    Assert.Equal(expectedBits, actualBits);
                }
            }

            using var filtered = CompressedColumnBridge.FilterAlpDoubles(block, threshold, op, out var stats);
            var maskDst = new ValidityMask(n);
            var maskStats = CompressedColumnBridge.FilterAlpDoublesToMask(
                block.Compressed.Span, threshold, op, block.ValidityMask, maskDst);

            int oracleMatches = 0;
            for (int i = 0; i < n; i++)
            {
                if (!validFlags[i])
                {
                    Assert.True(filtered.ValidityMask.IsNull(i));
                    Assert.False(filtered[i]);
                    Assert.False(maskDst.IsValid(i));
                }
                else
                {
                    bool expected = EvalDouble(values[i], threshold, op);
                    Assert.True(filtered.ValidityMask.IsValid(i));
                    Assert.Equal(expected, filtered[i]);
                    Assert.Equal(expected, maskDst.IsValid(i));
                    if (expected) oracleMatches++;
                }
            }

            Assert.Equal(oracleMatches, stats.MatchCount);
            Assert.Equal(oracleMatches, maskStats.MatchCount);
            Assert.Equal(stats.PruneResult, maskStats.PruneResult);
            Assert.Equal(stats.Decompressed, maskStats.Decompressed);
        }, iter: 80, seed: "polaris-alp-2026");
    }

    // =========================================================================
    // 2. FSST (FsstCodec) tests
    // =========================================================================

    [Fact]
    public void Fsst_Escape0xFF_And_UnseenBytes_RoundTripAndCompressedFilterParity()
    {
        // Train only on ASCII repetitive strings; test rows include literal 0xFF and unseen bytes (0x00, 0xFE, 0x80).
        byte[][] trainingSamples =
        [
            Encoding.ASCII.GetBytes("alpha_prefix_0001"),
            Encoding.ASCII.GetBytes("alpha_prefix_0002"),
            Encoding.ASCII.GetBytes("alpha_prefix_0003"),
            Encoding.ASCII.GetBytes("beta_region_0001")
        ];
        var codec = FsstCodec.Train(trainingSamples);

        byte[][] rows =
        [
            [],
            [0xFF],
            [0xFF, 0xFF, 0xFE, 0x00],
            [.. Encoding.ASCII.GetBytes("alpha_prefix_"), 0xFF, 0x80, 0x01],
            Encoding.ASCII.GetBytes("alpha_prefix_0001"),
            [0x00, 0x7F, 0xFF, 0xFE]
        ];

        var offsets = new int[rows.Length + 1];
        var compressedList = new System.Collections.Generic.List<byte>();
        int totalUncomp = 0;
        for (int i = 0; i < rows.Length; i++)
        {
            offsets[i] = compressedList.Count;
            totalUncomp += rows[i].Length;
            compressedList.AddRange(codec.Compress(rows[i]));
        }
        offsets[rows.Length] = compressedList.Count;

        var mask = new ValidityMask(rows.Length);
        var block = new FsstColumnBlock("raw", codec, rows.Length, totalUncomp, compressedList.ToArray(), offsets, mask);

        // Verify raw decompression byte-for-byte including 0xFF and unseen bytes
        for (int i = 0; i < rows.Length; i++)
        {
            byte[] buf = new byte[Math.Max(1, rows[i].Length * FsstCodec.MaxSymbolLength)];
            int len = codec.Decompress(block.GetCompressedRow(i), buf);
            Assert.Equal(rows[i], buf.AsSpan(0, len).ToArray());
        }

        // Verify EqualsCompressed / StartsWithCompressed via bridge
        ReadOnlySpan<byte> eqTarget = [.. Encoding.ASCII.GetBytes("alpha_prefix_"), 0xFF, 0x80, 0x01];
        using (var eqRes = CompressedColumnBridge.FilterFsstEquals(block, eqTarget))
        {
            Assert.False(eqRes[0]);
            Assert.False(eqRes[1]);
            Assert.False(eqRes[2]);
            Assert.True(eqRes[3]);
            Assert.False(eqRes[4]);
            Assert.False(eqRes[5]);
        }

        ReadOnlySpan<byte> escTarget = [0xFF, 0xFF];
        using (var swRes = CompressedColumnBridge.FilterFsstStartsWith(block, escTarget))
        {
            Assert.False(swRes[0]);
            Assert.False(swRes[1]);
            Assert.True(swRes[2]);
            Assert.False(swRes[3]);
            Assert.False(swRes[4]);
            Assert.False(swRes[5]);
        }

        // Empty prefix matches all non-null rows
        var maskDst = new ValidityMask(rows.Length);
        Assert.Equal(rows.Length, CompressedColumnBridge.FilterFsstStartsWithToMask(block, ReadOnlySpan<byte>.Empty, maskDst));
        Assert.Equal(0, maskDst.NullCount);

        // Exact empty target matches only row 0
        Assert.Equal(1, CompressedColumnBridge.FilterFsstEqualsToMask(block, ReadOnlySpan<byte>.Empty, maskDst));
        Assert.True(maskDst.IsValid(0));
        Assert.False(maskDst.IsValid(1));
    }

    [Fact]
    public void Fsst_Utf8ViewSeries_RoundTripAndLongStringArrayPoolPath_AndEdgeCases()
    {
        string longPrefix = new('P', 300); // > 256-byte stackalloc threshold
        string longMatch = longPrefix + "_needle_end_🚀";
        string longOther = longPrefix + "_other_end_東京";

        string?[] values = [null, "", "inline12byte", "outline_13byt", longMatch, longOther, "日本語テスト_UTF8_STRING"];
        using var src = Utf8ViewSeries.FromStrings("text", values);
        var block = CompressedColumnBridge.EncodeUtf8View(src);

        using var decoded = CompressedColumnBridge.DecodeToUtf8View(block);
        Assert.Equal(values.Length, decoded.Length);
        for (int i = 0; i < values.Length; i++)
        {
            Assert.Equal(values[i], decoded.GetString(i));
            Assert.Equal(values[i] == null, decoded.ValidityMask.IsNull(i));
        }

        // Verify inline descriptor preservation for <= 12 byte strings
        Assert.True(decoded.Views[1].IsInline);
        Assert.True(decoded.Views[2].IsInline);
        Assert.False(decoded.Views[3].IsInline);

        // Long (>256B) Equals and StartsWith through ArrayPool path
        using (var eq = CompressedColumnBridge.FilterFsstEquals(block, longMatch))
        {
            Assert.True(eq.ValidityMask.IsNull(0));
            Assert.False(eq[0]);
            Assert.True(eq[4]);
            Assert.False(eq[5]);
        }

        using (var sw = CompressedColumnBridge.FilterFsstStartsWith(block, longPrefix))
        {
            Assert.True(sw.ValidityMask.IsNull(0));
            Assert.False(sw[1]);
            Assert.True(sw[4]);
            Assert.True(sw[5]);
        }

        // Empty prefix keeps nulls null
        using (var emptySw = CompressedColumnBridge.FilterFsstStartsWith(block, ""))
        {
            Assert.True(emptySw.ValidityMask.IsNull(0));
            Assert.False(emptySw[0]);
            for (int i = 1; i < values.Length; i++)
                Assert.True(emptySw[i]);
        }

        // Empty & all-null Utf8ViewSeries
        using var empty = Utf8ViewSeries.FromStrings("empty", []);
        var emptyBlock = CompressedColumnBridge.EncodeUtf8View(empty);
        using var emptyDecoded = CompressedColumnBridge.DecodeToUtf8View(emptyBlock);
        Assert.Equal(0, emptyDecoded.Length);

        using var allNull = Utf8ViewSeries.FromStrings("allnull", [null, null]);
        var allNullBlock = CompressedColumnBridge.EncodeUtf8View(allNull);
        using var allNullDecoded = CompressedColumnBridge.DecodeToUtf8View(allNullBlock);
        Assert.Equal(2, allNullDecoded.ValidityMask.NullCount);

        // Defensive bounds checks
        Assert.Throws<ArgumentOutOfRangeException>(() => block.GetCompressedRow(-1));
        Assert.Throws<ArgumentOutOfRangeException>(() => block.GetCompressedRow(block.RowCount));
        Assert.Throws<ArgumentOutOfRangeException>(() => CompressedColumnBridge.EncodeUtf8View(src, maxSymbols: 256));

        // Scratch-size overflow and 8x over-rental regression guards
        Assert.Equal(0, CompressedColumnBridge.ComputeMaxFsstRowScratch(0, 0));
        Assert.Equal(8, CompressedColumnBridge.ComputeMaxFsstRowScratch(1, 5));
        Assert.Equal(12, CompressedColumnBridge.ComputeMaxFsstRowScratch(4, 4));
        Assert.Equal(300_000_000, CompressedColumnBridge.ComputeMaxFsstRowScratch(300_000_000, 300_000_000));
        Assert.Equal(16_000_000, CompressedColumnBridge.ComputeMaxFsstRowScratch(16_000_000, 16_000_000));
        Assert.Throws<ArgumentOutOfRangeException>(() => CompressedColumnBridge.ComputeMaxFsstRowScratch(-1, 10));
        Assert.Throws<ArgumentOutOfRangeException>(() => CompressedColumnBridge.ComputeMaxFsstRowScratch(10, -1));
    }

    [Fact]
    public void Fsst_CsCheck_Utf8ViewRoundTripAndPredicateParity_AcrossPrimeLengths()
    {
        var strGen = Gen.OneOf<string?>(
            null,
            "",
            "a",
            "exact12bytes",
            "exact13bytes!",
            "svc_prod_us_east_1_node_001",
            "svc_prod_us_east_1_node_002",
            "svc_stage_eu_west_1_node_001",
            "東京タワー_展望台_2026",
            "😀_emoji_payload_abcdef");

        var caseGen = Gen.OneOf(PrimeAndBoundaryLengths.Where(l => l <= 1025).ToArray()).SelectMany(len =>
            Gen.Select(
                strGen.Array[len],
                Gen.OneOf("", "a", "svc_prod", "svc_prod_us_east_1_node_001", "exact12bytes", "東京", "😀")));

        caseGen.Sample((values, needle) =>
        {
            using var src = Utf8ViewSeries.FromStrings("s", values);
            var block = CompressedColumnBridge.EncodeUtf8View(src);
            using var decoded = CompressedColumnBridge.DecodeToUtf8View(block);
            using var eq = CompressedColumnBridge.FilterFsstEquals(block, needle);
            using var sw = CompressedColumnBridge.FilterFsstStartsWith(block, needle);

            var eqMask = new ValidityMask(values.Length);
            var swMask = new ValidityMask(values.Length);
            int eqCount = CompressedColumnBridge.FilterFsstEqualsToMask(block, Encoding.UTF8.GetBytes(needle), eqMask);
            int swCount = CompressedColumnBridge.FilterFsstStartsWithToMask(block, Encoding.UTF8.GetBytes(needle), swMask);

            int oracleEq = 0;
            int oracleSw = 0;
            for (int i = 0; i < values.Length; i++)
            {
                Assert.Equal(values[i], decoded.GetString(i));
                if (values[i] == null)
                {
                    Assert.True(eq.ValidityMask.IsNull(i));
                    Assert.True(sw.ValidityMask.IsNull(i));
                    Assert.False(eq[i]);
                    Assert.False(sw[i]);
                    Assert.False(eqMask.IsValid(i));
                    Assert.False(swMask.IsValid(i));
                }
                else
                {
                    bool expEq = string.Equals(values[i], needle, StringComparison.Ordinal);
                    bool expSw = values[i]!.StartsWith(needle, StringComparison.Ordinal);
                    Assert.Equal(expEq, eq[i]);
                    Assert.Equal(expSw, sw[i]);
                    Assert.Equal(expEq, eqMask.IsValid(i));
                    Assert.Equal(expSw, swMask.IsValid(i));
                    if (expEq) oracleEq++;
                    if (expSw) oracleSw++;
                }
            }

            Assert.Equal(oracleEq, eqCount);
            Assert.Equal(oracleSw, swCount);
        }, iter: 40, seed: "polaris-fsst-2026");
    }

    // =========================================================================
    // 3. FastLanesTransposed1024 (FLMM1024) tests
    // =========================================================================

    [Fact]
    public void Flmm1024_MultiBlockPruning_SkipsUnpackForPrunedAllMatchAndAllNullBlocks()
    {
        // Block 0: [10..20], Block 1: all null, Block 2: [50..60], Block 3 (tail 17): [100..116]
        int total = 1024 * 3 + 17;
        using var series = new Int32Series("k", total);
        var span = series.Memory.Span;
        for (int i = 0; i < 1024; i++) span[i] = 10 + (i % 11);
        for (int i = 1024; i < 2048; i++)
        {
            span[i] = 999999; // poison
            series.ValidityMask.SetNull(i);
        }
        for (int i = 2048; i < 3072; i++) span[i] = 50 + (i % 11);
        for (int i = 3072; i < total; i++) span[i] = 100 + (i - 3072);

        var col = CompressedColumnBridge.EncodeInt32Flmm1024(series);
        Assert.Equal(4, col.BlockCount);
        Assert.True(col.GetBlockMeta(1).IsAllNull);

        // Query >= 55: Block 0 skipped, Block 1 all-null skipped, Block 2 unpacked (partial), Block 3 all-match!
        using var filtered = CompressedColumnBridge.FilterInt32Flmm1024(col, 55, FilterOperation.GreaterThanOrEqual, out var stats);
        Assert.Equal(2, stats.BlocksSkipped);
        Assert.Equal(1, stats.BlocksAllMatch);
        Assert.Equal(1, stats.BlocksUnpacked);

        var maskDst = new ValidityMask(total);
        var maskStats = CompressedColumnBridge.FilterInt32Flmm1024ToMask(col, 55, FilterOperation.GreaterThanOrEqual, maskDst);
        Assert.Equal(stats, maskStats);

        int expected = 0;
        for (int i = 0; i < total; i++)
        {
            if (series.ValidityMask.IsNull(i))
            {
                Assert.True(filtered.ValidityMask.IsNull(i));
                Assert.False(filtered[i]);
                Assert.False(maskDst.IsValid(i));
            }
            else
            {
                bool m = span[i] >= 55;
                Assert.Equal(m, filtered[i]);
                Assert.Equal(m, maskDst.IsValid(i));
                if (m) expected++;
            }
        }
        Assert.Equal(expected, stats.MatchCount);

        // Round-trip decode check
        using var decoded = CompressedColumnBridge.DecodeInt32Flmm1024(col);
        for (int i = 0; i < total; i++)
        {
            Assert.Equal(series.ValidityMask.IsNull(i), decoded.ValidityMask.IsNull(i));
            if (series.ValidityMask.IsValid(i))
                Assert.Equal(span[i], decoded[i]);
        }
    }

    [Fact]
    public void Flmm1024_FullInt32Domain_And_ConstantBlock_RoundTrip()
    {
        // Full 32-bit signed span (bitWidth == 32)
        int[] extremes = [int.MinValue, -1, 0, 1, int.MaxValue];
        using var extremeSeries = new Int32Series("ext", extremes);
        var extremeCol = CompressedColumnBridge.EncodeInt32Flmm1024(extremeSeries);
        Assert.Equal(32, extremeCol.GetBlockMeta(0).BitWidth);
        using var extremeDecoded = CompressedColumnBridge.DecodeInt32Flmm1024(extremeCol);
        Assert.Equal(extremes, extremeDecoded.Memory.Span.ToArray());

        foreach (var op in AllOps)
        {
            using var res = CompressedColumnBridge.FilterInt32Flmm1024(extremeCol, -1, op, out var stats);
            int matches = 0;
            for (int i = 0; i < extremes.Length; i++)
            {
                bool exp = EvalInt(extremes[i], -1, op);
                Assert.Equal(exp, res[i]);
                if (exp) matches++;
            }
            Assert.Equal(matches, stats.MatchCount);
        }

        // Constant block (bitWidth == 0)
        int[] constants = Enumerable.Repeat(-42, 1024).ToArray();
        using var constSeries = new Int32Series("c", constants);
        var constCol = CompressedColumnBridge.EncodeInt32Flmm1024(constSeries);
        Assert.Equal(0, constCol.GetBlockMeta(0).BitWidth);
        Assert.Equal(0, constCol.PackedByteLength);
        using var constRes = CompressedColumnBridge.FilterInt32Flmm1024(constCol, -42, FilterOperation.Equal, out var constStats);
        Assert.Equal(1, constStats.BlocksAllMatch);
        Assert.Equal(0, constStats.BlocksUnpacked);
        Assert.Equal(1024, constStats.MatchCount);
    }

    [Fact]
    public void Flmm1024_CsCheck_RoundTripAndScanParity_AcrossPrimeLengthsAndNulls()
    {
        var intValGen = Gen.Frequency(
            (5, Gen.Int[-500, 500]),
            (1, Gen.OneOf(int.MinValue, -1, 0, 1, int.MaxValue)));

        var caseGen = Gen.OneOf(PrimeAndBoundaryLengths).SelectMany(len =>
            Gen.Select(
                intValGen.Array[len],
                Gen.Bool.Array[len],
                intValGen,
                Gen.OneOf(AllOps)));

        caseGen.Sample((values, validFlags, threshold, op) =>
        {
            int n = values.Length;
            using var series = new Int32Series("i", n);
            var span = series.Memory.Span;
            for (int i = 0; i < n; i++)
            {
                if (validFlags[i])
                    span[i] = values[i];
                else
                {
                    span[i] = int.MaxValue;
                    series.ValidityMask.SetNull(i);
                }
            }

            var col = CompressedColumnBridge.EncodeInt32Flmm1024(series);
            using var decoded = CompressedColumnBridge.DecodeInt32Flmm1024(col);
            using var filtered = CompressedColumnBridge.FilterInt32Flmm1024(col, threshold, op, out var stats);
            var maskDst = new ValidityMask(n);
            var maskStats = CompressedColumnBridge.FilterInt32Flmm1024ToMask(col, threshold, op, maskDst);

            int oracleMatches = 0;
            for (int i = 0; i < n; i++)
            {
                Assert.Equal(series.ValidityMask.IsNull(i), decoded.ValidityMask.IsNull(i));
                if (!validFlags[i])
                {
                    Assert.True(filtered.ValidityMask.IsNull(i));
                    Assert.False(filtered[i]);
                    Assert.False(maskDst.IsValid(i));
                }
                else
                {
                    Assert.Equal(values[i], decoded[i]);
                    bool expected = EvalInt(values[i], threshold, op);
                    Assert.Equal(expected, filtered[i]);
                    Assert.Equal(expected, maskDst.IsValid(i));
                    if (expected) oracleMatches++;
                }
            }

            Assert.Equal(oracleMatches, stats.MatchCount);
            Assert.Equal(stats, maskStats);
        }, iter: 80, seed: "polaris-flmm-26");
    }
}
