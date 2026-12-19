namespace Glacier.Polaris.Tests;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using CsCheck;
using Glacier.Polaris.Compute;
using Glacier.Polaris.Data;
using Xunit;

/// <summary>
/// Deterministic CsCheck property-based SIMD == scalar equivalence and Utf8ViewSeries/Utf8StringSeries
/// isomorphism shrinking suite (Phase 2).
/// </summary>
public sealed class CsCheckSimdAndViewPropertyTests
{
    private static readonly int[] PrimeLengths = [0, 1, 2, 3, 7, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 257, 1021, 1025];
    private static readonly int[] ViewLengths = [0, 1, 2, 3, 7, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 257];

    private static readonly Gen<string?> EdgeStringGen = Gen.OneOf<string?>(
        null,
        "",
        "a",
        "aaaa",
        "aaaab",
        "aaaa_exact12",   // exact 12-byte inline boundary
        "aaaa_exact13!",  // exact 13-byte heap boundary
        "aaaa_long_shared_prefix_alpha_001",
        "aaaa_long_shared_prefix_beta_002",
        "London",
        "Paris",
        "東京タワー_展望台",
        "😀_emoji_view_1234567890"
    );

    [Fact]
    public void Int32_And_Float64_SimdAggregationsFiltersAndSort_MatchScalarOracle()
    {
        var intGen = Gen.OneOf(PrimeLengths).SelectMany(len =>
            Gen.Select(
                Gen.Frequency((4, Gen.Int[-10_000, 10_000]), (1, Gen.OneOf(int.MinValue, -1, 0, 1, int.MaxValue))).Array[len],
                Gen.Int[-1000, 1000]));

        intGen.Sample((vals, threshold) =>
        {
            long expectedSum = 0;
            for (int i = 0; i < vals.Length; i++) expectedSum += vals[i];
            Assert.Equal(expectedSum, AggregationKernels.SumInt32(vals));

            FilterOperation[] ops =
            [
                FilterOperation.Equal, FilterOperation.NotEqual,
                FilterOperation.LessThan, FilterOperation.LessThanOrEqual,
                FilterOperation.GreaterThan, FilterOperation.GreaterThanOrEqual
            ];
            foreach (FilterOperation op in ops)
            {
                var (rented, count) = FilterKernels.Filter(vals.AsSpan(), threshold, op);
                try
                {
                    var expected = new List<int>();
                    for (int i = 0; i < vals.Length; i++)
                    {
                        bool match = op switch
                        {
                            FilterOperation.Equal => vals[i] == threshold,
                            FilterOperation.NotEqual => vals[i] != threshold,
                            FilterOperation.LessThan => vals[i] < threshold,
                            FilterOperation.LessThanOrEqual => vals[i] <= threshold,
                            FilterOperation.GreaterThan => vals[i] > threshold,
                            FilterOperation.GreaterThanOrEqual => vals[i] >= threshold,
                            _ => false
                        };
                        if (match) expected.Add(i);
                    }
                    Assert.Equal(expected.Count, count);
                    for (int i = 0; i < count; i++) Assert.Equal(expected[i], rented[i]);
                }
                finally
                {
                    System.Buffers.ArrayPool<int>.Shared.Return(rented);
                }
            }

            int[] sorted = (int[])vals.Clone();
            int[] expectedSort = (int[])vals.Clone();
            SortKernels.Sort(sorted);
            Array.Sort(expectedSort);
            Assert.Equal(expectedSort, sorted);
        }, seed: "000000000031", iter: 120);

        var dblGen = Gen.OneOf(PrimeLengths).SelectMany(len =>
            Gen.Frequency(
                (5, Gen.Double[-1e4, 1e4]),
                (1, Gen.OneOf(0.0, -0.0, double.PositiveInfinity, double.NegativeInfinity, double.NaN, BitConverter.UInt64BitsToDouble(0x7FF8_0000_0000_1234UL)))
            ).Array[len]);

        dblGen.Sample(vals =>
        {
            double expectedSum = 0;
            bool hasNaN = false;
            for (int i = 0; i < vals.Length; i++)
            {
                if (double.IsNaN(vals[i])) hasNaN = true;
                expectedSum += vals[i];
            }

            double actualSum = AggregationKernels.SumFloat64(vals);
            if (hasNaN || double.IsNaN(expectedSum))
            {
                Assert.True(double.IsNaN(actualSum));
            }
            else if (double.IsInfinity(expectedSum))
            {
                Assert.Equal(expectedSum, actualSum);
            }
            else
            {
                double tol = 1e-9 * Math.Max(1.0, Math.Abs(expectedSum) + vals.Length);
                Assert.True(Math.Abs(expectedSum - actualSum) <= tol, $"SumFloat64 mismatch: {expectedSum} vs {actualSum}");
            }
        }, seed: "000000000032", iter: 120);
    }

    [Fact]
    public void Utf8ViewSeries_IsomorphicToUtf8StringSeries_AcrossComparisonsPredicatesHashGroupByJoinAndSort()
    {
        var gen = Gen.OneOf(ViewLengths).SelectMany(len =>
            Gen.Select(
                EdgeStringGen.Array[len],
                EdgeStringGen.Array[len],
                Gen.OneOf("aaaa", "aaaa_exact12", "aaaa_long", "London", "展望台", "")));

        gen.Sample((leftArr, rightArr, probe) =>
        {
            int n = leftArr.Length;
            byte[] probeUtf8 = Encoding.UTF8.GetBytes(probe);

            using var lv = Utf8ViewSeries.FromStrings("s", leftArr);
            using var ls = Utf8StringSeries.FromStrings("s", leftArr);
            using var rv = Utf8ViewSeries.FromStrings("r", rightArr);
            using var rs = Utf8StringSeries.FromStrings("r", rightArr);

            // Hash parity (bit-exact 64-bit FNV-1a)
            using var hv = HashKernels.Hash(lv);
            using var hs = HashKernels.Hash(ls);
            for (int i = 0; i < n; i++)
            {
                Assert.Equal(hs.ValidityMask.IsValid(i), hv.ValidityMask.IsValid(i));
                if (hs.ValidityMask.IsValid(i)) Assert.Equal(hs.Memory.Span[i], hv.Memory.Span[i]);
            }

            // StartsWith / EndsWith / Contains parity against managed string oracle
            using var sw = StringViewKernels.StartsWithSeries(lv, probeUtf8);
            using var ew = StringViewKernels.EndsWithSeries(lv, probeUtf8);
            using var ct = StringViewKernels.ContainsSeries(lv, probeUtf8);
            using var lens = StringViewKernels.Lengths(lv);
            for (int i = 0; i < n; i++)
            {
                string? s = leftArr[i];
                if (s is null)
                {
                    Assert.True(sw.ValidityMask.IsNull(i));
                    Assert.True(ew.ValidityMask.IsNull(i));
                    Assert.True(ct.ValidityMask.IsNull(i));
                    Assert.True(lens.ValidityMask.IsNull(i));
                }
                else
                {
                    Assert.Equal(s.StartsWith(probe, StringComparison.Ordinal), sw.Memory.Span[i]);
                    Assert.Equal(s.EndsWith(probe, StringComparison.Ordinal), ew.Memory.Span[i]);
                    Assert.Equal(s.Contains(probe, StringComparison.Ordinal), ct.Memory.Span[i]);
                    Assert.Equal(Encoding.UTF8.GetByteCount(s), lens.Memory.Span[i]);
                }
            }

            // CompareScalar & Compare & CompareMixed parity against independent UTF-8 byte oracle
            FilterOperation[] ops =
            [
                FilterOperation.Equal, FilterOperation.NotEqual,
                FilterOperation.LessThan, FilterOperation.LessThanOrEqual,
                FilterOperation.GreaterThan, FilterOperation.GreaterThanOrEqual
            ];
            foreach (FilterOperation op in ops)
            {
                using var cScalar = StringViewKernels.CompareScalar(lv, probeUtf8, op);
                using var cPure = StringViewKernels.Compare(lv, rv, op);
                using var cMixed = StringViewKernels.CompareMixed(lv, rs, op);
                for (int i = 0; i < n; i++)
                {
                    if (leftArr[i] is null || rightArr[i] is null)
                    {
                        Assert.True(cPure.ValidityMask.IsNull(i));
                        Assert.True(cMixed.ValidityMask.IsNull(i));
                    }
                    else
                    {
                        int pairCmp = Encoding.UTF8.GetBytes(leftArr[i]!).AsSpan().SequenceCompareTo(Encoding.UTF8.GetBytes(rightArr[i]!));
                        bool pairExp = op switch
                        {
                            FilterOperation.Equal => pairCmp == 0,
                            FilterOperation.NotEqual => pairCmp != 0,
                            FilterOperation.LessThan => pairCmp < 0,
                            FilterOperation.LessThanOrEqual => pairCmp <= 0,
                            FilterOperation.GreaterThan => pairCmp > 0,
                            FilterOperation.GreaterThanOrEqual => pairCmp >= 0,
                            _ => false
                        };
                        Assert.True(cPure.ValidityMask.IsValid(i));
                        Assert.True(cMixed.ValidityMask.IsValid(i));
                        Assert.Equal(pairExp, cPure.Memory.Span[i]);
                        Assert.Equal(pairExp, cMixed.Memory.Span[i]);
                    }

                    if (leftArr[i] is null)
                    {
                        Assert.True(cScalar.ValidityMask.IsNull(i));
                    }
                    else
                    {
                        int cmp = Encoding.UTF8.GetBytes(leftArr[i]!).AsSpan().SequenceCompareTo(probeUtf8);
                        bool exp = op switch
                        {
                            FilterOperation.Equal => cmp == 0,
                            FilterOperation.NotEqual => cmp != 0,
                            FilterOperation.LessThan => cmp < 0,
                            FilterOperation.LessThanOrEqual => cmp <= 0,
                            FilterOperation.GreaterThan => cmp > 0,
                            FilterOperation.GreaterThanOrEqual => cmp >= 0,
                            _ => false
                        };
                        Assert.Equal(exp, cScalar.Memory.Span[i]);
                    }
                }
            }

            // ArgSort must be a valid permutation of 0..n-1, nulls strictly last, non-nulls in UTF-8 ascending order
            int[] viewOrder = StringViewKernels.ArgSort(lv);
            Assert.Equal(n, viewOrder.Length);
            bool[] seen = new bool[n];
            bool sawNull = false;
            for (int i = 0; i < n; i++)
            {
                int idx = viewOrder[i];
                Assert.InRange(idx, 0, n - 1);
                Assert.False(seen[idx], $"Duplicate index {idx} in ArgSort output.");
                seen[idx] = true;

                string? cur = leftArr[idx];
                if (cur is null)
                {
                    sawNull = true;
                }
                else
                {
                    Assert.False(sawNull, "Non-null string appeared after null in ArgSort output.");
                    if (i > 0 && leftArr[viewOrder[i - 1]] is string prev)
                    {
                        Assert.True(Encoding.UTF8.GetBytes(prev).AsSpan().SequenceCompareTo(Encoding.UTF8.GetBytes(cur)) <= 0);
                    }
                }
            }

            // Exact UniqueIndices sequence parity
            var uv = UniqueKernels.UniqueIndices(lv);
            var us = UniqueKernels.UniqueIndices(ls);
            Assert.Equal(us, uv);

            // GroupBy.Count & Join row-count parity
            using var dfView = new DataFrame([lv.Clone(), new Int32Series("v", Enumerable.Range(0, n).ToArray())]);
            using var dfStr = new DataFrame([ls.Clone(), new Int32Series("v", Enumerable.Range(0, n).ToArray())]);
            using var gbView = dfView.Lazy().GroupBy("s").Agg(Expr.Col("v").Count().Alias("cnt")).Collect().GetAwaiter().GetResult();
            using var gbStr = dfStr.Lazy().GroupBy("s").Agg(Expr.Col("v").Count().Alias("cnt")).Collect().GetAwaiter().GetResult();
            Assert.Equal(gbStr.RowCount, gbView.RowCount);

            if (n > 0)
            {
                using var dfRight = new DataFrame([Utf8ViewSeries.FromStrings("s", rightArr), new Int32Series("rv", Enumerable.Range(0, n).ToArray())]);
                using var jView = dfView.Join(dfRight, "s", JoinType.Inner);
                using var dfRightStr = new DataFrame([Utf8StringSeries.FromStrings("s", rightArr), new Int32Series("rv", Enumerable.Range(0, n).ToArray())]);
                using var jStr = dfStr.Join(dfRightStr, "s", JoinType.Inner);
                Assert.Equal(jStr.RowCount, jView.RowCount);
            }
        }, seed: "000000000033", iter: 120);
    }
}
