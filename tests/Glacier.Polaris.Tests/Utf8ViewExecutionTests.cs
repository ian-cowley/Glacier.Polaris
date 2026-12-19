using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Glacier.Polaris.Compute;
using Glacier.Polaris.Data;
using Xunit;

namespace Glacier.Polaris.Tests;

public sealed class Utf8ViewExecutionTests
{
    private static readonly string?[] MixedSampleValues =
    [
        "",
        "abc",
        "abcd",
        "123456789012",          // exactly 12 UTF-8 bytes (inline boundary)
        "1234567890123",         // exactly 13 UTF-8 bytes (outline boundary)
        "aaaa_alpha_long_1",     // shared 4B prefix out-of-line
        "aaaa_alpha_long_2",     // shared 4B prefix out-of-line
        "München",               // multibyte UTF-8 inline (8 B)
        "東京タワー_展望台_チケット", // multibyte UTF-8 out-of-line
        null
    ];

    [Fact]
    public void Take_CopyTo_And_Concat_PreserveMultiChunkBufferIndices_AndValidateBounds()
    {
        using var s1 = Utf8ViewSeries.FromStrings("city", new string?[]
        {
            "London",
            "aaaa_chunk_one_long_value",
            null,
            "Paris"
        });
        using var s2 = Utf8ViewSeries.FromStrings("city", new string?[]
        {
            "bbbb_chunk_two_long_value",
            "東京タワー_展望台_チケット",
            "",
            "aaaa_chunk_one_long_value"
        });

        // CopyTo across distinct outline buffers
        using var combined = new Utf8ViewSeries("city", s1.Length + s2.Length);
        s1.CopyTo(combined, 0);
        s2.CopyTo(combined, s1.Length);

        Assert.Equal("London", combined.GetString(0));
        Assert.Equal("aaaa_chunk_one_long_value", combined.GetString(1));
        Assert.Null(combined.GetString(2));
        Assert.Equal("Paris", combined.GetString(3));
        Assert.Equal("bbbb_chunk_two_long_value", combined.GetString(4));
        Assert.Equal("東京タワー_展望台_チケット", combined.GetString(5));
        Assert.Equal("", combined.GetString(6));
        Assert.Equal("aaaa_chunk_one_long_value", combined.GetString(7));
        Assert.Equal(2, combined.DataBuffers.Length);

        // Zero-copy Take with -1 null sentinel
        using var taken = new Utf8ViewSeries("city", 4);
        s1.Take(taken, new[] { 1, -1, 2, 0 });
        Assert.Equal("aaaa_chunk_one_long_value", taken.GetString(0));
        Assert.True(taken.ValidityMask.IsNull(1));
        Assert.True(taken.ValidityMask.IsNull(2));
        Assert.Equal("London", taken.GetString(3));

        // Single-element Take from second chunk into target with existing buffers (tests remap)
        using var dstSingle = new Utf8ViewSeries("city", 2);
        s1.Take(dstSingle, 1, 0);
        s2.Take(dstSingle, 0, 1);
        Assert.Equal("aaaa_chunk_one_long_value", dstSingle.GetString(0));
        Assert.Equal("bbbb_chunk_two_long_value", dstSingle.GetString(1));

        // DataFrame.Concat preserves Utf8ViewSeries
        using var df1 = new DataFrame(new ISeries[] { s1.Clone() });
        using var df2 = new DataFrame(new ISeries[] { s2.Clone() });
        using var concat = DataFrame.Concat(new[] { df1, df2 });
        var concatCol = Assert.IsType<Utf8ViewSeries>(concat.GetColumn("city"));
        Assert.Equal(8, concatCol.Length);
        Assert.Equal("bbbb_chunk_two_long_value", concatCol.GetString(4));
        Assert.Equal("東京タワー_展望台_チケット", concatCol.GetString(5));

        // Self-copy / self-take & OOB validation
        Assert.Throws<ArgumentException>(() => s1.CopyTo(s1, 0));
        Assert.Throws<ArgumentException>(() => s1.Take(s1, new[] { 0 }));
        Assert.Throws<ArgumentException>(() => s1.Take(s1, 0, 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => s1.Take(taken, new[] { 99 }));
        Assert.Throws<ArgumentOutOfRangeException>(() => s1.Take(taken, new[] { -2 }));
        Assert.Throws<ArgumentOutOfRangeException>(() => s1.CopyTo(taken, 2));
    }

    [Fact]
    public void StringViewKernels_EndsWith_Contains_StartsWith_Lengths_And_CompareScalar_MatchUtf8()
    {
        using var view = Utf8ViewSeries.FromStrings("s", MixedSampleValues);
        using var utf8 = Utf8StringSeries.FromStrings("s", MixedSampleValues);

        // Lengths (O(1) descriptor read, null-preserving)
        using var lens = StringViewKernels.Lengths(view);
        for (int i = 0; i < MixedSampleValues.Length; i++)
        {
            if (MixedSampleValues[i] == null)
            {
                Assert.True(lens.ValidityMask.IsNull(i));
            }
            else
            {
                Assert.Equal(Encoding.UTF8.GetByteCount(MixedSampleValues[i]!), lens.Memory.Span[i]);
            }
        }

        // StartsWith / EndsWith / Contains across empty, inline, boundary, outline, multibyte
        foreach (string probe in new[] { "", "ab", "aaaa", "aaaa_alpha", "long_2", "123456789012", "1234567890123", "東京", "チケット", "nomatch" })
        {
            byte[] probeBytes = Encoding.UTF8.GetBytes(probe);
            using var sw = StringViewKernels.StartsWithSeries(view, probeBytes);
            using var ew = StringViewKernels.EndsWithSeries(view, probeBytes);
            using var ct = StringViewKernels.ContainsSeries(view, probeBytes);

            for (int i = 0; i < MixedSampleValues.Length; i++)
            {
                string? val = MixedSampleValues[i];
                if (val == null)
                {
                    Assert.True(sw.ValidityMask.IsNull(i));
                    Assert.True(ew.ValidityMask.IsNull(i));
                    Assert.True(ct.ValidityMask.IsNull(i));
                }
                else
                {
                    Assert.Equal(val.StartsWith(probe, StringComparison.Ordinal), sw.Memory.Span[i]);
                    Assert.Equal(val.EndsWith(probe, StringComparison.Ordinal), ew.Memory.Span[i]);
                    Assert.Equal(val.Contains(probe, StringComparison.Ordinal), ct.Memory.Span[i]);
                }
            }
        }

        // CompareScalar across all 6 operators with Kleene null propagation
        var ops = new[]
        {
            FilterOperation.Equal, FilterOperation.NotEqual,
            FilterOperation.LessThan, FilterOperation.LessThanOrEqual,
            FilterOperation.GreaterThan, FilterOperation.GreaterThanOrEqual
        };
        foreach (string rhs in new[] { "", "abc", "123456789012", "aaaa_alpha_long_1", "München", "東京タワー_展望台_チケット" })
        {
            byte[] rhsBytes = Encoding.UTF8.GetBytes(rhs);
            foreach (var op in ops)
            {
                using var res = StringViewKernels.CompareScalar(view, rhsBytes, op);
                for (int i = 0; i < MixedSampleValues.Length; i++)
                {
                    string? val = MixedSampleValues[i];
                    if (val == null)
                    {
                        Assert.True(res.ValidityMask.IsNull(i));
                        continue;
                    }
                    int cmp = Encoding.UTF8.GetBytes(val).AsSpan().SequenceCompareTo(rhsBytes);
                    bool expected = op switch
                    {
                        FilterOperation.Equal => cmp == 0,
                        FilterOperation.NotEqual => cmp != 0,
                        FilterOperation.LessThan => cmp < 0,
                        FilterOperation.LessThanOrEqual => cmp <= 0,
                        FilterOperation.GreaterThan => cmp > 0,
                        FilterOperation.GreaterThanOrEqual => cmp >= 0,
                        _ => false
                    };
                    Assert.Equal(expected, res.Memory.Span[i]);
                }
            }
        }

        // Mixed comparison parity (Utf8ViewSeries vs Utf8StringSeries)
        using var mixEq = StringViewKernels.CompareMixed(view, utf8, FilterOperation.Equal);
        for (int i = 0; i < view.Length; i++)
        {
            if (MixedSampleValues[i] == null) Assert.True(mixEq.ValidityMask.IsNull(i));
            else Assert.True(mixEq.Memory.Span[i]);
        }
    }

    [Fact]
    public async Task ExecutionEngine_Filter_Select_StringOps_Cast_And_Conditionals_WorkOnUtf8View()
    {
        using var df = new DataFrame(new ISeries[]
        {
            new Int32Series("id", new[] { 1, 2, 3, 4, 5, 6 }),
            Utf8ViewSeries.FromStrings("city", new string?[]
            {
                "London", "aaaa_alpha_long_1", "aaaa_alpha_long_2", "  München  ", null, "Paris"
            }),
            Utf8StringSeries.FromStrings("city_u8", new string?[]
            {
                "London", "aaaa_alpha_long_1", "aaaa_alpha_long_9", "  München  ", "FallbackCity_Long", "Paris"
            }),
            Utf8ViewSeries.FromStrings("num_str", new string?[] { "10.5", "20", "bad", null, "42.25", "7" })
        });

        // Filter with scalar literal (triggers CompareMixed fast path -> CompareScalar)
        using var filtered = await df.Lazy()
            .Filter(Expr.Col("city") == Expr.Lit("aaaa_alpha_long_1"))
            .Collect();
        Assert.Equal(1, filtered.RowCount);
        Assert.Equal(2, filtered.GetColumn("id").Get(0));
        Assert.IsType<Utf8ViewSeries>(filtered.GetColumn("city"));

        // Filter with mixed Utf8ViewSeries == Utf8StringSeries
        using var mixFiltered = await df.Lazy()
            .Filter(Expr.Col("city") == Expr.Col("city_u8"))
            .Collect();
        Assert.Equal(4, mixFiltered.RowCount);

        // String ops preserve Utf8ViewSeries
        using var projected = await df.Lazy().Select(
            Expr.Col("city").Str().StartsWith("aaaa_").Alias("sw"),
            Expr.Col("city").Str().EndsWith("long_2").Alias("ew"),
            Expr.Col("city").Str().Contains("alpha").Alias("ct"),
            Expr.Col("city").Str().Lengths().Alias("len"),
            Expr.Col("city").Str().Strip().Str().ToUppercase().Alias("up"),
            Expr.Col("city").Str().Replace("long", "short").Alias("rep"),
            Expr.Col("city_u8").Str().ToView().Alias("converted"),
            Expr.Col("city").FillNull(Expr.Col("city_u8")).Alias("coalesced"),
            Expr.Col("city").FillNull(FillStrategy.Forward).Alias("ffill"),
            Expr.When(Expr.Col("id") > 2).Then(Expr.Col("city")).Otherwise(Expr.Col("city_u8")).Alias("cond"),
            Expr.Col("num_str").Cast(typeof(double)).Alias("as_dbl"),
            Expr.Col("num_str").Cast(typeof(long)).Alias("as_lng"),
            Expr.Col("city").IsIn("London", "aaaa_alpha_long_2").Alias("isin"),
            Expr.Col("city").IsBetween("London", "Paris").Alias("isbet")
        ).Collect();

        Assert.Equal(false, projected.GetColumn("sw").Get(0));
        Assert.Equal(true, projected.GetColumn("sw").Get(1));
        Assert.Null(projected.GetColumn("sw").Get(4));
        Assert.Equal(true, projected.GetColumn("ew").Get(2));
        Assert.Equal(true, projected.GetColumn("ct").Get(1));
        Assert.Equal(6, projected.GetColumn("len").Get(0));
        Assert.IsType<Utf8ViewSeries>(projected.GetColumn("up"));
        Assert.Equal("MüNCHEN", projected.GetColumn("up").Get(3)); // ASCII-uppercase parity with StringKernels.ToUppercase
        Assert.Null(projected.GetColumn("up").Get(4));
        Assert.IsType<Utf8ViewSeries>(projected.GetColumn("rep"));
        Assert.Equal("aaaa_alpha_short_1", projected.GetColumn("rep").Get(1));
        Assert.IsType<Utf8ViewSeries>(projected.GetColumn("converted"));
        Assert.IsType<Utf8ViewSeries>(projected.GetColumn("coalesced"));
        Assert.Equal("FallbackCity_Long", projected.GetColumn("coalesced").Get(4));
        Assert.IsType<Utf8ViewSeries>(projected.GetColumn("ffill"));
        Assert.Equal("  München  ", projected.GetColumn("ffill").Get(4));
        Assert.IsType<Utf8ViewSeries>(projected.GetColumn("cond"));
        Assert.Equal("London", projected.GetColumn("cond").Get(0));
        Assert.Equal("aaaa_alpha_long_2", projected.GetColumn("cond").Get(2));
        Assert.Equal(10.5, projected.GetColumn("as_dbl").Get(0));
        Assert.Null(projected.GetColumn("as_dbl").Get(2));
        Assert.Equal(20L, projected.GetColumn("as_lng").Get(1));
        Assert.Null(projected.GetColumn("as_lng").Get(0));
        Assert.Equal(true, projected.GetColumn("isin").Get(0));
        Assert.Equal(true, projected.GetColumn("isin").Get(2));
        Assert.Equal(false, projected.GetColumn("isin").Get(5));
        Assert.Null(projected.GetColumn("isin").Get(4));
        Assert.Equal(true, projected.GetColumn("isbet").Get(0));
        Assert.Equal(true, projected.GetColumn("isbet").Get(5));
        Assert.Equal(false, projected.GetColumn("isbet").Get(1));
    }

    [Fact]
    public async Task Sort_ExternalMergeSort_GroupBy_Join_Unique_ValueCounts_And_Hash_WorkOnUtf8View()
    {
        string?[] keys =
        [
            "aaaa_zeta_long_key",
            "London",
            "aaaa_alpha_long_key",
            null,
            "London",
            "Paris",
            "aaaa_alpha_long_key"
        ];
        int[] vals = [10, 20, 30, 40, 50, 60, 70];

        using var df = new DataFrame(new ISeries[]
        {
            Utf8ViewSeries.FromStrings("k", keys),
            new Int32Series("v", vals)
        });

        // MultiColumnSort (nulls last)
        using var sorted = df.Sort("k", descending: false);
        Assert.IsType<Utf8ViewSeries>(sorted.GetColumn("k"));
        Assert.Equal("London", sorted.GetColumn("k").Get(0));
        Assert.Equal("London", sorted.GetColumn("k").Get(1));
        Assert.Equal("Paris", sorted.GetColumn("k").Get(2));
        Assert.Equal("aaaa_alpha_long_key", sorted.GetColumn("k").Get(3));
        Assert.Equal("aaaa_alpha_long_key", sorted.GetColumn("k").Get(4));
        Assert.Equal("aaaa_zeta_long_key", sorted.GetColumn("k").Get(5));
        Assert.Null(sorted.GetColumn("k").Get(6));

        // ExternalMergeSort with forced disk spill (budgetBytes = 1)
        async IAsyncEnumerable<DataFrame> StreamChunks()
        {
            yield return df.Slice(0, 4);
            yield return df.Slice(4, 3);
            await Task.CompletedTask;
        }
        var spilled = new List<DataFrame>();
        await foreach (var batch in ExternalMergeSort.SortAsync(StreamChunks(), new[] { "k" }, new[] { true }, budgetBytes: 1))
        {
            spilled.Add(batch);
        }
        using var spillMerged = DataFrame.Concat(spilled);
        Assert.IsType<Utf8ViewSeries>(spillMerged.GetColumn("k"));
        Assert.Equal("aaaa_zeta_long_key", spillMerged.GetColumn("k").Get(0));
        Assert.Equal("London", spillMerged.GetColumn("k").Get(5));
        Assert.Null(spillMerged.GetColumn("k").Get(6));

        // GroupBy + Agg (preserves Utf8ViewSeries key and supports first/min/max/nunique)
        using var gb = df.GroupBy("k").Agg(("v", "sum"), ("k", "nunique"), ("k", "first"), ("k", "min"), ("k", "max"));
        Assert.IsType<Utf8ViewSeries>(gb.GetColumn("k"));
        Assert.IsType<Utf8ViewSeries>(gb.GetColumn("k_first"));
        Assert.Equal(5, gb.RowCount);

        // Unique & ValueCounts (keysCol must be Utf8ViewSeries, NOT ObjectSeries!)
        using var uniq = df.Unique(new[] { "k" });
        Assert.Equal(5, uniq.RowCount);
        using var vc = ((Utf8ViewSeries)df.GetColumn("k")).ValueCounts(sort: true);
        Assert.IsType<Utf8ViewSeries>(vc.GetColumn("k"));
        Assert.Equal(5, vc.RowCount);

        // Hash bit-exact parity with Utf8StringSeries
        using var u8Ref = Utf8StringSeries.FromStrings("k", keys);
        using var hView = HashKernels.Hash(df.GetColumn("k"));
        using var hUtf8 = HashKernels.Hash(u8Ref);
        for (int i = 0; i < keys.Length; i++)
        {
            Assert.Equal(hUtf8.Memory.Span[i], hView.Memory.Span[i]);
        }

        // Join (Inner, Left, Semi, Anti) both View-View and mixed View-Utf8
        using var rightView = new DataFrame(new ISeries[]
        {
            Utf8ViewSeries.FromStrings("k", new string?[] { "London", "aaaa_alpha_long_key", "Berlin_Long_City_Name" }),
            new Int32Series("rval", new[] { 100, 200, 300 })
        });
        using var inner = df.Join(rightView, "k", JoinType.Inner);
        Assert.Equal(4, inner.RowCount);
        Assert.IsType<Utf8ViewSeries>(inner.GetColumn("k"));

        using var leftJoin = df.Join(rightView, "k", JoinType.Left);
        Assert.Equal(7, leftJoin.RowCount);

        using var semi = df.Join(rightView, "k", JoinType.Semi);
        Assert.Equal(4, semi.RowCount);

        using var anti = df.Join(rightView, "k", JoinType.Anti);
        Assert.Equal(3, anti.RowCount);

        using var rightUtf8 = new DataFrame(new ISeries[]
        {
            Utf8StringSeries.FromStrings("k", new string?[] { "London", "aaaa_zeta_long_key" }),
            new Int32Series("rval", new[] { 1, 2 })
        });
        using var mixedJoin = df.Join(rightUtf8, "k", JoinType.Inner);
        Assert.Equal(3, mixedJoin.RowCount);

        // DropNulls & SearchSorted
        using var nonNull = ArrayKernels.DropNulls(df.GetColumn("k"));
        Assert.IsType<Utf8ViewSeries>(nonNull);
        Assert.Equal(6, nonNull.Length);

        using var sortedNoNulls = ArrayKernels.DropNulls(sorted.GetColumn("k"));
        using var needles = Utf8ViewSeries.FromStrings("n", new string?[] { "Paris", "aaaa_alpha_long_key" });
        using var pos = (Int32Series)ArrayKernels.SearchSorted(sortedNoNulls, needles);
        Assert.Equal(2, pos.Memory.Span[0]);
        Assert.Equal(3, pos.Memory.Span[1]);
    }

    [Fact]
    public async Task AdversarialEdgeCases_IsBetween_IsIn_GroupBySortBased_FillNull_Remap_And_Joins()
    {
        // P2 #1: PredicateKernels.IsBetween with null bounds, non-string bounds, closed modes, and lower > upper
        using var betCol = Utf8ViewSeries.FromStrings("s", new string?[] { "a", "b", "c", null, "d" });
        using var betNullUpper = PredicateKernels.IsBetween(betCol, "a", null!);
        for (int i = 0; i < betNullUpper.Length; i++) Assert.True(betNullUpper.ValidityMask.IsNull(i));
        using var betNullBoth = PredicateKernels.IsBetween(betCol, (object)null!, (object)null!);
        for (int i = 0; i < betNullBoth.Length; i++) Assert.True(betNullBoth.ValidityMask.IsNull(i));
        Assert.Throws<NotSupportedException>(() => PredicateKernels.IsBetween(betCol, 1, 2));

        using var betLeft = PredicateKernels.IsBetween(betCol, "b", "d", "left");
        Assert.Equal(false, betLeft.Get(0));
        Assert.Equal(true, betLeft.Get(1));
        Assert.Equal(true, betLeft.Get(2));
        Assert.Null(betLeft.Get(3));
        Assert.Equal(false, betLeft.Get(4));

        using var betRight = PredicateKernels.IsBetween(betCol, "b", "d", "right");
        Assert.Equal(false, betRight.Get(1));
        Assert.Equal(true, betRight.Get(4));

        using var betNone = PredicateKernels.IsBetween(betCol, "b", "d", "none");
        Assert.Equal(false, betNone.Get(1));
        Assert.Equal(true, betNone.Get(2));
        Assert.Equal(false, betNone.Get(4));

        using var betEmpty = PredicateKernels.IsBetween(betCol, "z", "a");
        Assert.Equal(false, betEmpty.Get(0));
        Assert.Null(betEmpty.Get(3));

        // PredicateKernels.IsIn > 16 items, > 256 chars, nulls, duplicates
        string longMatch = new string('x', 300) + "_target";
        var inValues = Enumerable.Range(0, 20).Select(i => (object?)$"item_{i}").Append(null).Append(longMatch).Append(longMatch).ToArray();
        using var inCol = Utf8ViewSeries.FromStrings("k", new string?[] { "item_0", "item_19", longMatch, "absent", null });
        using var inRes = PredicateKernels.IsIn(inCol, inValues);
        Assert.Equal(true, inRes.Get(0));
        Assert.Equal(true, inRes.Get(1));
        Assert.Equal(true, inRes.Get(2));
        Assert.Equal(false, inRes.Get(3));
        Assert.Null(inRes.Get(4));

        // P2 #2: GroupByKernels.GroupBySortBased distinguishes "" from null
        using var emptyVsNull = Utf8ViewSeries.FromStrings("k", new string?[] { "", null, "" });
        var sortedGroups = GroupByKernels.GroupBySortBased(emptyVsNull);
        Assert.Equal(2, sortedGroups.Count);
        Assert.Equal(new[] { 0, 2 }, sortedGroups[0].OrderBy(x => x).ToArray());
        Assert.Equal(new[] { 1 }, sortedGroups[1].ToArray());

        // GroupByKernels.Aggregate with empty & all-null groups
        var edgeGroups = new List<List<int>> { new(), new() { 1 } };
        using var edgeAggMin = GroupByKernels.Aggregate(emptyVsNull, edgeGroups, "min");
        Assert.True(edgeAggMin.ValidityMask.IsNull(0));
        Assert.True(edgeAggMin.ValidityMask.IsNull(1));
        using var edgeAggMax = GroupByKernels.Aggregate(emptyVsNull, edgeGroups, "max");
        Assert.True(edgeAggMax.ValidityMask.IsNull(0));
        Assert.True(edgeAggMax.ValidityMask.IsNull(1));
        using var edgeAggFirst = GroupByKernels.Aggregate(emptyVsNull, edgeGroups, "first");
        Assert.True(edgeAggFirst.ValidityMask.IsNull(0));
        Assert.True(edgeAggFirst.ValidityMask.IsNull(1));

        // FillNull: Backward, Zero, empty, all-null, FillWithValue null scalar & > 12B outline
        using var fnCol = Utf8ViewSeries.FromStrings("f", new string?[] { null, "alpha", null, "beta_long_value_here", null });
        using var bfill = (Utf8ViewSeries)FillNullKernels.FillNull(fnCol, FillStrategy.Backward);
        Assert.Equal("alpha", bfill.GetString(0));
        Assert.Equal("beta_long_value_here", bfill.GetString(2));
        Assert.Null(bfill.GetString(4));

        using var zfill = (Utf8ViewSeries)FillNullKernels.FillNull(fnCol, FillStrategy.Zero);
        Assert.Equal("", zfill.GetString(0));
        Assert.Equal("", zfill.GetString(2));
        Assert.Equal("", zfill.GetString(4));

        using var emptySrc = new Utf8ViewSeries("e", 0);
        using var emptyFill = (Utf8ViewSeries)FillNullKernels.FillNull(emptySrc, FillStrategy.Forward);
        Assert.Equal(0, emptyFill.Length);

        using var outlineFillVal = Utf8ViewSeries.FromStrings("fv", new string?[] { "outline_replacement_12345" });
        using var filledOutline = (Utf8ViewSeries)FillNullKernels.FillWithValue(fnCol, outlineFillVal);
        Assert.Equal("outline_replacement_12345", filledOutline.GetString(0));
        Assert.Equal("outline_replacement_12345", filledOutline.GetString(4));

        using var nullFillVal = Utf8ViewSeries.FromStrings("nv", new string?[] { null });
        using var filledNull = (Utf8ViewSeries)FillNullKernels.FillWithValue(fnCol, nullFillVal);
        Assert.Null(filledNull.GetString(0));
        Assert.Equal("alpha", filledNull.GetString(1));

        // StringViewKernels length-1 null scalar broadcast (including NotEqual) + CompareMixed(Utf8String, Utf8View)
        using var cmpView = Utf8ViewSeries.FromStrings("c", new string?[] { "a", "ab", "abc", "abcd", "\u00e9_utf8_highbit", null });
        using var cmpNullScalar = Utf8ViewSeries.FromStrings("n", new string?[] { null });
        using var cmpNeNull = StringViewKernels.Compare(cmpView, cmpNullScalar, FilterOperation.NotEqual);
        for (int i = 0; i < cmpNeNull.Length; i++) Assert.True(cmpNeNull.ValidityMask.IsNull(i));
        using var cmpLeftNull = StringViewKernels.Compare(cmpNullScalar, cmpView, FilterOperation.LessThan);
        for (int i = 0; i < cmpLeftNull.Length; i++) Assert.True(cmpLeftNull.ValidityMask.IsNull(i));

        using var cmpStr = Utf8StringSeries.FromStrings("s", new string?[] { "a", "ac", "abc", "abce", "\u00e9_utf8_highbit", "x" });
        using var cmpMixLt = StringViewKernels.CompareMixed(cmpStr, cmpView, FilterOperation.LessThan);
        Assert.Equal(false, cmpMixLt.Get(0));
        Assert.Equal(false, cmpMixLt.Get(1));
        Assert.Equal(false, cmpMixLt.Get(2));
        Assert.Equal(false, cmpMixLt.Get(3));
        Assert.Null(cmpMixLt.Get(5));

        // Reverse multi-buffer remap [A,B] <-> [B,A] & dirty overwrite & Utf8StringSeries target
        using var bufA = Utf8ViewSeries.FromStrings("x", new string?[] { "buffer_alpha_long_0001", null });
        using var bufB = Utf8ViewSeries.FromStrings("x", new string?[] { "buffer_beta_long_00002", "inline" });
        using var ab = new Utf8ViewSeries("x", 4);
        bufA.CopyTo(ab, 0);
        bufB.CopyTo(ab, 2);
        using var ba = new Utf8ViewSeries("x", 4);
        bufB.CopyTo(ba, 0);
        bufA.CopyTo(ba, 2);
        Assert.Equal("buffer_alpha_long_0001", ab.GetString(0));
        Assert.Equal("buffer_beta_long_00002", ab.GetString(2));
        Assert.Equal("buffer_beta_long_00002", ba.GetString(0));
        Assert.Equal("buffer_alpha_long_0001", ba.GetString(2));
        // Overwrite dirty valid slot with null
        bufA.Take(ba, 1, 0);
        Assert.True(ba.ValidityMask.IsNull(0));
        // Copy Utf8ViewSeries into Utf8StringSeries target
        using var dstU8 = new Utf8StringSeries("x", 2, 64);
        bufA.CopyTo(dstU8, 0);
        Assert.Equal("buffer_alpha_long_0001", dstU8.GetString(0));
        Assert.Null(dstU8.GetString(1));

        // ExternalMergeSort with empty chunk and all-null chunk
        using var allNullDf = new DataFrame(new ISeries[] { Utf8ViewSeries.FromStrings("k", new string?[] { null, null }) });
        using var nonEmptyDf = new DataFrame(new ISeries[] { Utf8ViewSeries.FromStrings("k", new string?[] { "z_long_outline_string", "a_long_outline_string" }) });
        async IAsyncEnumerable<DataFrame> EdgeChunks()
        {
            yield return new DataFrame(new ISeries[] { new Utf8ViewSeries("k", 0) });
            yield return allNullDf.Clone();
            yield return nonEmptyDf.Clone();
            await Task.CompletedTask;
        }
        var emsOut = new List<DataFrame>();
        await foreach (var b in ExternalMergeSort.SortAsync(EdgeChunks(), new[] { "k" }, new[] { false }, budgetBytes: 1))
            emsOut.Add(b);
        using var emsMerged = DataFrame.Concat(emsOut);
        Assert.Equal(4, emsMerged.RowCount);
        Assert.Equal("a_long_outline_string", emsMerged.GetColumn("k").Get(0));
        Assert.Equal("z_long_outline_string", emsMerged.GetColumn("k").Get(1));
        Assert.Null(emsMerged.GetColumn("k").Get(2));
        Assert.Null(emsMerged.GetColumn("k").Get(3));

        // SortKernels.MultiColumnSort descending with nulls last
        using var sortDf = new DataFrame(new ISeries[]
        {
            Utf8ViewSeries.FromStrings("k", new string?[] { "b", null, "a", "b", "c" }),
            new Int32Series("id", new[] { 10, 20, 30, 40, 50 })
        });
        using var sortDesc = sortDf.Sort("k", descending: true);
        Assert.Equal("c", sortDesc.GetColumn("k").Get(0));
        Assert.Equal("b", sortDesc.GetColumn("k").Get(1));
        Assert.Equal(10, sortDesc.GetColumn("id").Get(1)); // stability
        Assert.Equal(40, sortDesc.GetColumn("id").Get(2));
        Assert.Equal("a", sortDesc.GetColumn("k").Get(3));
        Assert.Null(sortDesc.GetColumn("k").Get(4));

        // ConditionalKernels.Select with null condition & nulls in branches
        using var condMask = new BooleanSeries("m", 3);
        condMask.Memory.Span[0] = true;
        condMask.ValidityMask.SetNull(1);
        condMask.Memory.Span[2] = false;
        using var brThen = Utf8ViewSeries.FromStrings("t", new string?[] { "then_long_outline_1", "bad", null });
        using var brElse = Utf8ViewSeries.FromStrings("e", new string?[] { "else_0", "else_long_outline_1", null });
        using var condOut = (Utf8ViewSeries)ConditionalKernels.Select(condMask, brThen, brElse);
        Assert.Equal("then_long_outline_1", condOut.GetString(0));
        Assert.Equal("else_long_outline_1", condOut.GetString(1));
        Assert.Null(condOut.GetString(2));

        // PivotKernels.Pivot with Utf8ViewSeries pivot column
        using var pivDf = new DataFrame(new ISeries[]
        {
            new Int32Series("grp", new[] { 1, 1, 2 }),
            Utf8ViewSeries.FromStrings("p", new string?[] { "alpha_long_pivot", "beta", "alpha_long_pivot" }),
            new Int32Series("val", new[] { 5, 7, 11 })
        });
        using var pivoted = pivDf.Pivot("grp", "p", "val", "sum");
        Assert.Equal(2, pivoted.RowCount);
        Assert.Equal(5, pivoted.GetColumn("alpha_long_pivot").Get(0));
        Assert.Equal(7, pivoted.GetColumn("beta").Get(0));
        Assert.Equal(11, pivoted.GetColumn("alpha_long_pivot").Get(1));

        // Cast to float, int, Utf8ViewSeries, CategoricalSeries + Limit + Str ops + Outer join + mixed (Utf8String, Utf8View) join
        using var opsDf = new DataFrame(new ISeries[]
        {
            Utf8ViewSeries.FromStrings("s", new string?[] { "  hello world  ", "42", "3.5", null }),
            Utf8StringSeries.FromStrings("u", new string?[] { "hello", "42", "x", "y" })
        });
        using var opsRes = await opsDf.Lazy().Select(
            Expr.Col("s").Str().LStrip().Alias("ls"),
            Expr.Col("s").Str().RStrip().Alias("rs"),
            Expr.Col("s").Str().ToLowercase().Alias("lo"),
            Expr.Col("s").Str().Slice(2, 5).Alias("sl"),
            Expr.Col("s").Str().Reverse().Alias("rv"),
            Expr.Col("s").Cast(typeof(int)).Alias("as_int"),
            Expr.Col("s").Cast(typeof(float)).Alias("as_flt"),
            Expr.Col("s").Cast(typeof(CategoricalSeries)).Alias("as_cat"),
            Expr.Col("u").Cast(typeof(Utf8ViewSeries)).Alias("as_view"),
            Expr.Col("s").FillNull(Expr.Lit((string?)null!)).Alias("fn_null_lit")
        ).Limit(3).Collect();
        Assert.Equal(3, opsRes.RowCount);
        Assert.IsType<Utf8ViewSeries>(opsRes.GetColumn("ls"));
        Assert.IsType<Utf8ViewSeries>(opsRes.GetColumn("as_view"));
        Assert.Equal(42, opsRes.GetColumn("as_int").Get(1));
        Assert.Equal(3.5f, opsRes.GetColumn("as_flt").Get(2));
        Assert.IsType<CategoricalSeries>(opsRes.GetColumn("as_cat"));
        Assert.Equal("  hello world  ", opsRes.GetColumn("fn_null_lit").Get(0));

        // NullSeries.FillNull with long Utf8StringSeries scalar and BinarySeries scalar
        string longScalar = new string('z', 100);
        using var nullDf = new DataFrame(new ISeries[] { new NullSeries("n", 20) });
        using var nullFilledLongStr = await nullDf.Lazy()
            .Select(Expr.Col("n").FillNull(Expr.Lit(longScalar)).Alias("filled"))
            .Collect();
        Assert.Equal(20, nullFilledLongStr.RowCount);
        Assert.Equal(longScalar, nullFilledLongStr.GetColumn("filled").Get(19));

        using var nullFilledBin = ExecutionEngine.EvaluateCoalesceTwo(
            new NullSeries("n", 4),
            new BinarySeries("b", new byte[]?[] { new byte[] { 1, 2, 3 } }));
        Assert.Equal(4, nullFilledBin.Length);
        Assert.Equal(new byte[] { 1, 2, 3 }, ((BinarySeries)nullFilledBin).GetSpan(3).ToArray());

        using var jLeft = new DataFrame(new ISeries[] { Utf8StringSeries.FromStrings("k", new string?[] { "a", "b_long_key_1234" }) });
        using var jRight = new DataFrame(new ISeries[] { Utf8ViewSeries.FromStrings("k", new string?[] { "b_long_key_1234", "c" }) });
        using var outerJoin = jLeft.Join(jRight, "k", JoinType.Outer);
        Assert.Equal(3, outerJoin.RowCount);

        // Expression-based GroupBy preserves Utf8ViewSeries
        using var exprGb = dfExprGroupSource().GroupBy("k").Agg(Expr.Col("k").First().Alias("first_k"));
        Assert.IsType<Utf8ViewSeries>(exprGb.GetColumn("first_k"));
        Assert.Equal(2, exprGb.RowCount);

        // Mixed Utf8ViewSeries + Utf8StringSeries DataFrame.Concat preserves Utf8ViewSeries
        using var mixedConcat = DataFrame.Concat(new[] { jLeft, jRight });
        var mcCol = Assert.IsType<Utf8ViewSeries>(mixedConcat.GetColumn("k"));
        Assert.Equal(4, mcCol.Length);
        Assert.Equal("a", mcCol.GetString(0));
        Assert.Equal("b_long_key_1234", mcCol.GetString(1));
        Assert.Equal("b_long_key_1234", mcCol.GetString(2));
        Assert.Equal("c", mcCol.GetString(3));

        static DataFrame dfExprGroupSource() => new DataFrame(new ISeries[]
        {
            Utf8ViewSeries.FromStrings("k", new string?[] { "alpha_long_group_key", "alpha_long_group_key", "beta" })
        });
    }
}
