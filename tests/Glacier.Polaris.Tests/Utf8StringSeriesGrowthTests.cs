using System;
using System.Collections.Generic;
using System.Linq;
using Glacier.Polaris;
using Glacier.Polaris.Data;
using Xunit;

namespace Glacier.Polaris.Tests;

public class Utf8StringSeriesGrowthTests
{
    [Fact]
    public void GroupBySum_Utf8StringSeries_KeysLongerThan16Bytes_MatchesUtf8ViewSeries()
    {
        const int rows = 5_000;
        const int dimCount = 100;
        string[] dict = Enumerable.Range(0, dimCount)
            .Select(i => $"region_cluster_{i:D3}_zone_{i % 5}_long_suffix_payload_{i:X4}")
            .ToArray();

        string?[] keys = new string?[rows];
        double[] values = new double[rows];
        for (int i = 0; i < rows; i++)
        {
            keys[i] = dict[i % dimCount];
            values[i] = (i % 17) * 1.25;
        }

        using var viewKey = Utf8ViewSeries.FromStrings("key", keys);
        using var strKey = viewKey.ToUtf8StringSeries();
        using var valColView = new Float64Series("val", rows);
        using var valColStr = new Float64Series("val", rows);
        values.CopyTo(valColView.Memory.Span);
        values.CopyTo(valColStr.Memory.Span);

        var dfView = new DataFrame([viewKey, valColView]);
        var dfStr = new DataFrame([strKey, valColStr]);

        using var resView = dfView.GroupBy("key").Agg(("val", "sum"));
        using var resStr = dfStr.GroupBy("key").Agg(("val", "sum"));

        Assert.Equal(dimCount, resView.RowCount);
        Assert.Equal(dimCount, resStr.RowCount);

        var mapView = new Dictionary<string, double>(dimCount, StringComparer.Ordinal);
        var mapStr = new Dictionary<string, double>(dimCount, StringComparer.Ordinal);
        var kvView = resView.GetColumn("key");
        var vvView = resView.GetColumn("val_sum");
        var kvStr = resStr.GetColumn("key");
        var vvStr = resStr.GetColumn("val_sum");

        for (int i = 0; i < dimCount; i++)
        {
            mapView[(string)kvView.Get(i)!] = (double)vvView.Get(i)!;
            mapStr[(string)kvStr.Get(i)!] = (double)vvStr.Get(i)!;
        }

        Assert.Equal(mapView.Count, mapStr.Count);
        foreach (var (k, v) in mapView)
        {
            Assert.True(mapStr.TryGetValue(k, out double actual), $"Missing key {k}");
            Assert.Equal(v, actual, precision: 8);
        }
    }

    [Fact]
    public void TakeBatch_Utf8StringSeries_GrowsBufferAndPreservesNullsAndArrowOffsets()
    {
        string?[] srcData =
        [
            new string('a', 64),
            null,
            new string('b', 1024),
            new string('é', 512), // 2 bytes per char in UTF-8
            new string('c', 4096)
        ];
        using var src = Utf8StringSeries.FromStrings("s", srcData);
        using var target = new Utf8StringSeries("s", 6); // initial cap 1024 B < required bytes

        int[] indices = [4, -1, 3, 1, 2, 0];
        src.Take(target, indices);

        Assert.Equal(srcData[4], target.GetString(0));
        Assert.Null(target.GetString(1));
        Assert.Equal(srcData[3], target.GetString(2));
        Assert.Null(target.GetString(3));
        Assert.Equal(srcData[2], target.GetString(4));
        Assert.Equal(srcData[0], target.GetString(5));

        var arrow = target.ToArrowColumn();
        Assert.Equal(6, arrow.Length);
        Assert.Equal(2, arrow.NullCount);
        Assert.True(arrow.DataBuffer.Length > 1024);
    }

    [Fact]
    public void TakeBatch_ShorterIndices_SetsTrailingOffsetsMonotonically()
    {
        using var src = Utf8StringSeries.FromStrings("s", [new string('x', 80), new string('y', 90)]);
        using var target = (Utf8StringSeries)src.CloneEmpty(5);
        src.Take(target, [0, 1]);

        Assert.Equal(170, target.Offsets.Span[2]);
        Assert.Equal(170, target.Offsets.Span[5]);
        var arrow = target.ToArrowColumn();
        Assert.Equal(170, arrow.DataBuffer.Length);
    }

    [Fact]
    public void TakeSingle_Utf8StringSeries_MultipleGeometricGrowthsAndSkippedNullGaps()
    {
        const int n = 40;
        string?[] srcData = Enumerable.Range(0, n)
            .Select(i => i % 5 == 0 ? null : new string((char)('A' + (i % 26)), 120 + i * 20))
            .ToArray();

        using var src = Utf8StringSeries.FromStrings("k", srcData);
        using var target = new Utf8StringSeries("k", n); // starts at 1024 B, needs ~15 KB

        for (int i = 0; i < n; i++)
        {
            if (i % 7 == 0)
            {
                // Simulate callers like WindowKernels/FillNull that mark null without calling Take
                target.ValidityMask.SetNull(i);
            }
            else
            {
                src.Take(target, i, i);
            }
        }

        for (int i = 0; i < n; i++)
        {
            if (i % 7 == 0 || srcData[i] == null)
                Assert.Null(target.GetString(i));
            else
                Assert.Equal(srcData[i], target.GetString(i));
        }

        var arrow = target.ToArrowColumn();
        Assert.Equal(n, arrow.Length);
        var offsets = target.Offsets.Span;
        for (int i = 1; i <= n; i++)
        {
            Assert.True(offsets[i] >= offsets[i - 1], $"Non-monotonic offset at {i}: {offsets[i]} < {offsets[i - 1]}");
        }
    }

    [Fact]
    public void Take_Utf8StringSeries_SelfTakeAndOutOfRange_Throw()
    {
        using var s = Utf8StringSeries.FromStrings("s", ["alpha", "beta"]);
        using var dst = new Utf8StringSeries("s", 2);

        Assert.Throws<ArgumentException>(() => s.Take(s, [0, 1]));
        Assert.Throws<ArgumentException>(() => s.Take(s, 0, 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => s.Take(dst, [0, 2]));
        Assert.Throws<ArgumentOutOfRangeException>(() => s.Take(dst, [-2, 0]));
        Assert.Throws<ArgumentException>(() => s.Take(dst, [0, 1, 0]));
    }

    [Fact]
    public void Utf8ViewSeries_ToUtf8StringSeries_CopyToAndTake_GrowBuffer()
    {
        string?[] srcData =
        [
            new string('m', 500),
            null,
            new string('n', 900),
            new string('o', 700)
        ];
        using var view = Utf8ViewSeries.FromStrings("v", srcData);

        using var copyTarget = new Utf8StringSeries("v", srcData.Length, 16);
        view.CopyTo(copyTarget, 0);
        for (int i = 0; i < srcData.Length; i++)
            Assert.Equal(srcData[i], copyTarget.GetString(i));

        using var takeBatchTarget = new Utf8StringSeries("v", 3, 16);
        view.Take(takeBatchTarget, [3, -1, 0]);
        Assert.Equal(srcData[3], takeBatchTarget.GetString(0));
        Assert.Null(takeBatchTarget.GetString(1));
        Assert.Equal(srcData[0], takeBatchTarget.GetString(2));

        using var takeSingleTarget = new Utf8StringSeries("v", 4, 16);
        view.Take(takeSingleTarget, 0, 0);
        takeSingleTarget.ValidityMask.SetNull(1);
        view.Take(takeSingleTarget, 2, 2);
        view.Take(takeSingleTarget, 3, 3);
        Assert.Equal(srcData[0], takeSingleTarget.GetString(0));
        Assert.Null(takeSingleTarget.GetString(1));
        Assert.Equal(srcData[2], takeSingleTarget.GetString(2));
        Assert.Equal(srcData[3], takeSingleTarget.GetString(3));
    }

    [Fact]
    public void TakeSingle_TrailingSkippedNulls_SafeBeforeAndWithoutMutatingToArrowColumn()
    {
        using var src = Utf8StringSeries.FromStrings("k", [new string('x', 40), new string('y', 60), new string('z', 80)]);
        using var target = new Utf8StringSeries("k", 6, 32);

        src.Take(target, 0, 0);
        src.Take(target, 1, 1);
        src.Take(target, 2, 2);
        // Simulate 3 trailing skipped nulls (never passed to Take).
        target.ValidityMask.SetNull(3);
        target.ValidityMask.SetNull(4);
        target.ValidityMask.SetNull(5);

        Assert.True(target.GetStringSpan(3).IsEmpty);
        Assert.True(target.GetStringSpan(4).IsEmpty);
        Assert.True(target.GetStringSpan(5).IsEmpty);
        Assert.Null(target.GetString(3));
        Assert.Null(target.GetString(5));

        int[] offsetsBeforeArrow = target.Offsets.Span.ToArray();

        using var otherDf = new DataFrame([Utf8StringSeries.FromStrings("k", ["tail"])]);
        using var thisDf = new DataFrame([target]);
        using var concat = DataFrame.Concat([thisDf, otherDf]);
        Assert.Equal(7, concat.RowCount);
        var ck = (Utf8StringSeries)concat.GetColumn("k");
        Assert.Equal(new string('z', 80), ck.GetString(2));
        Assert.Null(ck.GetString(3));
        Assert.Null(ck.GetString(5));
        Assert.Equal("tail", ck.GetString(6));
        var ckOff = ck.Offsets.Span;
        for (int i = 1; i <= ck.Length; i++)
            Assert.True(ckOff[i] >= ckOff[i - 1], $"Concat offsets non-monotonic at {i}");

        // ToArrowColumn must repair on a copy and must NOT mutate target.Offsets in place.
        var arrow = target.ToArrowColumn();
        Assert.Equal(offsetsBeforeArrow, target.Offsets.Span.ToArray());
        var arrowOff = System.Runtime.InteropServices.MemoryMarshal.Cast<byte, int>(arrow.OffsetsBuffer.Span);
        for (int i = 1; i < arrowOff.Length; i++)
            Assert.True(arrowOff[i] >= arrowOff[i - 1], $"Arrow offsets non-monotonic at {i}");
    }

    [Fact]
    public void ToArrowColumn_ManagedDataBuffer_SurvivesSubsequentBufferGrowth()
    {
        using var src = Utf8StringSeries.FromStrings("s", [new string('A', 200), new string('B', 4096)]);
        using var target = new Utf8StringSeries("s", 2, 64);

        src.Take(target, 0, 0);
        var arrow = target.ToArrowColumn();
        byte[] snapshot = arrow.DataBuffer.ToArray();

        // Trigger geometric growth and ArrayPool return on target's previous backing array.
        src.Take(target, 1, 1);
        Assert.Equal(snapshot, arrow.DataBuffer.ToArray());
    }

    [Fact]
    public void Utf8ViewSeries_CopyTo_NonZeroOffsetWithSkippedGap_PreservesEarlierSlots()
    {
        using var a = Utf8ViewSeries.FromStrings("v", [new string('p', 40), new string('q', 60)]);
        using var b = Utf8ViewSeries.FromStrings("v", [new string('r', 50), new string('s', 70)]);
        using var dst = new Utf8StringSeries("v", 6, 32);

        a.CopyTo(dst, 0);
        dst.ValidityMask.SetNull(2);
        b.CopyTo(dst, 3);
        dst.ValidityMask.SetNull(5);

        Assert.Equal(new string('p', 40), dst.GetString(0));
        Assert.Equal(new string('q', 60), dst.GetString(1));
        Assert.Null(dst.GetString(2));
        Assert.Equal(new string('r', 50), dst.GetString(3));
        Assert.Equal(new string('s', 70), dst.GetString(4));
        Assert.Null(dst.GetString(5));
    }

    [Fact]
    public void Utf8ViewSeries_TakeBatch_ShorterAndInvalidIndices_AndOversizedOffsetsGuard()
    {
        using var view = Utf8ViewSeries.FromStrings("v", [new string('u', 40), new string('w', 50)]);

        using var dst = new Utf8StringSeries("v", 4, 16);
        // Pre-populate trailing slot as valid so we verify batch Take nulls [indices.Length..dst.Length).
        dst.ValidityMask.SetValid(3);
        view.Take(dst, [1, 0]);
        Assert.Equal(new string('w', 50), dst.GetString(0));
        Assert.Equal(new string('u', 40), dst.GetString(1));
        Assert.Null(dst.GetString(2));
        Assert.Null(dst.GetString(3));
        Assert.Equal(90, dst.Offsets.Span[4]);

        Assert.Throws<ArgumentOutOfRangeException>(() => view.Take(dst, [-2]));
        Assert.Throws<ArgumentOutOfRangeException>(() => view.Take(dst, [2]));

        // Oversized custom offsets buffer must still be gated by dst.Length, not dstOffsets.Length.
        using var customOffsets = new Glacier.Polaris.Memory.MemoryOwnerColumn<int>(10);
        using var customData = new Glacier.Polaris.Memory.MemoryOwnerColumn<byte>(64);
        using var customDst = new Utf8StringSeries("v", 2, customOffsets, customData, new Glacier.Polaris.Memory.ValidityMask(2));
        Assert.Throws<ArgumentException>(() => view.Take(customDst, [0, 1, 0]));
    }

    [Fact]
    public void Take_ZeroInitialCapacity_SharedBufferGuard_And_DisposedChecks()
    {
        using var src = Utf8StringSeries.FromStrings("s", [new string('z', 150), new string('y', 150)]);
        using var zeroCap = new Utf8StringSeries("s", 2, 0);
        src.Take(zeroCap, [0, 1]);
        Assert.Equal(new string('z', 150), zeroCap.GetString(0));
        Assert.Equal(new string('y', 150), zeroCap.GetString(1));

        // Distinct wrappers sharing the same IMemoryOwner<byte> must be rejected to prevent UAF on growth.
        var sharedOffsetsA = new Glacier.Polaris.Memory.MemoryOwnerColumn<int>(2);
        var sharedOffsetsB = new Glacier.Polaris.Memory.MemoryOwnerColumn<int>(2);
        var sharedData = new Glacier.Polaris.Memory.MemoryOwnerColumn<byte>(8);
        sharedOffsetsA.Memory.Span[0] = 0;
        sharedOffsetsA.Memory.Span[1] = 4;
        System.Text.Encoding.UTF8.GetBytes("test").CopyTo(sharedData.Memory.Span);
        using var aliasA = new Utf8StringSeries("a", 1, sharedOffsetsA, sharedData, new Glacier.Polaris.Memory.ValidityMask(1));
        using var aliasB = new Utf8StringSeries("b", 1, sharedOffsetsB, sharedData, new Glacier.Polaris.Memory.ValidityMask(1));
        Assert.Throws<ArgumentException>(() => aliasA.Take(aliasB, [0]));
        Assert.Throws<ArgumentException>(() => aliasA.Take(aliasB, 0, 0));

        var disposed = new Utf8StringSeries("d", 2);
        disposed.Dispose();
        Assert.Throws<ObjectDisposedException>(() => disposed.Take(zeroCap, [0]));
        Assert.Throws<ObjectDisposedException>(() => src.Take(disposed, [0]));
        Assert.Throws<ObjectDisposedException>(() => disposed.ToArrowColumn());
    }
}
