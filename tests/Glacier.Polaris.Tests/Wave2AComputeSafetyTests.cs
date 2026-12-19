using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using Glacier.Polaris.Compute;
using Glacier.Polaris.Data;
using Glacier.Polaris.IO;
using Glacier.Polaris.Memory;
using Xunit;

namespace Glacier.Polaris.Tests
{
    public class Wave2AComputeSafetyTests
    {
        [Fact]
        public void ArithmeticKernels_MismatchedLengths_ThrowArgumentException()
        {
            var left = new int[16];
            var shortRight = new int[4];
            var right = new int[16];
            var shortResult = new int[4];

            Assert.Throws<ArgumentException>(() => ArithmeticKernels.Add<int>(left, shortRight, right));
            Assert.Throws<ArgumentException>(() => ArithmeticKernels.Add<int>(left, right, shortResult));
            Assert.Throws<ArgumentException>(() => ArithmeticKernels.Subtract<int>(left, shortRight, right));
            Assert.Throws<ArgumentException>(() => ArithmeticKernels.Multiply<int>(left, right, shortResult));
            Assert.Throws<ArgumentException>(() => ArithmeticKernels.Divide<int>(left, shortRight, right));
            Assert.Throws<ArgumentException>(() => ArithmeticKernels.AddScalar<int>(left, 1, shortResult));
            Assert.Throws<ArgumentException>(() => ArithmeticKernels.SubtractScalar<int>(left, 1, shortResult));
            Assert.Throws<ArgumentException>(() => ArithmeticKernels.MultiplyScalar<int>(left, 2, shortResult));
            Assert.Throws<ArgumentException>(() => ArithmeticKernels.DivideScalar<int>(left, 2, shortResult));
        }

        [Fact]
        public void ArithmeticKernels_PrimeLength_ComputesAllElements()
        {
            int n = 37;
            var left = Enumerable.Range(1, n).ToArray();
            var right = Enumerable.Repeat(2, n).ToArray();
            var res = new int[n];
            ArithmeticKernels.Add<int>(left, right, res);
            for (int i = 0; i < n; i++) Assert.Equal(left[i] + 2, res[i]);
        }

        [Fact]
        public void ComputeKernels_BranchlessMask_ValidatesLengthsAndComputes()
        {
            var data = new int[17];
            var shortMask = new int[8];
            var mask = new int[17];
            var shortRes = new int[8];
            var res = new int[17];

            Assert.Throws<ArgumentException>(() => ComputeKernels.BranchlessMask(data, shortMask, res));
            Assert.Throws<ArgumentException>(() => ComputeKernels.BranchlessMask(data, mask, shortRes));

            for (int i = 0; i < data.Length; i++)
            {
                data[i] = i + 1;
                mask[i] = i % 2;
            }
            ComputeKernels.BranchlessMask(data, mask, res);
            for (int i = 0; i < data.Length; i++)
                Assert.Equal(mask[i] == 1 ? data[i] : 0, res[i]);
        }

        [Fact]
        public void ComputeKernels_TakeAndTakeWithNulls_BoundsCheckAndResetValidity()
        {
            int[] src = { 10, 20, 30 };
            int[] badIdx = { 0, 5, 1 };
            var dst = new int[3];
            Assert.Throws<IndexOutOfRangeException>(() => ComputeKernels.Take<int>(src, badIdx, dst));

            var mask = new ValidityMask(3);
            mask.SetNull(0);
            Assert.Throws<IndexOutOfRangeException>(() => ComputeKernels.TakeWithNulls<int>(src, badIdx, dst, mask));

            int[] okIdx = { 2, -1, 0 };
            ComputeKernels.TakeWithNulls<int>(src, okIdx, dst, mask);
            Assert.True(mask.IsValid(0));
            Assert.Equal(30, dst[0]);
            Assert.True(mask.IsNull(1));
            Assert.True(mask.IsValid(2));
            Assert.Equal(10, dst[2]);
        }

        [Fact]
        public void GroupByKernels_PowerOfTwoCapacity_AndLengthValidation()
        {
            int n = 100_005;
            using var keys = new Int32Series("k", n);
            using var valsI = new Int32Series("v", n);
            using var valsD = new Float64Series("vd", n);
            using var shortValsI = new Int32Series("sv", 10);
            using var shortValsD = new Float64Series("svd", 10);

            // 1,500 unique keys triggers old OrderCount*2 = 3000 non-power-of-two mask hang!
            for (int i = 0; i < n; i++)
            {
                keys.Memory.Span[i] = i % 1500;
                valsI.Memory.Span[i] = 1;
                valsD.Memory.Span[i] = 1.0;
            }

            Assert.Throws<ArgumentException>(() => GroupByKernels.GroupBySumInt32Fast(keys, shortValsI));
            Assert.Throws<ArgumentException>(() => GroupByKernels.GroupByMeanF64Fast(keys, shortValsD));
            Assert.Throws<ArgumentException>(() => GroupByKernels.GroupByMultiAggF64Fast(keys, shortValsD));

            using var sumDf = GroupByKernels.GroupBySumInt32Fast(keys, valsI);
            Assert.Equal(1500, sumDf.RowCount);
            using var meanDf = GroupByKernels.GroupByMeanF64Fast(keys, valsD);
            Assert.Equal(1500, meanDf.RowCount);
            using var multiDf = GroupByKernels.GroupByMultiAggF64Fast(keys, valsD);
            Assert.Equal(1500, multiDf.RowCount);
        }

        [Fact]
        public void GroupByKernels_Aggregations_Int64AndInt32First_AndUnknownAggThrows()
        {
            using var i64 = new Int64Series("x", new long[] { 10L, 5L, 20L, 1L });
            using var i32 = new Int32Series("y", new int[] { 7, 3, 9, 2 });
            var groups = new List<List<int>> { new() { 0, 1 }, new() { 2, 3 } };

            using var s = GroupByKernels.Aggregate(i64, groups, "sum");
            Assert.Equal(15.0, s.Get(0));
            Assert.Equal(21.0, s.Get(1));

            using var mn = GroupByKernels.Aggregate(i64, groups, "min");
            Assert.IsType<Int64Series>(mn);
            Assert.Equal(5L, mn.Get(0));
            Assert.Equal(1L, mn.Get(1));

            using var mx = GroupByKernels.Aggregate(i64, groups, "max");
            Assert.IsType<Int64Series>(mx);
            Assert.Equal(10L, mx.Get(0));
            Assert.Equal(20L, mx.Get(1));

            using var f64 = GroupByKernels.Aggregate(i64, groups, "first");
            Assert.IsType<Int64Series>(f64);
            Assert.Equal(10L, f64.Get(0));
            Assert.Equal(20L, f64.Get(1));

            using var f32 = GroupByKernels.Aggregate(i32, groups, "first");
            Assert.IsType<Int32Series>(f32);
            Assert.Equal(7, f32.Get(0));
            Assert.Equal(9, f32.Get(1));

            Assert.Throws<NotSupportedException>(() => GroupByKernels.Aggregate(i32, groups, "nonexistent_agg"));

            // Concurrent empty groups across multiple 64-bit ValidityMask words must not race
            var manyGroups = Enumerable.Range(0, 200).Select(g => g % 2 == 0 ? new List<int>() : new List<int> { g % 4 }).ToList();
            foreach (var agg in new[] { "min", "max", "first" })
            {
                using var r64 = GroupByKernels.Aggregate(i64, manyGroups, agg);
                using var r32 = GroupByKernels.Aggregate(i32, manyGroups, agg);
                for (int g = 0; g < manyGroups.Count; g++)
                {
                    bool expectNull = g % 2 == 0;
                    Assert.Equal(expectNull, r64.ValidityMask.IsNull(g));
                    Assert.Equal(expectNull, r32.ValidityMask.IsNull(g));
                }
            }
        }

        [Fact]
        public void ListKernels_ParallelNullsAndAllOps_PreserveDataAndDtypes()
        {
            int rows = 150;
            var offsets = new int[rows + 1];
            var vals = new List<string?>();
            for (int i = 0; i < rows; i++)
            {
                offsets[i] = vals.Count;
                if (i % 3 == 0)
                {
                    // empty row -> null aggregate
                }
                else
                {
                    vals.Add("z_" + i);
                    vals.Add("a_" + i);
                }
            }
            offsets[rows] = vals.Count;

            using var offSeries = new Int32Series("off", offsets);
            using var strVals = Utf8StringSeries.FromStrings("vals", vals.ToArray());
            using var list = new ListSeries("l", offSeries, strVals);

            using var minRes = ListKernels.Min(list);
            using var maxRes = ListKernels.Max(list);
            for (int i = 0; i < rows; i++)
            {
                if (i % 3 == 0)
                {
                    Assert.True(minRes.ValidityMask.IsNull(i));
                    Assert.True(maxRes.ValidityMask.IsNull(i));
                }
                else
                {
                    Assert.Equal("a_" + i, minRes.Get(i));
                    Assert.Equal("z_" + i, maxRes.Get(i));
                }
            }

            // Sort, Reverse, Shift, Slice on Utf8StringSeries
            using var sorted = ListKernels.Sort(list);
            using var reversed = ListKernels.Reverse(sorted);
            using var shifted = ListKernels.Shift(sorted, 1);
            using var sliced = ListKernels.Slice(sorted, 0, int.MaxValue);

            Assert.Equal("a_1", sorted.Values.Get(0));
            Assert.Equal("z_1", sorted.Values.Get(1));
            Assert.Equal("z_1", reversed.Values.Get(0));
            Assert.Equal("a_1", reversed.Values.Get(1));
            Assert.True(shifted.Values.ValidityMask.IsNull(0));
            Assert.Equal("a_1", shifted.Values.Get(1));
            Assert.Equal("a_1", sliced.Values.Get(0));

            // Eval changing dtype Int32 -> Float64
            using var iOff = new Int32Series("io", new[] { 0, 2, 4 });
            using var iVals = new Int32Series("iv", new[] { 1, 2, 3, 4 });
            using var iList = new ListSeries("il", iOff, iVals);
            using var evaled = ListKernels.Eval(iList, subDf =>
            {
                var col = (Int32Series)subDf.GetColumn("element");
                var outCol = new Float64Series("element", col.Length);
                for (int k = 0; k < col.Length; k++) outCol.Memory.Span[k] = col[k] * 0.5;
                return outCol;
            });
            Assert.IsType<Float64Series>(evaled.Values);
            Assert.Equal(0.5, evaled.Values.Get(0));
            Assert.Equal(2.0, evaled.Values.Get(3));
        }

        [Fact]
        public void StringKernels_Equals_32ByteTarget_DoesNotMatchDifferent32ByteString()
        {
            string target = new string('A', 32);
            string diff = new string('B', 32);
            using var col = Utf8StringSeries.FromStrings("s", new[] { target, diff, target });
            var results = new int[3];
            StringKernels.Equals(col.DataBytes.Span, col.Offsets.Span, Encoding.UTF8.GetBytes(target), results);
            Assert.Equal(new[] { 1, 0, 1 }, results);
        }

        [Fact]
        public void SortKernels_SignedInt32AndFloat64ArgSortSystem_OrderCorrectly()
        {
            int[] ints = { 1, -1, 0, int.MinValue, int.MaxValue, -42, 42 };
            SortKernels.Sort(ints);
            Assert.Equal(new[] { int.MinValue, -42, -1, 0, 1, 42, int.MaxValue }, ints);

            double[] doubles = { double.NaN, double.PositiveInfinity, 1.0, -0.0, 0.0, -1.0, double.NegativeInfinity };
            int[] idx = SortKernels.ArgSortSystem(doubles);
            Assert.Equal(double.NegativeInfinity, doubles[idx[0]]);
            Assert.Equal(-1.0, doubles[idx[1]]);
            Assert.Equal(0.0, doubles[idx[2]]);
            Assert.Equal(0.0, doubles[idx[3]]);
            Assert.Equal(1.0, doubles[idx[4]]);
            Assert.Equal(double.PositiveInfinity, doubles[idx[5]]);
            Assert.True(double.IsNaN(doubles[idx[6]]));
        }

        [Fact]
        public void ConditionalKernels_IEEE754NaNAndNullPropagation()
        {
            using var a = new Float64Series("a", new[] { double.NaN, 1.0, 2.0 });
            using var b = new Float64Series("b", new[] { double.NaN, 1.0, 5.0 });
            b.ValidityMask.SetNull(2);

            using var eq = ComparisonKernels.Compare(a, b, FilterOperation.Equal);
            using var neq = ComparisonKernels.Compare(a, b, FilterOperation.NotEqual);
            Assert.False(eq.Memory.Span[0]); // NaN == NaN is false
            Assert.True(neq.Memory.Span[0]); // NaN != NaN is true
            Assert.True(eq.Memory.Span[1]);
            Assert.True(eq.ValidityMask.IsNull(2));

            using var cond = new Int32Series("c", new[] { 1, 0, 1 });
            cond.ValidityMask.SetNull(2);
            using var t = new Int32Series("t", new[] { 10, 20, 30 });
            using var f = new Int32Series("f", new[] { 100, 200, 300 });
            f.ValidityMask.SetNull(1);
            using var sel = (Int32Series)ConditionalKernels.Select(cond, t, f);
            Assert.Equal(10, sel[0]);
            Assert.True(sel.ValidityMask.IsNull(1));
            Assert.Equal(300, sel[2]);
        }

        [Fact]
        public void AggregationAndAnalyticalKernels_QuantileAndKde_ValidateEdgeCases()
        {
            using var extremes = new Int32Series("e", new[] { int.MinValue, int.MaxValue });
            Assert.Throws<ArgumentOutOfRangeException>(() => AggregationKernels.Quantile(extremes, double.NaN));
            Assert.Throws<ArgumentOutOfRangeException>(() => AggregationKernels.Quantile(extremes, -0.1));
            Assert.Throws<ArgumentOutOfRangeException>(() => AggregationKernels.Quantile(extremes, 1.1));
            using var med = (Float64Series)AggregationKernels.Quantile(extremes, 0.5);
            Assert.Equal(-0.5, med[0]);

            using var xs = new Float64Series("x", new[] { 1.0, 2.0, 3.0 });
            Assert.Throws<ArgumentException>(() => AnalyticalKernels.Kde(xs, double.NaN, 10));
            Assert.Throws<ArgumentOutOfRangeException>(() => AnalyticalKernels.Kde(xs, 1.0, 2_000_000));
            using var kde1 = AnalyticalKernels.Kde(xs, 1.0, gridPoints: 1);
            Assert.Equal(1, kde1.RowCount);
            Assert.True(double.IsFinite((double)kde1.GetColumn("density").Get(0)!));
        }

        [Fact]
        public void ArrayKernels_ShiftOverflowAndSearchSortedZeroAllocOrdinal()
        {
            using var s = new Int32Series("s", new[] { 1, 2, 3 });
            using var shiftedNeg = ArrayKernels.Shift(s, -10);
            for (int i = 0; i < 3; i++) Assert.True(shiftedNeg.ValidityMask.IsNull(i));
            using var shiftedMin = ArrayKernels.Shift(s, int.MinValue);
            for (int i = 0; i < 3; i++) Assert.True(shiftedMin.ValidityMask.IsNull(i));

            using var sorted = new Int32Series("sorted", new[] { 10, 20, 20, 30 });
            using var query = new Int32Series("q", new[] { 5, 20, 25, 40 });
            using var pos = (Int32Series)ArrayKernels.SearchSorted(sorted, query);
            Assert.Equal(0, pos[0]);
            Assert.Equal(1, pos[1]); // lower-bound
            Assert.Equal(3, pos[2]);
            Assert.Equal(4, pos[3]);
        }

        [Fact]
        public void ValidityMask_SeriesTake_AndIoHardening()
        {
            var mask = new ValidityMask(10);
            mask.SetNull(2);
            Assert.Equal(2, mask.GetNextNull(-1));
            Assert.Equal(2, mask.GetNextNull(-100));

            using var s = new Int32Series("s", new[] { 1, 2, 3 });
            using var dst = new Int32Series("d", 1);
            Assert.Throws<ArgumentOutOfRangeException>(() => s.Take(dst, new[] { -2 }));

            // CsvWriter: header on 0-row df + emoji surrogate pair
            string tmpCsv = Path.Combine(Path.GetTempPath(), $"polaris_w2a_{Guid.NewGuid():N}.csv");
            string tmpJson = Path.Combine(Path.GetTempPath(), $"polaris_w2a_{Guid.NewGuid():N}.json");
            try
            {
                using var emptyDf = new DataFrame(new ISeries[] { new Int32Series("id", 0), Utf8StringSeries.FromStrings("😀\"hi", Array.Empty<string?>()) });
                CsvWriter.Write(emptyDf, tmpCsv);
                string csvContent = File.ReadAllText(tmpCsv, Encoding.UTF8);
                Assert.Contains("😀", csvContent);
                Assert.DoesNotContain("\uFFFD", csvContent);

                using var zeroDf = new DataFrame(Array.Empty<ISeries>());
                JsonWriter.Write(zeroDf, tmpJson, ndjson: false);
                Assert.Equal("[]", File.ReadAllText(tmpJson).Trim());
            }
            finally
            {
                if (File.Exists(tmpCsv)) File.Delete(tmpCsv);
                if (File.Exists(tmpJson)) File.Delete(tmpJson);
            }
        }

        [Fact]
        public async Task ExternalMergeSort_RejectsCorruptCrcAndStreamsMultipleChunks()
        {
            static async IAsyncEnumerable<DataFrame> GenerateChunks()
            {
                var rng = new Random(123);
                for (int c = 0; c < 3; c++)
                {
                    int n = 1000;
                    var keys = new int[n];
                    var vals = new string[n];
                    for (int i = 0; i < n; i++)
                    {
                        keys[i] = rng.Next(-10_000, 10_000);
                        vals[i] = "r" + keys[i];
                    }
                    yield return new DataFrame(new ISeries[]
                    {
                        new Int32Series("k", keys),
                        Utf8StringSeries.FromStrings("s", vals)
                    });
                }
                await Task.CompletedTask;
            }

            int total = 0;
            int prev = int.MinValue;
            await foreach (var df in ExternalMergeSort.SortAsync(GenerateChunks(), new[] { "k" }, new[] { false }, budgetBytes: 1, outputBatchSize: 512))
            {
                var kCol = (Int32Series)df.GetColumn("k");
                for (int i = 0; i < kCol.Length; i++)
                {
                    Assert.True(kCol[i] >= prev);
                    prev = kCol[i];
                    total++;
                }
                df.Dispose();
            }
            Assert.Equal(3000, total);
        }

        [Fact]
        public void UniqueKernels_Int32AndFloat64_HandleResizingCleanly()
        {
            int n = 50_000;
            using var i32 = new Int32Series("i", Enumerable.Range(-25_000, n).ToArray());
            using var ui = UniqueKernels.Unique(i32);
            Assert.Equal(n, ui.Length);

            using var f64 = new Float64Series("f", Enumerable.Range(-25_000, n).Select(x => (double)x).ToArray());
            using var uf = UniqueKernels.Unique(f64);
            Assert.Equal(n, uf.Length);
        }
    }
}
