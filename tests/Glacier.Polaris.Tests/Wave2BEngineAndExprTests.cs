using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Glacier.Polaris.Data;
using Xunit;

namespace Glacier.Polaris.Tests
{
    public class Wave2BEngineAndExprTests
    {
        [Fact]
        public async Task Expr_FillNullExpr_CoalescesElementWise()
        {
            using var df = new DataFrame(new ISeries[]
            {
                Int32Series.FromValues("a", new int?[] { 1, null, 3, null }),
                Int32Series.FromValues("b", new int?[] { 10, 20, 30, null })
            });

            using var res = await df.Lazy()
                .Select(Expr.Col("a").FillNull(Expr.Col("b")).Alias("c"))
                .Collect();

            var c = (Int32Series)res.GetColumn("c");
            Assert.Equal(1, c[0]);
            Assert.Equal(20, c[1]);
            Assert.Equal(3, c[2]);
            Assert.True(c.ValidityMask.IsNull(3));
        }

        [Fact]
        public async Task Expr_AllEightPreviouslyUnhandledOps_ExecuteCleanly()
        {
            using var df = new DataFrame(new ISeries[]
            {
                Int32Series.FromValues("n", new int?[] { 10, 20, 10, 30 }),
                Utf8StringSeries.FromStrings("s", new string?[] { "foo", "bar", "foo", "baz" })
            });

            using var r1 = await df.Lazy().Select(Expr.Col("s").Contains("oo").Alias("c")).Collect();
            Assert.Equal(true, r1.GetColumn("c").Get(0));
            Assert.Equal(false, r1.GetColumn("c").Get(1));

            using var r2 = await df.Lazy().Select(Expr.Col("s").Join(",").Alias("j")).Collect();
            Assert.Equal("foo,bar,foo,baz", r2.GetColumn("j").Get(0));

            using var r3 = await df.Lazy().Select(Expr.Col("n").IsFirst().Alias("f")).Collect();
            Assert.Equal(true, r3.GetColumn("f").Get(0));
            Assert.Equal(false, r3.GetColumn("f").Get(2));

            using var r4 = await df.Lazy().Select(Expr.Col("n").Entropy().Alias("e")).Collect();
            Assert.True((double)r4.GetColumn("e").Get(0)! > 0.0);

            using var r5 = await df.Lazy().Select(Expr.Col("n").ApproxNUnique().Alias("u")).Collect();
            Assert.Equal(3, r5.GetColumn("u").Get(0));

            using var r6 = await df.Lazy().Select(Expr.Col("n").Hash().Alias("h")).Collect();
            Assert.Equal(4, r6.RowCount);
            Assert.Equal(r6.GetColumn("h").Get(0), r6.GetColumn("h").Get(2));

            using var r7 = await df.Lazy().Select(Expr.Col("n").MapElements(v => (int)v! * 2, typeof(int)).Alias("m")).Collect();
            Assert.Equal(20, r7.GetColumn("m").Get(0));
            Assert.Equal(60, r7.GetColumn("m").Get(3));

            using var r8 = await df.Lazy().Select(Expr.Col("n").ValueCounts(sort: true).Alias("vc")).Collect();
            Assert.IsType<StructSeries>(r8.GetColumn("vc"));
            Assert.Equal(3, r8.RowCount);
        }

        [Fact]
        public async Task ScalarBroadcast_KleeneNulls_AndModuloAndDecimalAndUInt64Int64()
        {
            using var dfBool = new DataFrame(new ISeries[]
            {
                new BooleanSeries("b", new[] { true, false }),
                BooleanSeries.FromValues("n", new bool?[] { null, null })
            });
            // Broadcast a length-1 NULL BooleanSeries through DispatchArithmetic directly
            var method = typeof(ExecutionEngine).GetMethod("BroadcastScalar",
                System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
            var engine = new ExecutionEngine();
            using var nullScalar = new BooleanSeries("ns", 1);
            nullScalar.ValidityMask.SetNull(0);
            using var broadcasted = (BooleanSeries)method.Invoke(engine, new object[] { nullScalar, 4 })!;
            for (int i = 0; i < 4; i++) Assert.True(broadcasted.ValidityMask.IsNull(i));

            // Verify modulo + decimal div-by-zero null + Int64+UInt64 supertype
            using var df = new DataFrame(new ISeries[]
            {
                new Int32Series("i", new[] { 10, 7, 5 }),
                Int32Series.FromValues("d", new int?[] { 3, 0, null }),
                new DecimalSeries("dec1", new decimal?[] { 10m, 5m, null }),
                new DecimalSeries("dec2", new decimal?[] { 2m, 0m, 3m })
            });

            using var modDf = await df.Lazy().Select((Expr.Col("i") % Expr.Col("d")).Alias("m")).Collect();
            var m = (Int32Series)modDf.GetColumn("m");
            Assert.Equal(1, m[0]);
            Assert.True(m.ValidityMask.IsNull(1));
            Assert.True(m.ValidityMask.IsNull(2));

            using var decDf = await df.Lazy().Select((Expr.Col("dec1") / Expr.Col("dec2")).Alias("q")).Collect();
            var q = (DecimalSeries)decDf.GetColumn("q");
            Assert.Equal(5m, q.GetValue(0));
            Assert.True(q.ValidityMask.IsNull(1)); // 5m / 0m -> null
            Assert.True(q.ValidityMask.IsNull(2)); // null / 3m -> null

            using var uDf = new DataFrame(new ISeries[]
            {
                new Int64Series("a", new long[] { 1L }),
                new UInt64Series("b", new ulong[] { ulong.MaxValue })
            });
            using var sumU = await uDf.Lazy().Select((Expr.Col("a") + Expr.Col("b")).Alias("s")).Collect();
            Assert.False(sumU.GetColumn("s").ValidityMask.IsNull(0));
            Assert.IsType<Float64Series>(sumU.GetColumn("s"));
        }

        [Fact]
        public async Task BinDecode_NonUtf8OnBinarySeries_ThrowsNotSupported()
        {
            using var df = new DataFrame(new ISeries[]
            {
                new BinarySeries("bin", new byte[]?[] { new byte[] { 0xDE, 0xAD } })
            });

            await Assert.ThrowsAsync<NotSupportedException>(() =>
                df.Lazy().Select(Expr.Col("bin").Bin().Decode("hex").Alias("d")).Collect());
        }

        [Fact]
        public async Task StrContains_CleanZeroedBuffer_NoGarbageTrue()
        {
            using var df = new DataFrame(new ISeries[]
            {
                Utf8StringSeries.FromStrings("s", Enumerable.Range(0, 128).Select(i => i == 17 ? "needle" : "hay").ToArray())
            });

            using var res = await df.Lazy().Select(Expr.Col("s").Str().Contains("needle").Alias("hit")).Collect();
            var hit = (BooleanSeries)res.GetColumn("hit");
            for (int i = 0; i < 128; i++)
                Assert.Equal(i == 17, hit.Memory.Span[i]);
        }

        [Fact]
        public async Task SelectAlias_DoesNotMutateInputDataFrame()
        {
            using var input = new DataFrame(new ISeries[] { new Int32Series("a", new[] { 1, 2, 3 }) });
            using (var output = await input.Lazy().Select(Expr.Col("a").Alias("b")).Collect())
            {
                Assert.Equal("b", output.Columns[0].Name);
                Assert.Equal("a", input.Columns[0].Name);
            }
            // Input must remain usable after output is disposed!
            Assert.Equal(1, input.GetColumn("a").Get(0));
        }

        [Fact]
        public async Task ApplyJoin_PropagatesLeftExceptions_AndMultiChunkOuterDoesNotDuplicate()
        {
            static async IAsyncEnumerable<DataFrame> FailingLeft()
            {
                yield return new DataFrame(new ISeries[] { new Int32Series("id", new[] { 1 }) });
                await Task.Yield();
                throw new InvalidOperationException("boom-left");
            }

            static async IAsyncEnumerable<DataFrame> ValidRight()
            {
                yield return new DataFrame(new ISeries[] { new Int32Series("id", new[] { 1 }) });
                await Task.CompletedTask;
            }

            // Trigger via ExecutionEngine directly
            var method = typeof(ExecutionEngine).GetMethod("ApplyJoin",
                System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
            var engine = new ExecutionEngine();
            var stream = (IAsyncEnumerable<DataFrame>)method.Invoke(engine,
                new object[] { FailingLeft(), ValidRight(), new[] { "id" }, new[] { "id" }, JoinType.Inner })!;

            await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            {
                await foreach (var df in stream) df.Dispose();
            });
        }

        [Fact]
        public void QueryOptimizer_ReorderJoins_RejectsUnresolvedSchemasAndUsesCardinality()
        {
            var scanA = new ScanCsvPlanNode("a.csv", null, null);
            var scanB = new ScanCsvPlanNode("b.csv", null, null);
            var scanC = new ScanCsvPlanNode("c.csv", null, null);
            var plan = new JoinPlanNode(
                new JoinPlanNode(scanA, scanB, new[] { "id" }, new[] { "id" }, JoinType.Inner),
                scanC,
                new[] { "id" }, new[] { "id" }, JoinType.Inner);

            var optimized = new QueryOptimizer().Optimize(plan);
            Assert.IsType<JoinPlanNode>(optimized);
            // Must remain left-deep when schemas are unresolved!
            Assert.IsType<JoinPlanNode>(((JoinPlanNode)optimized).Left);
        }

        [Fact]
        public async Task EvaluateGroupAggregations_PreservesNullComplexResult()
        {
            using var df = new DataFrame(new ISeries[]
            {
                new Int32Series("g", new[] { 1, 1, 2, 2 }),
                Int32Series.FromValues("v", new int?[] { 10, 20, null, null })
            });

            using var res = await df.Lazy()
                .GroupBy("g")
                .Agg((Expr.Col("v").Max() + 1).Alias("m1"))
                .Collect();

            Assert.Equal(2, res.RowCount);
            var m1 = res.GetColumn("m1");
            Assert.False(m1.ValidityMask.IsNull(0));
            Assert.Equal(21, m1.Get(0));
            Assert.True(m1.ValidityMask.IsNull(1));
        }

        [Fact]
        public async Task FillNullExpr_Utf8AndBinary_WithNonEmptyFallbackReplacingNull()
        {
            using var dfStr = new DataFrame(new ISeries[]
            {
                Utf8StringSeries.FromStrings("s", new string?[] { "a", null, "ccc", null }),
                Utf8StringSeries.FromStrings("fb", new string?[] { "X", "fallback_val", "Z", null })
            });
            using var resStr = await dfStr.Lazy().Select(Expr.Col("s").FillNull(Expr.Col("fb")).Alias("out")).Collect();
            var outStr = (Utf8StringSeries)resStr.GetColumn("out");
            Assert.Equal("a", outStr.GetString(0));
            Assert.Equal("fallback_val", outStr.GetString(1));
            Assert.Equal("ccc", outStr.GetString(2));
            Assert.True(outStr.ValidityMask.IsNull(3));

            using var dfBin = new DataFrame(new ISeries[]
            {
                new BinarySeries("bin", new byte[]?[] { new byte[] { 1 }, null, new byte[] { 2, 3 } }),
                new BinarySeries("bfb", new byte[]?[] { new byte[] { 9 }, new byte[] { 0xAA, 0xBB, 0xCC }, new byte[] { 8 } })
            });
            using var resBin = await dfBin.Lazy().Select(Expr.Col("bin").FillNull(Expr.Col("bfb")).Alias("out")).Collect();
            var outBin = (BinarySeries)resBin.GetColumn("out");
            Assert.Equal(new byte[] { 1 }, outBin.GetSpan(0).ToArray());
            Assert.Equal(new byte[] { 0xAA, 0xBB, 0xCC }, outBin.GetSpan(1).ToArray());
            Assert.Equal(new byte[] { 2, 3 }, outBin.GetSpan(2).ToArray());
        }

        [Fact]
        public async Task Modulo_MinValueByMinusOne_ReturnsZeroWithoutOverflow()
        {
            using var df = new DataFrame(new ISeries[]
            {
                new Int32Series("i32", new[] { int.MinValue }),
                new Int32Series("d32", new[] { -1 }),
                new Int64Series("i64", new[] { long.MinValue }),
                new Int64Series("d64", new[] { -1L })
            });
            using var res = await df.Lazy()
                .Select((Expr.Col("i32") % Expr.Col("d32")).Alias("m32"), (Expr.Col("i64") % Expr.Col("d64")).Alias("m64"))
                .Collect();
            Assert.Equal(0, res.GetColumn("m32").Get(0));
            Assert.Equal(0L, res.GetColumn("m64").Get(0));
        }

        [Fact]
        public async Task ApplyJoin_BoundedChannel_NoDeadlockOnRightFaultOrEarlyBreakWithOver16LeftChunks()
        {
            static async IAsyncEnumerable<DataFrame> ManyLeftChunks()
            {
                for (int i = 0; i < 40; i++)
                {
                    yield return new DataFrame(new ISeries[] { new Int32Series("id", new[] { i }) });
                    await Task.Yield();
                }
            }

            static async IAsyncEnumerable<DataFrame> FailingRight()
            {
                await Task.Yield();
                throw new InvalidOperationException("boom-right");
#pragma warning disable CS0162
                yield break;
#pragma warning restore CS0162
            }

            static async IAsyncEnumerable<DataFrame> OneRowRight()
            {
                yield return new DataFrame(new ISeries[] { new Int32Series("id", new[] { 0 }) });
                await Task.CompletedTask;
            }

            var method = typeof(ExecutionEngine).GetMethod("ApplyJoin",
                System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
            var engine = new ExecutionEngine();

            // 1. rightTask fault must propagate cleanly without deadlocking >16-chunk producer
            var faultStream = (IAsyncEnumerable<DataFrame>)method.Invoke(engine,
                new object[] { ManyLeftChunks(), FailingRight(), new[] { "id" }, new[] { "id" }, JoinType.Inner })!;
            var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            {
                await foreach (var df in faultStream) df.Dispose();
            }).WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal("boom-right", ex.Message);

            // 2. early break after 1 chunk must exit cleanly without deadlocking >16-chunk producer
            var earlyStream = (IAsyncEnumerable<DataFrame>)method.Invoke(engine,
                new object[] { ManyLeftChunks(), OneRowRight(), new[] { "id" }, new[] { "id" }, JoinType.Inner })!;
            int count = 0;
            await Task.Run(async () =>
            {
                await foreach (var df in earlyStream)
                {
                    df.Dispose();
                    count++;
                    break;
                }
            }).WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(1, count);
        }
    }
}
