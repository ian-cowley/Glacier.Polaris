using System;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Text;
using Glacier.Polaris.Compute;
using Glacier.Polaris.Data;
using Xunit;

namespace Glacier.Polaris.Tests
{
    public class StringView16Tests
    {
        [Fact]
        public void StringView16_SizeIsExactly16Bytes()
        {
            Assert.Equal(16, Unsafe.SizeOf<StringView16>());
        }

        [Theory]
        [InlineData(0)]
        [InlineData(1)]
        [InlineData(3)]
        [InlineData(7)]
        [InlineData(11)]
        [InlineData(12)]
        [InlineData(13)]
        [InlineData(17)]
        [InlineData(31)]
        [InlineData(32)]
        [InlineData(63)]
        [InlineData(64)]
        [InlineData(127)]
        public void Utf8ViewSeries_RoundTripsInlineAndOutlineBoundaries(int length)
        {
            string s = new string('x', length);
            string diff = length == 0 ? "a" : s.Substring(0, length - 1) + 'y';
            using var col = Utf8ViewSeries.FromStrings("v", new string?[] { s, null, diff, s });

            Assert.Equal(s, col.GetString(0));
            Assert.Null(col.GetString(1));
            Assert.Equal(diff, col.GetString(2));
            Assert.Equal(length <= 12, col.Views[0].IsInline);

            var eq = new bool[4];
            StringViewKernels.Equals(col, Encoding.UTF8.GetBytes(s), eq);
            Assert.Equal(new[] { true, false, false, true }, eq);
        }

        [Fact]
        public void Utf8ViewSeries_UnicodeEmojiAndMultibyteBoundaries()
        {
            // "😀" is 4 bytes UTF-8; 3 emojis = 12 bytes (inline max), 4 emojis = 16 bytes (out-of-line)
            string e3 = "😀😀😀";
            string e4 = "😀😀😀😀";
            string cjk = "日本語テスト"; // 18 bytes UTF-8 (out-of-line)
            using var col = Utf8ViewSeries.FromStrings("u", new string?[] { e3, e4, cjk, "é", null });

            Assert.True(col.Views[0].IsInline);
            Assert.False(col.Views[1].IsInline);
            Assert.False(col.Views[2].IsInline);
            Assert.True(col.Views[3].IsInline);

            Assert.Equal(e3, col.GetString(0));
            Assert.Equal(e4, col.GetString(1));
            Assert.Equal(cjk, col.GetString(2));
            Assert.Equal("é", col.GetString(3));
            Assert.Null(col.GetString(4));

            var sw = new bool[5];
            StringViewKernels.StartsWith(col, Encoding.UTF8.GetBytes("😀😀"), sw);
            Assert.Equal(new[] { true, true, false, false, false }, sw);
        }

        [Fact]
        public void StringViewKernels_CompareFilterArgSort_PrimeLengthsAndNulls()
        {
            int[] primes = { 1, 7, 13, 31, 61, 127 };
            foreach (int n in primes)
            {
                var data = Enumerable.Range(0, n)
                    .Select(i => i % 5 == 0 ? null : $"item_{i:D4}_suffix_{i % 3}")
                    .ToArray();

                using var view = Utf8ViewSeries.FromStrings("k", data);
                using var other = Utf8ViewSeries.FromStrings("k2", data);

                using var cmp = StringViewKernels.Compare(view, other, FilterOperation.Equal);
                for (int i = 0; i < n; i++)
                {
                    if (data[i] == null) Assert.True(cmp.ValidityMask.IsNull(i));
                    else Assert.True(cmp.Memory.Span[i]);
                }

                var mask = Enumerable.Range(0, n).Select(i => i % 2 == 0).ToArray();
                using var filtered = StringViewKernels.Filter(view, mask);
                int expectedCount = mask.Count(b => b);
                Assert.Equal(expectedCount, filtered.Length);

                int[] order = StringViewKernels.ArgSort(view);
                Assert.Equal(n, order.Length);
                int nonNullCount = data.Count(s => s != null);
                for (int i = 1; i < nonNullCount; i++)
                {
                    Assert.True(string.CompareOrdinal(data[order[i - 1]], data[order[i]]) <= 0);
                }
                for (int i = nonNullCount; i < n; i++)
                {
                    Assert.Null(data[order[i]]);
                }
            }
        }

        [Fact]
        public void Utf8ViewSeries_FromUtf8Series_OwnsMemoryIndependently()
        {
            Utf8ViewSeries view;
            using (var src = Utf8StringSeries.FromStrings("s", new string?[] { "short", new string('z', 40), null }))
            {
                view = Utf8ViewSeries.FromUtf8Series(src);
            }

            using (view)
            {
                Assert.Equal("short", view.GetString(0));
                Assert.Equal(new string('z', 40), view.GetString(1));
                Assert.Null(view.GetString(2));
            }
        }

        [Fact]
        public void StringViewKernels_StartsWith_PrefixShorterAndLongerThan4Bytes()
        {
            using var col = Utf8ViewSeries.FromStrings("p", new string?[]
            {
                "a",
                "ab",
                "abc",
                "abcd",
                "abcdef0123456789",
                "abcxef0123456789",
                null
            });

            var res = new bool[7];
            StringViewKernels.StartsWith(col, Encoding.UTF8.GetBytes("ab"), res);
            Assert.Equal(new[] { false, true, true, true, true, true, false }, res);

            StringViewKernels.StartsWith(col, Encoding.UTF8.GetBytes("abcdef"), res);
            Assert.Equal(new[] { false, false, false, false, true, false, false }, res);
        }
    }
}
