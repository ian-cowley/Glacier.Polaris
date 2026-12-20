using System;
using System.Buffers;
using System.Collections.Generic;
using System.IO;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Text;
using Glacier.Formats.Encoding;
using Glacier.Polaris.Data;
using Glacier.Polaris.Memory;

namespace Glacier.Polaris.Compute;

/// <summary>
/// Result and execution telemetry for filtering an ALP-encoded <see cref="double"/> block.
/// </summary>
public readonly record struct AlpBlockFilterResult(
    int MatchCount,
    BlockPruneResult PruneResult,
    bool Decompressed);

/// <summary>
/// Result and block-level pruning telemetry for scanning an FLMM1024-encoded <see cref="Int32Series"/>.
/// </summary>
public readonly record struct FlmmScanResult(
    int MatchCount,
    int BlocksSkipped,
    int BlocksAllMatch,
    int BlocksUnpacked);

/// <summary>
/// Immutable <c>ALP1</c>-encoded <see cref="double"/> column block retaining row count and nullability metadata.
/// </summary>
public sealed class AlpDoubleBlock
{
    private readonly byte[] _compressed;
    private readonly ValidityMask? _validityMask;

    /// <summary>Gets a read-only view of the encoded <c>ALP1</c> stream bytes.</summary>
    public ReadOnlyMemory<byte> Compressed => _compressed;

    /// <summary>Gets the total number of logical rows (including nulls).</summary>
    public int RowCount { get; }

    /// <summary>Gets the number of null rows in this block.</summary>
    public int NullCount { get; }

    /// <summary>Gets whether this block contains any null rows.</summary>
    public bool HasNulls => NullCount > 0;

    internal AlpDoubleBlock(byte[] compressed, int rowCount, int nullCount, ValidityMask? validityMask)
    {
        _compressed = compressed;
        RowCount = rowCount;
        NullCount = nullCount;
        _validityMask = validityMask;
    }

    /// <summary>Reads the embedded <see cref="AlpZoneMapSummary"/> in <c>O(1)</c> time.</summary>
    public AlpZoneMapSummary ReadZoneMap() => AlpCodec.ReadZoneMap(_compressed);

    /// <summary>Gets the underlying validity mask if this block has nulls, or <see langword="null"/> otherwise.</summary>
    internal ValidityMask? ValidityMask => _validityMask;

    /// <summary>Returns a defensive copy of the validity mask if this block has nulls, or <see langword="null"/> otherwise.</summary>
    public ValidityMask? CloneValidityMask()
    {
        if (_validityMask == null) return null;
        var copy = new ValidityMask(RowCount);
        copy.CopyFrom(_validityMask);
        return copy;
    }
}

/// <summary>
/// Immutable FSST-compressed UTF-8 string column block supporting zero-decompression
/// <c>Equals</c> and <c>StartsWith</c> predicate evaluation and lossless <see cref="Utf8ViewSeries"/> round-trip.
/// </summary>
public sealed class FsstColumnBlock
{
    private readonly byte[] _compressedData;
    private readonly int[] _offsets;
    private readonly ValidityMask? _validityMask;

    /// <summary>Gets the column name.</summary>
    public string Name { get; }

    /// <summary>Gets the trained FSST symbol table codec.</summary>
    public FsstCodec Codec { get; }

    /// <summary>Gets the total number of logical rows (including nulls).</summary>
    public int RowCount { get; }

    /// <summary>Gets the total uncompressed UTF-8 byte count across all non-null rows.</summary>
    public int TotalUncompressedBytes { get; }

    /// <summary>Gets the byte length of the compressed payload buffer.</summary>
    public int CompressedByteLength => _compressedData.Length;

    /// <summary>Gets whether this block contains any null rows.</summary>
    public bool HasNulls => _validityMask != null;

    internal FsstColumnBlock(
        string name,
        FsstCodec codec,
        int rowCount,
        int totalUncompressedBytes,
        byte[] compressedData,
        int[] offsets,
        ValidityMask? validityMask)
    {
        Name = name;
        Codec = codec;
        RowCount = rowCount;
        TotalUncompressedBytes = totalUncompressedBytes;
        _compressedData = compressedData;
        _offsets = offsets;
        _validityMask = validityMask;
    }

    internal ValidityMask? ValidityMask => _validityMask;

    /// <summary>Returns the FSST-compressed byte slice for <paramref name="rowIndex"/>.</summary>
    public ReadOnlySpan<byte> GetCompressedRow(int rowIndex)
    {
        if ((uint)rowIndex >= (uint)RowCount)
            throw new ArgumentOutOfRangeException(nameof(rowIndex));
        int start = _offsets[rowIndex];
        int end = _offsets[rowIndex + 1];
        return _compressedData.AsSpan(start, end - start);
    }

    /// <summary>Returns a defensive copy of the validity mask if this block has nulls, or <see langword="null"/> otherwise.</summary>
    public ValidityMask? CloneValidityMask()
    {
        if (_validityMask == null) return null;
        var copy = new ValidityMask(RowCount);
        copy.CopyFrom(_validityMask);
        return copy;
    }
}

/// <summary>
/// Metadata for a single Frame-of-Reference (FOR) <c>FLMM1024</c> bit-packed <see cref="int"/> block.
/// </summary>
public readonly record struct FlmmInt32BlockMeta(
    int MinValue,
    int MaxValue,
    byte BitWidth,
    ushort Count,
    bool IsAllNull,
    int ByteOffset,
    int ByteLength);

/// <summary>
/// Immutable <c>FastLanesTransposed1024</c> (<c>FLMM1024</c>) bit-packed <see cref="Int32Series"/> column container
/// using per-block Frame-of-Reference encoding with <c>O(1)</c> block min/max pruning.
/// </summary>
public sealed class FlmmInt32Column
{
    private readonly byte[] _packedData;
    private readonly FlmmInt32BlockMeta[] _blocks;
    private readonly ValidityMask? _validityMask;

    /// <summary>Gets the column name.</summary>
    public string Name { get; }

    /// <summary>Gets the total number of logical rows (including nulls).</summary>
    public int RowCount { get; }

    /// <summary>Gets the number of encoded <c>FLMM1024</c> blocks.</summary>
    public int BlockCount => _blocks.Length;

    /// <summary>Gets the total packed byte length across all blocks.</summary>
    public int PackedByteLength => _packedData.Length;

    /// <summary>Gets whether this column contains any null rows.</summary>
    public bool HasNulls => _validityMask != null;

    internal FlmmInt32Column(
        string name,
        int rowCount,
        byte[] packedData,
        FlmmInt32BlockMeta[] blocks,
        ValidityMask? validityMask)
    {
        Name = name;
        RowCount = rowCount;
        _packedData = packedData;
        _blocks = blocks;
        _validityMask = validityMask;
    }

    internal ValidityMask? ValidityMask => _validityMask;
    internal ReadOnlySpan<byte> PackedData => _packedData;

    /// <summary>Returns the block metadata at <paramref name="blockIndex"/>.</summary>
    public FlmmInt32BlockMeta GetBlockMeta(int blockIndex)
    {
        if ((uint)blockIndex >= (uint)_blocks.Length)
            throw new ArgumentOutOfRangeException(nameof(blockIndex));
        return _blocks[blockIndex];
    }

    /// <summary>Returns a defensive copy of the validity mask if this column has nulls, or <see langword="null"/> otherwise.</summary>
    public ValidityMask? CloneValidityMask()
    {
        if (_validityMask == null) return null;
        var copy = new ValidityMask(RowCount);
        copy.CopyFrom(_validityMask);
        return copy;
    }
}

/// <summary>
/// Zero-reflection, Native-AOT-safe bridges integrating <c>Glacier.Formats 2.0.1</c> compressed-domain
/// engines (<see cref="AlpCodec"/>, <see cref="FsstCodec"/>, and <see cref="FastLanesTransposed1024"/>)
/// with <c>Glacier.Polaris</c> columnar series and <see cref="ValidityMask"/>.
/// </summary>
public static class CompressedColumnBridge
{
    private const byte AlpElementTypeFloat64 = 1;
    private const int FsstStackallocThreshold = 256;

    // =========================================================================
    // 1. ALP (AlpCodec) — Lossless double encode/decode + O(1) zone-map pruning
    // =========================================================================

    /// <summary>
    /// Encodes raw <see cref="double"/> values into an <c>ALP1</c> byte stream with an embedded zone-map header.
    /// </summary>
    public static byte[] EncodeAlpDoubles(ReadOnlySpan<double> values) => AlpCodec.CompressDoubles(values);

    /// <summary>
    /// Encodes a <see cref="Float64Series"/> into an <see cref="AlpDoubleBlock"/>, preserving <see cref="ValidityMask"/>
    /// nulls and canonicalizing null slots to an existing valid value so zone-map bounds are never artificially widened.
    /// </summary>
    public static AlpDoubleBlock EncodeAlpDoubles(Float64Series series)
    {
        ArgumentNullException.ThrowIfNull(series);
        int len = series.Length;
        var srcMask = series.ValidityMask;

        if (!srcMask.HasNulls)
        {
            byte[] encoded = AlpCodec.CompressDoubles(series.Memory.Span.Slice(0, len));
            return new AlpDoubleBlock(encoded, len, nullCount: 0, validityMask: null);
        }

        int nullCount = srcMask.NullCount;
        var maskCopy = new ValidityMask(len);
        maskCopy.CopyFrom(srcMask);

        if (nullCount == len)
        {
            double[] zeros = ArrayPool<double>.Shared.Rent(len);
            try
            {
                zeros.AsSpan(0, len).Clear();
                byte[] encodedAllNull = AlpCodec.CompressDoubles(zeros.AsSpan(0, len));
                return new AlpDoubleBlock(encodedAllNull, len, nullCount, maskCopy);
            }
            finally
            {
                ArrayPool<double>.Shared.Return(zeros);
            }
        }

        ReadOnlySpan<double> srcData = series.Memory.Span.Slice(0, len);
        double fillValue = 0.0;
        for (int i = 0; i < len; i++)
        {
            if (srcMask.IsValid(i))
            {
                fillValue = srcData[i];
                break;
            }
        }

        double[] scratch = ArrayPool<double>.Shared.Rent(len);
        try
        {
            Span<double> dst = scratch.AsSpan(0, len);
            for (int i = 0; i < len; i++)
            {
                dst[i] = srcMask.IsValid(i) ? srcData[i] : fillValue;
            }
            byte[] encoded = AlpCodec.CompressDoubles(dst);
            return new AlpDoubleBlock(encoded, len, nullCount, maskCopy);
        }
        finally
        {
            ArrayPool<double>.Shared.Return(scratch);
        }
    }

    /// <summary>
    /// Decodes an <see cref="AlpDoubleBlock"/> back into a <see cref="Float64Series"/>, restoring nullability.
    /// </summary>
    public static Float64Series DecodeAlpDoubles(AlpDoubleBlock block, string name = "value")
    {
        ArgumentNullException.ThrowIfNull(block);
        ArgumentNullException.ThrowIfNull(name);
        return DecodeAlpDoubles(block.Compressed.Span, name, block.ValidityMask);
    }

    /// <summary>
    /// Decodes an <c>ALP1</c> <see cref="double"/> stream into a <see cref="Float64Series"/> with optional <see cref="ValidityMask"/>.
    /// </summary>
    public static Float64Series DecodeAlpDoubles(
        ReadOnlySpan<byte> compressed,
        string name = "value",
        ValidityMask? validityMask = null)
    {
        ArgumentNullException.ThrowIfNull(name);
        int count = ReadValidatedAlpFloat64Header(compressed, out _);
        if (validityMask != null && validityMask.Length != count)
            throw new ArgumentException($"ValidityMask length {validityMask.Length} does not match ALP1 element count {count}.", nameof(validityMask));

        var series = new Float64Series(name, count);
        try
        {
            if (count > 0)
            {
                int decoded = AlpCodec.DecompressDoubles(compressed, series.Memory.Span.Slice(0, count));
                if (decoded != count)
                    throw new InvalidDataException($"ALP1 decoded element count mismatch: expected {count}, got {decoded}.");
            }
            else if (compressed.Length != AlpCodec.HeaderSize)
            {
                throw new InvalidDataException("Unexpected trailing bytes after empty ALP1 stream.");
            }

            if (validityMask != null)
            {
                series.ValidityMask.CopyFrom(validityMask);
            }
            return series;
        }
        catch
        {
            series.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Attempts to read the embedded <see cref="AlpZoneMapSummary"/> from an <c>ALP1</c> stream header in <c>O(1)</c> time
    /// without decompressing the block or throwing on truncated/corrupt headers.
    /// </summary>
    public static bool TryReadZoneMap(ReadOnlySpan<byte> compressed, out AlpZoneMapSummary zoneMap)
    {
        if (compressed.Length < AlpCodec.HeaderSize)
        {
            zoneMap = default;
            return false;
        }

        try
        {
            zoneMap = AlpCodec.ReadZoneMap(compressed);
            return true;
        }
        catch (InvalidDataException)
        {
            zoneMap = default;
            return false;
        }
    }

    /// <summary>
    /// Performs <c>O(1)</c> IEEE-754-exact zone-map pruning for a single comparison predicate against an <see cref="AlpZoneMapSummary"/>,
    /// accurately handling <c>NaN</c>, <c>±Inf</c>, <c>-0.0</c>, and null counts.
    /// </summary>
    public static BlockPruneResult PruneBlock(
        in AlpZoneMapSummary zoneMap,
        int rowCount,
        int nullCount,
        double threshold,
        FilterOperation op)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(rowCount);
        ArgumentOutOfRangeException.ThrowIfNegative(nullCount);
        ValidateFilterOperation(op);

        if (rowCount == 0 || nullCount >= rowCount)
        {
            return BlockPruneResult.Skip;
        }

        // IEEE-754: every ordered/equality comparison against NaN is false; only != NaN is true.
        if (double.IsNaN(threshold))
        {
            return op == FilterOperation.NotEqual ? BlockPruneResult.AllMatch : BlockPruneResult.Skip;
        }

        if (double.IsPositiveInfinity(threshold))
        {
            if (!zoneMap.HasNonFinite)
            {
                if (!zoneMap.HasAnyFinite) return BlockPruneResult.Partial;
                return op is FilterOperation.LessThan or FilterOperation.LessThanOrEqual or FilterOperation.NotEqual
                    ? BlockPruneResult.AllMatch
                    : BlockPruneResult.Skip;
            }

            if (op == FilterOperation.GreaterThan) return BlockPruneResult.Skip;
            if (op == FilterOperation.LessThanOrEqual && !zoneMap.HasNaN) return BlockPruneResult.AllMatch;
            return BlockPruneResult.Partial;
        }

        if (double.IsNegativeInfinity(threshold))
        {
            if (!zoneMap.HasNonFinite)
            {
                if (!zoneMap.HasAnyFinite) return BlockPruneResult.Partial;
                return op is FilterOperation.GreaterThan or FilterOperation.GreaterThanOrEqual or FilterOperation.NotEqual
                    ? BlockPruneResult.AllMatch
                    : BlockPruneResult.Skip;
            }

            if (op == FilterOperation.LessThan) return BlockPruneResult.Skip;
            if (op == FilterOperation.GreaterThanOrEqual && !zoneMap.HasNaN) return BlockPruneResult.AllMatch;
            return BlockPruneResult.Partial;
        }

        // Finite threshold.
        if (!zoneMap.HasAnyFinite || double.IsNaN(zoneMap.Min) || double.IsNaN(zoneMap.Max))
        {
            return BlockPruneResult.Partial;
        }

        if (zoneMap.HasNonFinite)
        {
            // Non-finite values (±Inf, NaN) never equal any finite threshold,
            // so == is strictly Skip and != is strictly AllMatch when outside finite [Min, Max].
            if (op == FilterOperation.Equal && (threshold < zoneMap.Min || threshold > zoneMap.Max))
                return BlockPruneResult.Skip;
            if (op == FilterOperation.NotEqual && (threshold < zoneMap.Min || threshold > zoneMap.Max))
                return BlockPruneResult.AllMatch;
            return BlockPruneResult.Partial;
        }

        return PruneFiniteDoubleBounds(zoneMap.Min, zoneMap.Max, threshold, op);
    }

    /// <summary>
    /// Performs <c>O(1)</c> range pruning (<c>value IN [queryMin, queryMax]</c>) against an <see cref="AlpZoneMapSummary"/>.
    /// </summary>
    public static BlockPruneResult PruneBlockRange(
        in AlpZoneMapSummary zoneMap,
        int rowCount,
        int nullCount,
        double queryMin,
        double queryMax)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(rowCount);
        ArgumentOutOfRangeException.ThrowIfNegative(nullCount);

        if (rowCount == 0 || nullCount >= rowCount || double.IsNaN(queryMin) || double.IsNaN(queryMax) || queryMin > queryMax)
        {
            return BlockPruneResult.Skip;
        }

        if (zoneMap.CanPruneRange(queryMin, queryMax))
        {
            return BlockPruneResult.Skip;
        }

        if (!zoneMap.HasNaN && double.IsNegativeInfinity(queryMin) && double.IsPositiveInfinity(queryMax))
        {
            return BlockPruneResult.AllMatch;
        }

        if (!zoneMap.HasNonFinite && zoneMap.HasAnyFinite
            && !double.IsNaN(zoneMap.Min) && !double.IsNaN(zoneMap.Max)
            && zoneMap.Min >= queryMin && zoneMap.Max <= queryMax)
        {
            return BlockPruneResult.AllMatch;
        }

        return BlockPruneResult.Partial;
    }

    /// <summary>
    /// Filters an <see cref="AlpDoubleBlock"/> into a <see cref="BooleanSeries"/>, skipping full decompression
    /// whenever the embedded zone map proves <see cref="BlockPruneResult.Skip"/> or <see cref="BlockPruneResult.AllMatch"/>.
    /// </summary>
    public static BooleanSeries FilterAlpDoubles(
        AlpDoubleBlock block,
        double threshold,
        FilterOperation op,
        out AlpBlockFilterResult result,
        string name = "filter")
    {
        ArgumentNullException.ThrowIfNull(block);
        return FilterAlpDoubles(block.Compressed.Span, threshold, op, block.ValidityMask, out result, name);
    }

    /// <summary>
    /// Filters an <c>ALP1</c> <see cref="double"/> stream into a <see cref="BooleanSeries"/>, skipping full decompression
    /// whenever the embedded zone map proves <see cref="BlockPruneResult.Skip"/> or <see cref="BlockPruneResult.AllMatch"/>.
    /// </summary>
    public static BooleanSeries FilterAlpDoubles(
        ReadOnlySpan<byte> compressed,
        double threshold,
        FilterOperation op,
        ValidityMask? validityMask,
        out AlpBlockFilterResult result,
        string name = "filter")
    {
        ArgumentNullException.ThrowIfNull(name);
        ValidateFilterOperation(op);
        int count = ReadValidatedAlpFloat64Header(compressed, out AlpZoneMapSummary zoneMap);
        if (validityMask != null && validityMask.Length != count)
            throw new ArgumentException($"ValidityMask length {validityMask.Length} does not match ALP1 element count {count}.", nameof(validityMask));

        int nullCount = validityMask?.NullCount ?? 0;
        BlockPruneResult prune = PruneBlock(in zoneMap, count, nullCount, threshold, op);

        var series = new BooleanSeries(name, count);
        try
        {
            Span<bool> dst = series.Memory.Span.Slice(0, count);
            if (validityMask != null)
            {
                series.ValidityMask.CopyFrom(validityMask);
            }

            if (prune == BlockPruneResult.Skip)
            {
                dst.Clear();
                result = new AlpBlockFilterResult(0, prune, Decompressed: false);
                return series;
            }

            if (prune == BlockPruneResult.AllMatch)
            {
                int matchCount = 0;
                if (validityMask == null || !validityMask.HasNulls)
                {
                    dst.Fill(true);
                    matchCount = count;
                }
                else
                {
                    for (int i = 0; i < count; i++)
                    {
                        if (validityMask.IsValid(i))
                        {
                            dst[i] = true;
                            matchCount++;
                        }
                        else
                        {
                            dst[i] = false;
                        }
                    }
                }

                result = new AlpBlockFilterResult(matchCount, prune, Decompressed: false);
                return series;
            }

            double[] rented = ArrayPool<double>.Shared.Rent(count);
            try
            {
                int decoded = AlpCodec.DecompressDoubles(compressed, rented.AsSpan(0, count));
                if (decoded != count)
                    throw new InvalidDataException($"ALP1 decoded element count mismatch: expected {count}, got {decoded}.");

                int matchCount = 0;
                bool hasNulls = validityMask != null && validityMask.HasNulls;
                for (int i = 0; i < count; i++)
                {
                    if (hasNulls && validityMask!.IsNull(i))
                    {
                        dst[i] = false;
                        continue;
                    }

                    bool matched = MatchesDouble(rented[i], threshold, op);
                    dst[i] = matched;
                    if (matched) matchCount++;
                }

                result = new AlpBlockFilterResult(matchCount, prune, Decompressed: true);
                return series;
            }
            finally
            {
                ArrayPool<double>.Shared.Return(rented);
            }
        }
        catch
        {
            series.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Evaluates a predicate on an <c>ALP1</c> <see cref="double"/> stream directly into a <see cref="ValidityMask"/>
    /// (<c>1</c> = valid match, <c>0</c> = non-match or null), skipping decompression on <c>Skip</c>/<c>AllMatch</c>.
    /// </summary>
    public static AlpBlockFilterResult FilterAlpDoublesToMask(
        ReadOnlySpan<byte> compressed,
        double threshold,
        FilterOperation op,
        ValidityMask? validityMask,
        ValidityMask destination)
    {
        ArgumentNullException.ThrowIfNull(destination);
        ValidateFilterOperation(op);
        int count = ReadValidatedAlpFloat64Header(compressed, out AlpZoneMapSummary zoneMap);
        if (destination.Length != count)
            throw new ArgumentException($"Destination ValidityMask length {destination.Length} does not match ALP1 element count {count}.", nameof(destination));
        if (validityMask != null && validityMask.Length != count)
            throw new ArgumentException($"ValidityMask length {validityMask.Length} does not match ALP1 element count {count}.", nameof(validityMask));

        int nullCount = validityMask?.NullCount ?? 0;
        BlockPruneResult prune = PruneBlock(in zoneMap, count, nullCount, threshold, op);

        if (prune == BlockPruneResult.Skip)
        {
            destination.SetAllNull();
            return new AlpBlockFilterResult(0, prune, Decompressed: false);
        }

        if (prune == BlockPruneResult.AllMatch)
        {
            if (validityMask == null || !validityMask.HasNulls)
            {
                destination.SetAllValid();
                return new AlpBlockFilterResult(count, prune, Decompressed: false);
            }

            destination.CopyFrom(validityMask);
            return new AlpBlockFilterResult(count - nullCount, prune, Decompressed: false);
        }

        double[] rented = ArrayPool<double>.Shared.Rent(count);
        try
        {
            int decoded = AlpCodec.DecompressDoubles(compressed, rented.AsSpan(0, count));
            if (decoded != count)
                throw new InvalidDataException($"ALP1 decoded element count mismatch: expected {count}, got {decoded}.");

            destination.SetAllNull();
            int matchCount = 0;
            bool hasNulls = validityMask != null && validityMask.HasNulls;
            for (int i = 0; i < count; i++)
            {
                if (hasNulls && validityMask!.IsNull(i)) continue;
                if (MatchesDouble(rented[i], threshold, op))
                {
                    destination.SetValid(i);
                    matchCount++;
                }
            }

            return new AlpBlockFilterResult(matchCount, prune, Decompressed: true);
        }
        finally
        {
            ArrayPool<double>.Shared.Return(rented);
        }
    }

    // =========================================================================
    // 2. FSST (FsstCodec) — Compressed-domain string filtering & Utf8View round-trip
    // =========================================================================

    /// <summary>
    /// Trains an <see cref="FsstCodec"/> and compresses a <see cref="Utf8ViewSeries"/> into an <see cref="FsstColumnBlock"/>.
    /// </summary>
    public static FsstColumnBlock EncodeUtf8View(
        Utf8ViewSeries series,
        int maxSymbols = FsstCodec.MaxSymbols,
        int maxTrainingSamples = 4096)
    {
        ArgumentNullException.ThrowIfNull(series);
        if (maxSymbols < 0 || maxSymbols > FsstCodec.MaxSymbols)
            throw new ArgumentOutOfRangeException(nameof(maxSymbols));
        ArgumentOutOfRangeException.ThrowIfNegative(maxTrainingSamples);

        int len = series.Length;
        var srcMask = series.ValidityMask;
        ValidityMask? maskCopy = null;
        if (srcMask.HasNulls)
        {
            maskCopy = new ValidityMask(len);
            maskCopy.CopyFrom(srcMask);
        }

        var samples = new List<byte[]>(Math.Min(len, maxTrainingSamples));
        if (len > 0 && maxTrainingSamples > 0 && maxSymbols > 0)
        {
            int stride = len <= maxTrainingSamples ? 1 : (len + maxTrainingSamples - 1) / maxTrainingSamples;
            for (int i = 0; i < len && samples.Count < maxTrainingSamples; i += stride)
            {
                if (srcMask.IsNull(i)) continue;
                ReadOnlySpan<byte> row = series.GetSpan(i);
                if (!row.IsEmpty)
                {
                    samples.Add(row.ToArray());
                }
            }
        }

        FsstCodec codec = FsstCodec.Train(samples, maxSymbols);
        var offsets = new int[len + 1];
        long totalUncompressed = 0;

        int initialCap = (int)Math.Max(64L, Math.Min((long)len * 4L, 1L << 20));
        byte[] rented = ArrayPool<byte>.Shared.Rent(initialCap);
        int cursor = 0;
        try
        {
            for (int i = 0; i < len; i++)
            {
                offsets[i] = cursor;
                if (srcMask.IsNull(i)) continue;

                ReadOnlySpan<byte> row = series.GetSpan(i);
                totalUncompressed = checked(totalUncompressed + row.Length);
                if (row.IsEmpty) continue;

                byte[] compressed = codec.Compress(row);
                if (compressed.Length > rented.Length - cursor)
                {
                    long needed = (long)cursor + compressed.Length;
                    if (needed > Array.MaxLength)
                        throw new InvalidOperationException("Total FSST-compressed payload exceeds maximum array size.");
                    long next = Math.Min((long)Array.MaxLength, Math.Max((long)rented.Length * 2L, needed));
                    byte[] grown = ArrayPool<byte>.Shared.Rent((int)next);
                    rented.AsSpan(0, cursor).CopyTo(grown);
                    ArrayPool<byte>.Shared.Return(rented);
                    rented = grown;
                }

                compressed.CopyTo(rented.AsSpan(cursor, compressed.Length));
                cursor += compressed.Length;
            }
            offsets[len] = cursor;

            if (totalUncompressed > Array.MaxLength)
                throw new InvalidOperationException("Total uncompressed UTF-8 bytes exceed maximum array size.");

            byte[] payload = cursor > 0 ? rented.AsSpan(0, cursor).ToArray() : Array.Empty<byte>();
            return new FsstColumnBlock(series.Name, codec, len, (int)totalUncompressed, payload, offsets, maskCopy);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    internal static int ComputeMaxFsstRowScratch(int maxCompressedLen, int totalUncompressedBytes)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(maxCompressedLen);
        ArgumentOutOfRangeException.ThrowIfNegative(totalUncompressedBytes);
        if (maxCompressedLen == 0)
            return 0;

        long upperBound = Math.Min(
            (long)maxCompressedLen * FsstCodec.MaxSymbolLength,
            Math.Max((long)StringView16.InlineCapacity, totalUncompressedBytes));
        return (int)upperBound;
    }

    /// <summary>
    /// Decodes an <see cref="FsstColumnBlock"/> back into a <see cref="Utf8ViewSeries"/>, preserving inline
    /// <see cref="StringView16"/> descriptors (&lt;= 12 UTF-8 bytes) and <see cref="ValidityMask"/> nulls.
    /// </summary>
    public static Utf8ViewSeries DecodeToUtf8View(FsstColumnBlock block)
    {
        ArgumentNullException.ThrowIfNull(block);
        int len = block.RowCount;
        var viewsOwner = new MemoryOwnerColumn<StringView16>(len, clear: true);
        var mask = new ValidityMask(len);
        if (block.ValidityMask != null)
        {
            mask.CopyFrom(block.ValidityMask);
        }

        int maxCompressedLen = 0;
        for (int i = 0; i < len; i++)
        {
            if (mask.IsNull(i)) continue;
            int rowLen = block.GetCompressedRow(i).Length;
            if (rowLen > maxCompressedLen) maxCompressedLen = rowLen;
        }

        int maxRowScratch = ComputeMaxFsstRowScratch(maxCompressedLen, block.TotalUncompressedBytes);

        byte[]? scratch = maxRowScratch > 0 ? ArrayPool<byte>.Shared.Rent(maxRowScratch) : null;
        byte[] outlineBuf = block.TotalUncompressedBytes > 0 ? new byte[block.TotalUncompressedBytes] : Array.Empty<byte>();
        int outlineCursor = 0;

        try
        {
            Span<StringView16> views = viewsOwner.Memory.Span;
            for (int i = 0; i < len; i++)
            {
                if (mask.IsNull(i)) continue;

                ReadOnlySpan<byte> compressed = block.GetCompressedRow(i);
                if (compressed.IsEmpty)
                {
                    views[i] = StringView16.FromInline(ReadOnlySpan<byte>.Empty);
                    continue;
                }

                Span<byte> rowScratch = scratch.AsSpan(0, maxRowScratch);
                int decodedLen = block.Codec.Decompress(compressed, rowScratch);
                ReadOnlySpan<byte> decoded = rowScratch.Slice(0, decodedLen);

                if (decodedLen <= StringView16.InlineCapacity)
                {
                    views[i] = StringView16.FromInline(decoded);
                }
                else
                {
                    if (decodedLen > outlineBuf.Length - outlineCursor)
                        throw new InvalidDataException("FSST decoded payload exceeds recorded uncompressed byte count.");
                    decoded.CopyTo(outlineBuf.AsSpan(outlineCursor, decodedLen));
                    uint prefix = StringView16.ReadPrefix(decoded);
                    views[i] = StringView16.FromOutline(decodedLen, prefix, 0, outlineCursor);
                    outlineCursor += decodedLen;
                }
            }

            byte[][] buffers;
            if (outlineCursor == 0)
            {
                buffers = Array.Empty<byte[]>();
            }
            else if (outlineCursor == outlineBuf.Length)
            {
                buffers = [outlineBuf];
            }
            else
            {
                byte[] trimmed = new byte[outlineCursor];
                outlineBuf.AsSpan(0, outlineCursor).CopyTo(trimmed);
                buffers = [trimmed];
            }

            return new Utf8ViewSeries(block.Name, len, viewsOwner, buffers, mask);
        }
        catch
        {
            viewsOwner.Dispose();
            throw;
        }
        finally
        {
            if (scratch != null)
            {
                ArrayPool<byte>.Shared.Return(scratch);
            }
        }
    }

    /// <summary>
    /// Evaluates exact string equality directly in the FSST compressed domain without decompressing rows.
    /// </summary>
    public static BooleanSeries FilterFsstEquals(FsstColumnBlock block, string target, string? resultName = null)
    {
        ArgumentNullException.ThrowIfNull(block);
        ArgumentNullException.ThrowIfNull(target);
        int byteCount = Encoding.UTF8.GetByteCount(target);
        if (byteCount <= FsstStackallocThreshold)
        {
            Span<byte> utf8 = stackalloc byte[byteCount];
            int written = Encoding.UTF8.GetBytes(target.AsSpan(), utf8);
            return FilterFsstEquals(block, utf8.Slice(0, written), resultName);
        }

        byte[] rented = ArrayPool<byte>.Shared.Rent(byteCount);
        try
        {
            int written = Encoding.UTF8.GetBytes(target.AsSpan(), rented.AsSpan(0, byteCount));
            return FilterFsstEquals(block, rented.AsSpan(0, written), resultName);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    /// <summary>
    /// Evaluates exact UTF-8 byte equality directly in the FSST compressed domain without decompressing rows.
    /// </summary>
    public static BooleanSeries FilterFsstEquals(FsstColumnBlock block, ReadOnlySpan<byte> targetUtf8, string? resultName = null)
    {
        ArgumentNullException.ThrowIfNull(block);
        return EvaluateFsstPredicate(block, targetUtf8, startsWith: false, resultName ?? block.Name);
    }

    /// <summary>
    /// Evaluates string prefix matching directly in the FSST compressed domain without decompressing rows.
    /// </summary>
    public static BooleanSeries FilterFsstStartsWith(FsstColumnBlock block, string prefix, string? resultName = null)
    {
        ArgumentNullException.ThrowIfNull(block);
        ArgumentNullException.ThrowIfNull(prefix);
        int byteCount = Encoding.UTF8.GetByteCount(prefix);
        if (byteCount <= FsstStackallocThreshold)
        {
            Span<byte> utf8 = stackalloc byte[byteCount];
            int written = Encoding.UTF8.GetBytes(prefix.AsSpan(), utf8);
            return FilterFsstStartsWith(block, utf8.Slice(0, written), resultName);
        }

        byte[] rented = ArrayPool<byte>.Shared.Rent(byteCount);
        try
        {
            int written = Encoding.UTF8.GetBytes(prefix.AsSpan(), rented.AsSpan(0, byteCount));
            return FilterFsstStartsWith(block, rented.AsSpan(0, written), resultName);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    /// <summary>
    /// Evaluates UTF-8 prefix matching directly in the FSST compressed domain without decompressing rows.
    /// </summary>
    public static BooleanSeries FilterFsstStartsWith(FsstColumnBlock block, ReadOnlySpan<byte> prefixUtf8, string? resultName = null)
    {
        ArgumentNullException.ThrowIfNull(block);
        return EvaluateFsstPredicate(block, prefixUtf8, startsWith: true, resultName ?? block.Name);
    }

    /// <summary>
    /// Evaluates exact UTF-8 byte equality in the FSST compressed domain into a <see cref="ValidityMask"/>
    /// (<c>1</c> = valid match, <c>0</c> = non-match or null), returning total match count.
    /// </summary>
    public static int FilterFsstEqualsToMask(FsstColumnBlock block, ReadOnlySpan<byte> targetUtf8, ValidityMask destination)
        => EvaluateFsstPredicateToMask(block, targetUtf8, startsWith: false, destination);

    /// <summary>
    /// Evaluates UTF-8 prefix matching in the FSST compressed domain into a <see cref="ValidityMask"/>
    /// (<c>1</c> = valid match, <c>0</c> = non-match or null), returning total match count.
    /// </summary>
    public static int FilterFsstStartsWithToMask(FsstColumnBlock block, ReadOnlySpan<byte> prefixUtf8, ValidityMask destination)
        => EvaluateFsstPredicateToMask(block, prefixUtf8, startsWith: true, destination);

    private static BooleanSeries EvaluateFsstPredicate(FsstColumnBlock block, ReadOnlySpan<byte> needleUtf8, bool startsWith, string resultName)
    {
        int len = block.RowCount;
        var srcMask = block.ValidityMask;
        var codec = block.Codec;
        var result = new BooleanSeries(resultName, len);
        try
        {
            if (srcMask != null)
            {
                result.ValidityMask.CopyFrom(srcMask);
            }

            Span<bool> dst = result.Memory.Span.Slice(0, len);
            for (int i = 0; i < len; i++)
            {
                if (srcMask != null && srcMask.IsNull(i))
                {
                    dst[i] = false;
                    continue;
                }

                ReadOnlySpan<byte> compressed = block.GetCompressedRow(i);
                dst[i] = startsWith
                    ? codec.StartsWithCompressed(compressed, needleUtf8)
                    : codec.EqualsCompressed(compressed, needleUtf8);
            }

            return result;
        }
        catch
        {
            result.Dispose();
            throw;
        }
    }

    private static int EvaluateFsstPredicateToMask(FsstColumnBlock block, ReadOnlySpan<byte> needleUtf8, bool startsWith, ValidityMask destination)
    {
        ArgumentNullException.ThrowIfNull(block);
        ArgumentNullException.ThrowIfNull(destination);
        if (destination.Length != block.RowCount)
            throw new ArgumentException($"Destination ValidityMask length {destination.Length} does not match FSST row count {block.RowCount}.", nameof(destination));

        destination.SetAllNull();
        int len = block.RowCount;
        var srcMask = block.ValidityMask;
        var codec = block.Codec;
        int matchCount = 0;

        for (int i = 0; i < len; i++)
        {
            if (srcMask != null && srcMask.IsNull(i)) continue;
            ReadOnlySpan<byte> compressed = block.GetCompressedRow(i);
            bool matched = startsWith
                ? codec.StartsWithCompressed(compressed, needleUtf8)
                : codec.EqualsCompressed(compressed, needleUtf8);
            if (matched)
            {
                destination.SetValid(i);
                matchCount++;
            }
        }

        return matchCount;
    }

    // =========================================================================
    // 3. FastLanesTransposed1024 (FLMM1024) — Int32Series round-trip & scan
    // =========================================================================

    /// <summary>
    /// Encodes an <see cref="Int32Series"/> into 1024-row Frame-of-Reference <c>FLMM1024</c> bit-packed blocks,
    /// handling arbitrary prime/tail lengths, full 32-bit signed range, and <see cref="ValidityMask"/> nulls.
    /// </summary>
    public static FlmmInt32Column EncodeInt32Flmm1024(Int32Series series)
    {
        ArgumentNullException.ThrowIfNull(series);
        int len = series.Length;
        var srcMask = series.ValidityMask;
        ValidityMask? maskCopy = null;
        if (srcMask.HasNulls)
        {
            maskCopy = new ValidityMask(len);
            maskCopy.CopyFrom(srcMask);
        }

        if (len == 0)
        {
            return new FlmmInt32Column(series.Name, 0, Array.Empty<byte>(), Array.Empty<FlmmInt32BlockMeta>(), maskCopy);
        }

        const int blockSize = FastLanesTransposed1024.BlockSize;
        int blockCount = (len - 1) / blockSize + 1;
        var metas = new FlmmInt32BlockMeta[blockCount];
        ReadOnlySpan<int> src = series.Memory.Span.Slice(0, len);
        bool hasNulls = srcMask.HasNulls;

        uint[] blockBuf = ArrayPool<uint>.Shared.Rent(blockSize);
        int initialPackedCap = (int)Math.Max(64L, Math.Min((long)blockCount * 512L, 1L << 20));
        byte[] packedScratch = ArrayPool<byte>.Shared.Rent(initialPackedCap);
        int packedCursor = 0;

        try
        {
            Span<uint> buf = blockBuf.AsSpan(0, blockSize);
            for (int b = 0; b < blockCount; b++)
            {
                int rowStart = b * blockSize;
                int count = Math.Min(blockSize, len - rowStart);

                bool anyValid = false;
                int minVal = int.MaxValue;
                int maxVal = int.MinValue;

                for (int i = 0; i < count; i++)
                {
                    if (hasNulls && srcMask.IsNull(rowStart + i)) continue;
                    int v = src[rowStart + i];
                    if (!anyValid)
                    {
                        minVal = v;
                        maxVal = v;
                        anyValid = true;
                    }
                    else
                    {
                        if (v < minVal) minVal = v;
                        if (v > maxVal) maxVal = v;
                    }
                }

                if (!anyValid)
                {
                    metas[b] = new FlmmInt32BlockMeta(0, 0, 0, (ushort)count, IsAllNull: true, packedCursor, 0);
                    continue;
                }

                uint range = unchecked((uint)maxVal - (uint)minVal);
                int bitWidth = range == 0 ? 0 : (32 - BitOperations.LeadingZeroCount(range));
                int byteLen = FastLanesTransposed1024.GetPackedByteLength(bitWidth);

                if (bitWidth > 0)
                {
                    if (byteLen > packedScratch.Length - packedCursor)
                    {
                        long needed = (long)packedCursor + byteLen;
                        if (needed > Array.MaxLength)
                            throw new InvalidOperationException("Total FLMM1024 packed payload exceeds maximum array size.");
                        long next = Math.Min((long)Array.MaxLength, Math.Max((long)packedScratch.Length * 2L, needed));
                        byte[] grown = ArrayPool<byte>.Shared.Rent((int)next);
                        packedScratch.AsSpan(0, packedCursor).CopyTo(grown);
                        ArrayPool<byte>.Shared.Return(packedScratch);
                        packedScratch = grown;
                    }

                    uint minU = unchecked((uint)minVal);
                    for (int i = 0; i < count; i++)
                    {
                        buf[i] = (hasNulls && srcMask.IsNull(rowStart + i))
                            ? 0u
                            : unchecked((uint)src[rowStart + i] - minU);
                    }
                    if (count < blockSize)
                    {
                        buf.Slice(count, blockSize - count).Clear();
                    }

                    FastLanesTransposed1024.Pack1024(buf, packedScratch.AsSpan(packedCursor, byteLen), bitWidth);
                }

                metas[b] = new FlmmInt32BlockMeta(minVal, maxVal, (byte)bitWidth, (ushort)count, IsAllNull: false, packedCursor, byteLen);
                packedCursor += byteLen;
            }

            byte[] packedData = packedCursor > 0 ? packedScratch.AsSpan(0, packedCursor).ToArray() : Array.Empty<byte>();
            return new FlmmInt32Column(series.Name, len, packedData, metas, maskCopy);
        }
        finally
        {
            ArrayPool<uint>.Shared.Return(blockBuf);
            ArrayPool<byte>.Shared.Return(packedScratch);
        }
    }

    /// <summary>
    /// Decodes an <see cref="FlmmInt32Column"/> back into an <see cref="Int32Series"/>, preserving nulls and exact values.
    /// </summary>
    public static Int32Series DecodeInt32Flmm1024(FlmmInt32Column column)
    {
        ArgumentNullException.ThrowIfNull(column);
        int len = column.RowCount;
        var series = new Int32Series(column.Name, len);
        uint[]? rented = null;
        try
        {
            if (column.ValidityMask != null)
            {
                series.ValidityMask.CopyFrom(column.ValidityMask);
            }

            if (len == 0) return series;

            Span<int> dst = series.Memory.Span.Slice(0, len);
            ReadOnlySpan<byte> packed = column.PackedData;
            rented = ArrayPool<uint>.Shared.Rent(FastLanesTransposed1024.BlockSize);
            Span<uint> unpacked = rented.AsSpan(0, FastLanesTransposed1024.BlockSize);
            int rowStart = 0;

            for (int b = 0; b < column.BlockCount; b++)
            {
                FlmmInt32BlockMeta meta = column.GetBlockMeta(b);
                int count = meta.Count;

                if (meta.IsAllNull)
                {
                    dst.Slice(rowStart, count).Clear();
                }
                else if (meta.BitWidth == 0)
                {
                    dst.Slice(rowStart, count).Fill(meta.MinValue);
                }
                else
                {
                    FastLanesTransposed1024.Unpack1024(packed.Slice(meta.ByteOffset, meta.ByteLength), unpacked, meta.BitWidth);
                    uint minU = unchecked((uint)meta.MinValue);
                    for (int i = 0; i < count; i++)
                    {
                        dst[rowStart + i] = unchecked((int)(unpacked[i] + minU));
                    }
                }

                rowStart += count;
            }

            return series;
        }
        catch
        {
            series.Dispose();
            throw;
        }
        finally
        {
            if (rented != null)
            {
                ArrayPool<uint>.Shared.Return(rented);
            }
        }
    }

    /// <summary>
    /// Evaluates a threshold comparison directly over <c>FLMM1024</c> blocks into a <see cref="BooleanSeries"/>,
    /// using per-block FOR min/max bounds to skip unpacking pruned or all-matching blocks.
    /// </summary>
    public static BooleanSeries FilterInt32Flmm1024(
        FlmmInt32Column column,
        int threshold,
        FilterOperation op,
        out FlmmScanResult scanResult,
        string? resultName = null)
    {
        ArgumentNullException.ThrowIfNull(column);
        ValidateFilterOperation(op);

        int len = column.RowCount;
        var srcMask = column.ValidityMask;
        bool hasNulls = srcMask != null && srcMask.HasNulls;
        var result = new BooleanSeries(resultName ?? column.Name, len);
        uint[]? rented = null;

        try
        {
            if (srcMask != null)
            {
                result.ValidityMask.CopyFrom(srcMask);
            }

            if (len == 0)
            {
                scanResult = new FlmmScanResult(0, 0, 0, 0);
                return result;
            }

            Span<bool> dst = result.Memory.Span.Slice(0, len);
            ReadOnlySpan<byte> packed = column.PackedData;
            int matchCount = 0;
            int skipped = 0;
            int allMatch = 0;
            int unpackedBlocks = 0;
            int rowStart = 0;

            for (int b = 0; b < column.BlockCount; b++)
            {
                FlmmInt32BlockMeta meta = column.GetBlockMeta(b);
                int count = meta.Count;
                BlockPruneResult prune = meta.IsAllNull
                    ? BlockPruneResult.Skip
                    : FilterKernels.PruneBlock(meta.MinValue, meta.MaxValue, count, 0, threshold, op);

                if (prune == BlockPruneResult.Skip)
                {
                    dst.Slice(rowStart, count).Clear();
                    skipped++;
                }
                else if (prune == BlockPruneResult.AllMatch)
                {
                    allMatch++;
                    if (!hasNulls)
                    {
                        dst.Slice(rowStart, count).Fill(true);
                        matchCount += count;
                    }
                    else
                    {
                        for (int i = 0; i < count; i++)
                        {
                            int row = rowStart + i;
                            if (srcMask!.IsValid(row))
                            {
                                dst[row] = true;
                                matchCount++;
                            }
                            else
                            {
                                dst[row] = false;
                            }
                        }
                    }
                }
                else
                {
                    rented ??= ArrayPool<uint>.Shared.Rent(FastLanesTransposed1024.BlockSize);
                    Span<uint> unpacked = rented.AsSpan(0, FastLanesTransposed1024.BlockSize);
                    FastLanesTransposed1024.Unpack1024(packed.Slice(meta.ByteOffset, meta.ByteLength), unpacked, meta.BitWidth);
                    unpackedBlocks++;

                    // Because Partial guarantees meta.MinValue <= threshold <= meta.MaxValue,
                    // unsigned delta comparison preserves signed int32 order across the entire int32 domain.
                    uint threshDelta = unchecked((uint)threshold - (uint)meta.MinValue);
                    for (int i = 0; i < count; i++)
                    {
                        int row = rowStart + i;
                        if (hasNulls && srcMask!.IsNull(row))
                        {
                            dst[row] = false;
                            continue;
                        }

                        bool matched = MatchesUInt32(unpacked[i], threshDelta, op);
                        dst[row] = matched;
                        if (matched) matchCount++;
                    }
                }

                rowStart += count;
            }

            scanResult = new FlmmScanResult(matchCount, skipped, allMatch, unpackedBlocks);
            return result;
        }
        catch
        {
            result.Dispose();
            throw;
        }
        finally
        {
            if (rented != null)
            {
                ArrayPool<uint>.Shared.Return(rented);
            }
        }
    }

    /// <summary>
    /// Evaluates a threshold comparison directly over <c>FLMM1024</c> blocks into a <see cref="ValidityMask"/>
    /// (<c>1</c> = valid match, <c>0</c> = non-match or null), skipping pruned and all-matching blocks.
    /// </summary>
    public static FlmmScanResult FilterInt32Flmm1024ToMask(
        FlmmInt32Column column,
        int threshold,
        FilterOperation op,
        ValidityMask destination)
    {
        ArgumentNullException.ThrowIfNull(column);
        ArgumentNullException.ThrowIfNull(destination);
        ValidateFilterOperation(op);
        if (destination.Length != column.RowCount)
            throw new ArgumentException($"Destination ValidityMask length {destination.Length} does not match FLMM1024 row count {column.RowCount}.", nameof(destination));

        destination.SetAllNull();
        if (column.RowCount == 0)
            return new FlmmScanResult(0, 0, 0, 0);

        var srcMask = column.ValidityMask;
        bool hasNulls = srcMask != null && srcMask.HasNulls;
        ReadOnlySpan<byte> packed = column.PackedData;
        uint[]? rented = null;
        int matchCount = 0;
        int skipped = 0;
        int allMatch = 0;
        int unpackedBlocks = 0;
        int rowStart = 0;

        try
        {
            for (int b = 0; b < column.BlockCount; b++)
            {
                FlmmInt32BlockMeta meta = column.GetBlockMeta(b);
                int count = meta.Count;
                BlockPruneResult prune = meta.IsAllNull
                    ? BlockPruneResult.Skip
                    : FilterKernels.PruneBlock(meta.MinValue, meta.MaxValue, count, 0, threshold, op);

                if (prune == BlockPruneResult.Skip)
                {
                    skipped++;
                }
                else if (prune == BlockPruneResult.AllMatch)
                {
                    allMatch++;
                    for (int i = 0; i < count; i++)
                    {
                        int row = rowStart + i;
                        if (!hasNulls || srcMask!.IsValid(row))
                        {
                            destination.SetValid(row);
                            matchCount++;
                        }
                    }
                }
                else
                {
                    rented ??= ArrayPool<uint>.Shared.Rent(FastLanesTransposed1024.BlockSize);
                    Span<uint> unpacked = rented.AsSpan(0, FastLanesTransposed1024.BlockSize);
                    FastLanesTransposed1024.Unpack1024(packed.Slice(meta.ByteOffset, meta.ByteLength), unpacked, meta.BitWidth);
                    unpackedBlocks++;

                    uint threshDelta = unchecked((uint)threshold - (uint)meta.MinValue);
                    for (int i = 0; i < count; i++)
                    {
                        int row = rowStart + i;
                        if (hasNulls && srcMask!.IsNull(row)) continue;
                        if (MatchesUInt32(unpacked[i], threshDelta, op))
                        {
                            destination.SetValid(row);
                            matchCount++;
                        }
                    }
                }

                rowStart += count;
            }

            return new FlmmScanResult(matchCount, skipped, allMatch, unpackedBlocks);
        }
        finally
        {
            if (rented != null)
            {
                ArrayPool<uint>.Shared.Return(rented);
            }
        }
    }

    // =========================================================================
    // Shared helpers
    // =========================================================================

    private static int ReadValidatedAlpFloat64Header(ReadOnlySpan<byte> compressed, out AlpZoneMapSummary zoneMap)
    {
        if (compressed.Length < AlpCodec.HeaderSize)
            throw new InvalidDataException($"ALP1 stream truncated: {compressed.Length} bytes < {AlpCodec.HeaderSize}-byte header.");
        if (compressed[4] != AlpElementTypeFloat64)
            throw new InvalidDataException($"Expected ALP1 Float64 element type ({AlpElementTypeFloat64}), got {compressed[4]}.");

        zoneMap = AlpCodec.ReadZoneMap(compressed);
        return AlpCodec.ReadElementCount(compressed);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static BlockPruneResult PruneFiniteDoubleBounds(double min, double max, double threshold, FilterOperation op)
    {
        return op switch
        {
            FilterOperation.GreaterThan => max <= threshold ? BlockPruneResult.Skip : (min > threshold ? BlockPruneResult.AllMatch : BlockPruneResult.Partial),
            FilterOperation.GreaterThanOrEqual => max < threshold ? BlockPruneResult.Skip : (min >= threshold ? BlockPruneResult.AllMatch : BlockPruneResult.Partial),
            FilterOperation.LessThan => min >= threshold ? BlockPruneResult.Skip : (max < threshold ? BlockPruneResult.AllMatch : BlockPruneResult.Partial),
            FilterOperation.LessThanOrEqual => min > threshold ? BlockPruneResult.Skip : (max <= threshold ? BlockPruneResult.AllMatch : BlockPruneResult.Partial),
            FilterOperation.Equal => (threshold < min || threshold > max) ? BlockPruneResult.Skip : ((min == max && min == threshold) ? BlockPruneResult.AllMatch : BlockPruneResult.Partial),
            FilterOperation.NotEqual => (min == max && min == threshold) ? BlockPruneResult.Skip : ((threshold < min || threshold > max) ? BlockPruneResult.AllMatch : BlockPruneResult.Partial),
            _ => throw new ArgumentOutOfRangeException(nameof(op), op, $"Unsupported FilterOperation: {op}")
        };
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool MatchesDouble(double value, double threshold, FilterOperation op) => op switch
    {
        FilterOperation.Equal => value == threshold,
        FilterOperation.NotEqual => value != threshold,
        FilterOperation.GreaterThan => value > threshold,
        FilterOperation.GreaterThanOrEqual => value >= threshold,
        FilterOperation.LessThan => value < threshold,
        FilterOperation.LessThanOrEqual => value <= threshold,
        _ => throw new ArgumentOutOfRangeException(nameof(op), op, $"Unsupported FilterOperation: {op}")
    };

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool MatchesUInt32(uint value, uint threshold, FilterOperation op) => op switch
    {
        FilterOperation.Equal => value == threshold,
        FilterOperation.NotEqual => value != threshold,
        FilterOperation.GreaterThan => value > threshold,
        FilterOperation.GreaterThanOrEqual => value >= threshold,
        FilterOperation.LessThan => value < threshold,
        FilterOperation.LessThanOrEqual => value <= threshold,
        _ => throw new ArgumentOutOfRangeException(nameof(op), op, $"Unsupported FilterOperation: {op}")
    };

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void ValidateFilterOperation(FilterOperation op)
    {
        if (op is < FilterOperation.Equal or > FilterOperation.LessThanOrEqual)
            throw new ArgumentOutOfRangeException(nameof(op), op, $"Unsupported FilterOperation: {op}");
    }
}
