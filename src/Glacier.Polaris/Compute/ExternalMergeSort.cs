using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using Glacier.Polaris.Data;

namespace Glacier.Polaris.Compute
{
    /// <summary>
    /// Out-of-core K-Way External Merge Sort engine.
    /// Manages memory budgets, spills sorted runs to temporary chunked binary files
    /// protected by CRC32 checksums, and performs streaming K-Way tournament merges
    /// to emit sorted batches without loading full spill runs back into RAM.
    /// </summary>
    public static class ExternalMergeSort
    {
        public static long DefaultSpillBudget { get; set; } = 256L * 1024 * 1024;
        private const int SpillChunkRowLimit = 16_384;
        private const int MaxSpillColumns = 65_536;
        private const int MaxSpillChunkPayloadBytes = 256 * 1024 * 1024;

        public static async IAsyncEnumerable<DataFrame> SortAsync(
            IAsyncEnumerable<DataFrame> source,
            string[] columnNames,
            bool[] descending,
            long? budgetBytes = null,
            int outputBatchSize = 65536)
        {
            if (outputBatchSize <= 0)
                throw new ArgumentOutOfRangeException(nameof(outputBatchSize), "Output batch size must be positive.");

            long effectiveBudget = budgetBytes ?? DefaultSpillBudget;
            var currentChunks = new List<DataFrame>();
            long currentBytes = 0;
            var spillFiles = new List<string>();

            try
            {
                await foreach (var chunk in source.ConfigureAwait(false))
                {
                    if (chunk.RowCount == 0)
                    {
                        chunk.Dispose();
                        continue;
                    }

                    currentChunks.Add(chunk);
                    currentBytes += chunk.EstimatedSize();

                    if (currentBytes >= effectiveBudget)
                    {
                        SpillCurrentChunks(currentChunks, columnNames, descending, spillFiles);
                        currentBytes = 0;
                    }
                }

                if (spillFiles.Count == 0)
                {
                    if (currentChunks.Count == 0) yield break;

                    DataFrame fullDf = currentChunks.Count == 1 ? currentChunks[0] : DataFrame.Concat(currentChunks);
                    DataFrame sorted;
                    try
                    {
                        sorted = SortSingleRun(fullDf, columnNames, descending);
                    }
                    finally
                    {
                        if (currentChunks.Count > 1) fullDf.Dispose();
                        foreach (var c in currentChunks) c.Dispose();
                        currentChunks.Clear();
                    }
                    yield return sorted;
                    yield break;
                }

                if (currentChunks.Count > 0)
                {
                    SpillCurrentChunks(currentChunks, columnNames, descending, spillFiles);
                }

                await foreach (var outDf in MergeSpillFilesAsync(spillFiles, columnNames, descending, outputBatchSize).ConfigureAwait(false))
                {
                    yield return outDf;
                }
            }
            finally
            {
                foreach (var c in currentChunks)
                {
                    c.Dispose();
                }
                currentChunks.Clear();

                foreach (var path in spillFiles)
                {
                    if (File.Exists(path))
                    {
                        try
                        {
                            File.Delete(path);
                        }
                        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                        {
                            System.Diagnostics.Trace.TraceWarning($"ExternalMergeSort cleanup failed for '{path}': {ex.Message}");
                        }
                    }
                }
            }
        }

        private static void SpillCurrentChunks(
            List<DataFrame> currentChunks,
            string[] columnNames,
            bool[] descending,
            List<string> spillFiles)
        {
            DataFrame runDf = currentChunks.Count == 1 ? currentChunks[0] : DataFrame.Concat(currentChunks);
            DataFrame? sortedRun = null;
            try
            {
                sortedRun = SortSingleRun(runDf, columnNames, descending);
                string spillPath = Path.Combine(Path.GetTempPath(), $"polaris_sort_run_{Guid.NewGuid():N}.tmp");
                SpillRunWriter.WriteRun(sortedRun, spillPath);
                spillFiles.Add(spillPath);
            }
            finally
            {
                sortedRun?.Dispose();
                if (currentChunks.Count > 1) runDf.Dispose();
                foreach (var c in currentChunks) c.Dispose();
                currentChunks.Clear();
            }
        }

        private static DataFrame SortSingleRun(DataFrame df, string[] columnNames, bool[] descending)
        {
            var indices = SortKernels.MultiColumnSort(df, columnNames, descending);
            var sortedCols = new List<ISeries>(df.Columns.Count);
            try
            {
                foreach (var col in df.Columns)
                {
                    var newCol = UniqueKernels.CreateSeriesForTake(col, indices);
                    try
                    {
                        col.Take(newCol, indices);
                        sortedCols.Add(newCol);
                    }
                    catch
                    {
                        newCol.Dispose();
                        throw;
                    }
                }
                return new DataFrame(sortedCols);
            }
            catch
            {
                foreach (var c in sortedCols) c.Dispose();
                throw;
            }
        }

        private static async IAsyncEnumerable<DataFrame> MergeSpillFilesAsync(
            List<string> spillFiles,
            string[] columnNames,
            bool[] descending,
            int batchSize)
        {
            var readers = new List<SpillRunReader>(spillFiles.Count);
            try
            {
                foreach (var file in spillFiles)
                {
                    readers.Add(new SpillRunReader(file));
                }

                var comparer = new HeadCursorComparer(readers, columnNames, descending);
                var queue = new PriorityQueue<int, int>(readers.Count, comparer);

                List<ISeries>? templateCols = null;
                for (int i = 0; i < readers.Count; i++)
                {
                    if (readers[i].HasCurrent)
                    {
                        if (templateCols == null)
                        {
                            templateCols = new List<ISeries>(readers[i].CurrentColumns.Count);
                            foreach (var c in readers[i].CurrentColumns)
                                templateCols.Add(UniqueKernels.CloneWithName(c, c.Name, 0));
                        }
                        queue.Enqueue(i, i);
                    }
                }

                if (queue.Count == 0 || templateCols == null)
                {
                    if (templateCols != null)
                        foreach (var c in templateCols) c.Dispose();
                    yield break;
                }

                StreamingBatchBuilder? batchBuilder = null;
                try
                {
                    batchBuilder = new StreamingBatchBuilder(templateCols, batchSize);
                    while (queue.Count > 0)
                    {
                        int runIdx = queue.Dequeue();
                        var reader = readers[runIdx];
                        batchBuilder.AppendRow(reader.CurrentColumns, reader.CurrentLocalRow);

                        if (reader.MoveNext())
                        {
                            queue.Enqueue(runIdx, runIdx);
                        }

                        if (batchBuilder.RowCount >= batchSize)
                        {
                            yield return batchBuilder.Flush();
                        }
                    }

                    if (batchBuilder.RowCount > 0)
                    {
                        yield return batchBuilder.Flush();
                    }
                }
                finally
                {
                    batchBuilder?.Dispose();
                    foreach (var c in templateCols) c.Dispose();
                }
            }
            finally
            {
                foreach (var r in readers) r.Dispose();
            }

            await Task.CompletedTask;
        }

        private sealed class StreamingBatchBuilder : IDisposable
        {
            private readonly List<ISeries> _templateCols;
            private readonly int _capacity;
            private ISeries?[] _fixedBuffers;
            private VarLenColumnBuilder?[] _varLenBuffers;
            public int RowCount { get; private set; }

            public StreamingBatchBuilder(List<ISeries> templateCols, int capacity)
            {
                _templateCols = templateCols;
                _capacity = capacity;
                _fixedBuffers = new ISeries?[templateCols.Count];
                _varLenBuffers = new VarLenColumnBuilder?[templateCols.Count];
                AllocateBuffers();
            }

            private void AllocateBuffers()
            {
                for (int c = 0; c < _templateCols.Count; c++)
                {
                    var tmpl = _templateCols[c];
                    if (tmpl is Utf8ViewSeries)
                    {
                        _varLenBuffers[c] = new VarLenColumnBuilder(tmpl.Name, isUtf8: true, _capacity, isUtf8View: true);
                    }
                    else if (tmpl is Utf8StringSeries)
                    {
                        _varLenBuffers[c] = new VarLenColumnBuilder(tmpl.Name, isUtf8: true, _capacity);
                    }
                    else if (tmpl is BinarySeries)
                    {
                        _varLenBuffers[c] = new VarLenColumnBuilder(tmpl.Name, isUtf8: false, _capacity);
                    }
                    else
                    {
                        _fixedBuffers[c] = UniqueKernels.CloneWithName(tmpl, tmpl.Name, _capacity);
                    }
                }
                RowCount = 0;
            }

            public void AppendRow(List<ISeries> srcCols, int srcRow)
            {
                int dstRow = RowCount;
                for (int c = 0; c < _templateCols.Count; c++)
                {
                    var srcCol = srcCols[c];
                    var varLen = _varLenBuffers[c];
                    if (varLen != null)
                    {
                        if (srcCol.ValidityMask.IsNull(srcRow))
                        {
                            varLen.AppendNull();
                        }
                        else if (srcCol is Utf8ViewSeries uv)
                        {
                            varLen.Append(uv.GetSpan(srcRow));
                        }
                        else if (srcCol is Utf8StringSeries u8)
                        {
                            varLen.Append(u8.GetStringSpan(srcRow));
                        }
                        else if (srcCol is BinarySeries bin)
                        {
                            varLen.Append(bin.GetSpan(srcRow));
                        }
                    }
                    else
                    {
                        srcCol.Take(_fixedBuffers[c]!, srcRow, dstRow);
                    }
                }
                RowCount++;
            }

            public DataFrame Flush()
            {
                int count = RowCount;
                var cols = new List<ISeries>(_templateCols.Count);
                try
                {
                    for (int c = 0; c < _templateCols.Count; c++)
                    {
                        var varLen = _varLenBuffers[c];
                        if (varLen != null)
                        {
                            cols.Add(varLen.Build());
                        }
                        else
                        {
                            var buf = _fixedBuffers[c]!;
                            if (count == _capacity)
                            {
                                cols.Add(buf);
                                _fixedBuffers[c] = null;
                            }
                            else
                            {
                                var trimmed = UniqueKernels.CloneWithName(buf, buf.Name, count);
                                int[] idx = new int[count];
                                for (int i = 0; i < count; i++) idx[i] = i;
                                buf.Take(trimmed, idx);
                                buf.Dispose();
                                _fixedBuffers[c] = null;
                                cols.Add(trimmed);
                            }
                        }
                    }
                    var df = new DataFrame(cols);
                    AllocateBuffers();
                    return df;
                }
                catch
                {
                    foreach (var c in cols) c.Dispose();
                    throw;
                }
            }

                public void Dispose()
                {
                    for (int c = 0; c < _fixedBuffers.Length; c++)
                    {
                        _fixedBuffers[c]?.Dispose();
                        _fixedBuffers[c] = null;
                    }
                }
        }

        private sealed class VarLenColumnBuilder
        {
            private readonly string _name;
            private readonly bool _isUtf8;
            private readonly bool _isUtf8View;
            private readonly List<byte> _data = new();
            private readonly List<int> _offsets;
            private readonly List<bool> _nulls;

            public VarLenColumnBuilder(string name, bool isUtf8, int capacity, bool isUtf8View = false)
            {
                _name = name;
                _isUtf8 = isUtf8;
                _isUtf8View = isUtf8View;
                _offsets = new List<int>(capacity + 1) { 0 };
                _nulls = new List<bool>(capacity);
            }

            public void AppendNull()
            {
                _nulls.Add(true);
                _offsets.Add(_data.Count);
            }

            public void Append(ReadOnlySpan<byte> bytes)
            {
                _nulls.Add(false);
                if (!bytes.IsEmpty)
                {
                    foreach (byte b in bytes) _data.Add(b);
                }
                _offsets.Add(_data.Count);
            }

            public ISeries Build()
            {
                int rowCount = _nulls.Count;
                int totalBytes = _data.Count;
                var dataSpan = CollectionsMarshal.AsSpan(_data);
                var offsetSpan = CollectionsMarshal.AsSpan(_offsets);

                if (_isUtf8View)
                {
                    using var tmp = new Utf8StringSeries(_name, rowCount, totalBytes);
                    if (totalBytes > 0) dataSpan.CopyTo(tmp.DataBytes.Span);
                    offsetSpan.CopyTo(tmp.Offsets.Span);
                    for (int i = 0; i < rowCount; i++)
                        if (_nulls[i]) tmp.ValidityMask.SetNull(i);
                    return Utf8ViewSeries.FromUtf8Series(tmp);
                }
                if (_isUtf8)
                {
                    var u8 = new Utf8StringSeries(_name, rowCount, totalBytes);
                    if (totalBytes > 0) dataSpan.CopyTo(u8.DataBytes.Span);
                    offsetSpan.CopyTo(u8.Offsets.Span);
                    for (int i = 0; i < rowCount; i++)
                        if (_nulls[i]) u8.ValidityMask.SetNull(i);
                    return u8;
                }
                else
                {
                    var bin = new BinarySeries(_name, rowCount, totalBytes);
                    if (totalBytes > 0) dataSpan.CopyTo(bin.DataBytes.Span);
                    offsetSpan.CopyTo(bin.Offsets.Span);
                    for (int i = 0; i < rowCount; i++)
                        if (_nulls[i]) bin.ValidityMask.SetNull(i);
                    return bin;
                }
            }
        }

        private sealed class HeadCursorComparer : IComparer<int>
        {
            private readonly List<SpillRunReader> _readers;
            private readonly string[] _sortCols;
            private readonly bool[] _descending;
            private readonly int[][] _colIndices;

            public HeadCursorComparer(List<SpillRunReader> readers, string[] sortCols, bool[] descending)
            {
                _readers = readers;
                _sortCols = sortCols;
                _descending = descending;
                _colIndices = new int[readers.Count][];

                for (int r = 0; r < readers.Count; r++)
                {
                    _colIndices[r] = new int[sortCols.Length];
                    if (!readers[r].HasCurrent) continue;
                    var cols = readers[r].CurrentColumns;
                    for (int s = 0; s < sortCols.Length; s++)
                    {
                        _colIndices[r][s] = cols.FindIndex(c => c.Name.Equals(sortCols[s], StringComparison.OrdinalIgnoreCase));
                    }
                }
            }

            public int Compare(int runX, int runY)
            {
                var rX = _readers[runX];
                var rY = _readers[runY];
                int rowX = rX.CurrentLocalRow;
                int rowY = rY.CurrentLocalRow;

                for (int s = 0; s < _sortCols.Length; s++)
                {
                    int colIdxX = _colIndices[runX][s];
                    int colIdxY = _colIndices[runY][s];
                    if (colIdxX < 0 || colIdxY < 0) continue;

                    var colX = rX.CurrentColumns[colIdxX];
                    var colY = rY.CurrentColumns[colIdxY];

                    bool nullX = colX.ValidityMask.IsNull(rowX);
                    bool nullY = colY.ValidityMask.IsNull(rowY);
                    if (nullX && nullY) continue;
                    if (nullX) return 1;
                    if (nullY) return -1;

                    int cmp = CompareNonNullValues(colX, rowX, colY, rowY);
                    if (cmp != 0)
                    {
                        return _descending[s] ? -cmp : cmp;
                    }
                }

                int runCmp = runX.CompareTo(runY);
                return runCmp != 0 ? runCmp : rX.GlobalRowIndex.CompareTo(rY.GlobalRowIndex);
            }

            private static int CompareNonNullValues(ISeries colX, int rowX, ISeries colY, int rowY)
            {
                if (colX is Int32Series i32X && colY is Int32Series i32Y)
                    return i32X.Memory.Span[rowX].CompareTo(i32Y.Memory.Span[rowY]);

                if (colX is Int64Series i64X && colY is Int64Series i64Y)
                    return i64X.Memory.Span[rowX].CompareTo(i64Y.Memory.Span[rowY]);

                if (colX is Float64Series f64X && colY is Float64Series f64Y)
                    return f64X.Memory.Span[rowX].CompareTo(f64Y.Memory.Span[rowY]);

                if (colX is Float32Series f32X && colY is Float32Series f32Y)
                    return f32X.Memory.Span[rowX].CompareTo(f32Y.Memory.Span[rowY]);

                if (colX is Utf8ViewSeries viewX && colY is Utf8ViewSeries viewY)
                    return StringView16.Compare(in viewX.Views[rowX], viewX.DataBuffers, in viewY.Views[rowY], viewY.DataBuffers);

                if (colX is Utf8ViewSeries viewXMix && colY is Utf8StringSeries strYMix)
                    return viewXMix.GetSpan(rowX).SequenceCompareTo(strYMix.GetStringSpan(rowY));

                if (colX is Utf8StringSeries strXMix && colY is Utf8ViewSeries viewYMix)
                    return strXMix.GetStringSpan(rowX).SequenceCompareTo(viewYMix.GetSpan(rowY));

                if (colX is Utf8StringSeries strX && colY is Utf8StringSeries strY)
                    return strX.GetStringSpan(rowX).SequenceCompareTo(strY.GetStringSpan(rowY));

                var valX = colX.Get(rowX) as IComparable;
                var valY = colY.Get(rowY);
                return valX?.CompareTo(valY) ?? 0;
            }
        }

        private sealed class SpillRunReader : IDisposable
        {
            private readonly FileStream _fs;
            private readonly BinaryReader _reader;
            private readonly int _totalRows;
            private readonly int _colCount;
            private readonly int _chunkCount;
            private int _chunksRead;
            private int _globalRowsConsumed;
            private int _chunkRowCount;
            private int _localRow;
            private List<ISeries> _currentCols = new();

            public bool HasCurrent => _currentCols.Count > 0 && _localRow < _chunkRowCount;
            public List<ISeries> CurrentColumns => _currentCols;
            public int CurrentLocalRow => _localRow;
            public int GlobalRowIndex => _globalRowsConsumed + _localRow;
            public int TotalRowCount => _totalRows;

            public SpillRunReader(string filePath)
            {
                _fs = new FileStream(filePath, FileMode.Open, FileAccess.Read, FileShare.Read, 65536);
                _reader = new BinaryReader(_fs);
                try
                {
                    if (_fs.Length < 16)
                        throw new InvalidDataException("Spill run file is truncated (header < 16 bytes).");

                    uint magic = _reader.ReadUInt32();
                    if (magic != SpillRunWriter.Magic)
                        throw new InvalidDataException($"Invalid Polaris spill run magic header: 0x{magic:X8}.");

                    _totalRows = _reader.ReadInt32();
                    _colCount = _reader.ReadInt32();
                    _chunkCount = _reader.ReadInt32();

                    if (_totalRows < 0)
                        throw new InvalidDataException("Invalid spill run totalRowCount.");
                    if (_colCount < 0 || _colCount > MaxSpillColumns)
                        throw new InvalidDataException($"Invalid spill run colCount: {_colCount}.");
                    if (_chunkCount < 0)
                        throw new InvalidDataException("Invalid spill run chunkCount.");

                    LoadNextChunk();
                }
                catch
                {
                    DisposeCurrentColumns();
                    _reader.Dispose();
                    _fs.Dispose();
                    throw;
                }
            }

            public bool MoveNext()
            {
                if (!HasCurrent) return false;
                _localRow++;
                if (_localRow < _chunkRowCount) return true;

                _globalRowsConsumed += _chunkRowCount;
                return LoadNextChunk();
            }

            private bool LoadNextChunk()
            {
                DisposeCurrentColumns();
                _chunkRowCount = 0;
                _localRow = 0;

                if (_chunksRead >= _chunkCount)
                {
                    if (_globalRowsConsumed != _totalRows)
                        throw new InvalidDataException($"Spill run row count mismatch: header declared {_totalRows}, read {_globalRowsConsumed}.");
                    return false;
                }

                long remaining = _fs.Length - _fs.Position;
                if (remaining < 12)
                    throw new InvalidDataException("Spill run chunk header truncated.");

                int chunkRows = _reader.ReadInt32();
                int payloadLen = _reader.ReadInt32();
                uint expectedCrc = _reader.ReadUInt32();

                if (chunkRows <= 0 || chunkRows > SpillChunkRowLimit)
                    throw new InvalidDataException($"Invalid spill chunk row count: {chunkRows}.");
                if ((long)_globalRowsConsumed + chunkRows > _totalRows)
                    throw new InvalidDataException("Spill chunk exceeds header totalRowCount.");

                remaining = _fs.Length - _fs.Position;
                if (payloadLen < 0 || payloadLen > MaxSpillChunkPayloadBytes || payloadLen > remaining)
                    throw new InvalidDataException($"Invalid spill chunk payload length: {payloadLen} (remaining: {remaining}).");

                byte[] payload = new byte[payloadLen];
                _fs.ReadExactly(payload);

                uint actualCrc = Crc32.Compute(payload);
                if (actualCrc != expectedCrc)
                    throw new InvalidDataException($"Spill chunk CRC32 mismatch (expected 0x{expectedCrc:X8}, got 0x{actualCrc:X8}).");

                _currentCols = SpillRunWriter.DecodeChunk(payload, chunkRows, _colCount);
                _chunkRowCount = chunkRows;
                _chunksRead++;
                return true;
            }

            private void DisposeCurrentColumns()
            {
                foreach (var c in _currentCols)
                {
                    c.Dispose();
                }
                _currentCols.Clear();
            }

            public void Dispose()
            {
                DisposeCurrentColumns();
                _reader.Dispose();
                _fs.Dispose();
            }
        }

        private enum SpillColumnTag : byte
        {
            Utf8String = 1,
            Int32 = 2,
            Int64 = 3,
            Float64 = 4,
            Float32 = 5,
            Boolean = 6,
            Int8 = 7,
            UInt8 = 8,
            Int16 = 9,
            UInt16 = 10,
            UInt32 = 11,
            UInt64 = 12,
            Date = 13,
            Datetime = 14,
            Decimal = 15,
            Duration = 16,
            Time = 17,
            Binary = 18,
            Null = 19,
            Utf8View = 20,
            FallbackUtf8 = 255
        }

        private static class Crc32
        {
            private static readonly uint[] Table = BuildTable();

            private static uint[] BuildTable()
            {
                var table = new uint[256];
                const uint poly = 0xEDB88320u;
                for (uint i = 0; i < 256; i++)
                {
                    uint crc = i;
                    for (int j = 0; j < 8; j++)
                        crc = (crc & 1) != 0 ? (crc >> 1) ^ poly : crc >> 1;
                    table[i] = crc;
                }
                return table;
            }

            public static uint Compute(ReadOnlySpan<byte> data)
            {
                uint crc = 0xFFFFFFFFu;
                for (int i = 0; i < data.Length; i++)
                    crc = (crc >> 8) ^ Table[(crc ^ data[i]) & 0xFF];
                return ~crc;
            }
        }

        private static class SpillRunWriter
        {
            public const uint Magic = 0x53504C33; // 'SPL3' v3 chunked CRC32 format

            private static SpillColumnTag GetTag(ISeries col) => col switch
            {
                Utf8ViewSeries => SpillColumnTag.Utf8View,
                Utf8StringSeries => SpillColumnTag.Utf8String,
                Int32Series => SpillColumnTag.Int32,
                Int64Series => SpillColumnTag.Int64,
                Float64Series => SpillColumnTag.Float64,
                Float32Series => SpillColumnTag.Float32,
                BooleanSeries => SpillColumnTag.Boolean,
                Int8Series => SpillColumnTag.Int8,
                UInt8Series => SpillColumnTag.UInt8,
                Int16Series => SpillColumnTag.Int16,
                UInt16Series => SpillColumnTag.UInt16,
                UInt32Series => SpillColumnTag.UInt32,
                UInt64Series => SpillColumnTag.UInt64,
                DateSeries => SpillColumnTag.Date,
                DatetimeSeries => SpillColumnTag.Datetime,
                DecimalSeries => SpillColumnTag.Decimal,
                DurationSeries => SpillColumnTag.Duration,
                TimeSeries => SpillColumnTag.Time,
                BinarySeries => SpillColumnTag.Binary,
                NullSeries => SpillColumnTag.Null,
                _ => SpillColumnTag.FallbackUtf8
            };

            public static void WriteRun(DataFrame df, string filePath)
            {
                int totalRows = df.RowCount;
                int colCount = df.Columns.Count;
                int chunkCount = totalRows == 0 ? 0 : (totalRows + SpillChunkRowLimit - 1) / SpillChunkRowLimit;

                using var fs = new FileStream(filePath, FileMode.Create, FileAccess.Write, FileShare.None, 65536);
                using var writer = new BinaryWriter(fs);

                writer.Write(Magic);
                writer.Write(totalRows);
                writer.Write(colCount);
                writer.Write(chunkCount);

                using var chunkStream = new MemoryStream(65536);
                using var chunkWriter = new BinaryWriter(chunkStream);

                for (int rowStart = 0; rowStart < totalRows; rowStart += SpillChunkRowLimit)
                {
                    int chunkRows = Math.Min(SpillChunkRowLimit, totalRows - rowStart);
                    chunkStream.SetLength(0);
                    chunkStream.Position = 0;

                    for (int c = 0; c < colCount; c++)
                    {
                        var col = df.Columns[c];
                        WriteColumnSlice(chunkWriter, col, rowStart, chunkRows);
                    }

                    chunkWriter.Flush();
                    ReadOnlySpan<byte> payload = chunkStream.GetBuffer().AsSpan(0, (int)chunkStream.Length);
                    uint crc = Crc32.Compute(payload);

                    writer.Write(chunkRows);
                    writer.Write(payload.Length);
                    writer.Write(crc);
                    fs.Write(payload);
                }
            }

            private static void WriteColumnSlice(BinaryWriter writer, ISeries col, int rowStart, int chunkRows)
            {
                var tag = GetTag(col);
                writer.Write(col.Name);
                writer.Write((byte)tag);
                writer.Write(chunkRows);

                bool anyNull = false;
                if (col.ValidityMask.HasNulls)
                {
                    for (int i = 0; i < chunkRows; i++)
                    {
                        if (col.ValidityMask.IsNull(rowStart + i)) { anyNull = true; break; }
                    }
                }

                writer.Write(anyNull);
                if (anyNull)
                {
                    int wordCount = (chunkRows + 63) / 64;
                    writer.Write(wordCount);
                    for (int w = 0; w < wordCount; w++)
                    {
                        ulong word = ulong.MaxValue;
                        int baseIdx = w * 64;
                        int bits = Math.Min(64, chunkRows - baseIdx);
                        for (int b = 0; b < bits; b++)
                        {
                            if (col.ValidityMask.IsNull(rowStart + baseIdx + b))
                                word &= ~(1UL << b);
                        }
                        writer.Write(word);
                    }
                }

                switch (col)
                {
                    case Utf8ViewSeries uv:
                    {
                        long totalLen = 0;
                        var views = uv.Views;
                        var bufs = uv.DataBuffers;
                        for (int i = 0; i < chunkRows; i++)
                        {
                            if (!uv.ValidityMask.IsNull(rowStart + i))
                                totalLen += views[rowStart + i].Length;
                        }
                        if (totalLen > int.MaxValue)
                            throw new InvalidDataException($"Utf8View spill column '{uv.Name}' chunk exceeds 2 GiB.");
                        writer.Write((int)totalLen);
                        for (int i = 0; i < chunkRows; i++)
                        {
                            if (!uv.ValidityMask.IsNull(rowStart + i))
                            {
                                var sp = StringView16.ResolveSpan(in views[rowStart + i], bufs);
                                if (!sp.IsEmpty) writer.Write(sp);
                            }
                        }
                        writer.Write((chunkRows + 1) * sizeof(int));
                        int cursor = 0;
                        for (int i = 0; i < chunkRows; i++)
                        {
                            writer.Write(cursor);
                            if (!uv.ValidityMask.IsNull(rowStart + i))
                                cursor += views[rowStart + i].Length;
                        }
                        writer.Write(cursor);
                        break;
                    }
                    case Utf8StringSeries u8:
                    {
                        var srcOffsets = u8.Offsets.Span;
                        int baseByte = srcOffsets[rowStart];
                        int endByte = srcOffsets[rowStart + chunkRows];
                        int dataLen = endByte - baseByte;
                        writer.Write(dataLen);
                        if (dataLen > 0) writer.Write(u8.DataBytes.Span.Slice(baseByte, dataLen));
                        writer.Write((chunkRows + 1) * sizeof(int));
                        for (int i = 0; i <= chunkRows; i++)
                            writer.Write(srcOffsets[rowStart + i] - baseByte);
                        break;
                    }
                    case BinarySeries bin:
                    {
                        var srcOffsets = bin.Offsets.Span;
                        int baseByte = srcOffsets[rowStart];
                        int endByte = srcOffsets[rowStart + chunkRows];
                        int dataLen = endByte - baseByte;
                        writer.Write(dataLen);
                        if (dataLen > 0) writer.Write(bin.DataBytes.Span.Slice(baseByte, dataLen));
                        writer.Write((chunkRows + 1) * sizeof(int));
                        for (int i = 0; i <= chunkRows; i++)
                            writer.Write(srcOffsets[rowStart + i] - baseByte);
                        break;
                    }
                    case Int32Series i32:
                        writer.Write(MemoryMarshal.AsBytes(i32.Memory.Span.Slice(rowStart, chunkRows)));
                        break;
                    case Int64Series i64:
                        writer.Write(MemoryMarshal.AsBytes(i64.Memory.Span.Slice(rowStart, chunkRows)));
                        break;
                    case Float64Series f64:
                        writer.Write(MemoryMarshal.AsBytes(f64.Memory.Span.Slice(rowStart, chunkRows)));
                        break;
                    case Float32Series f32:
                        writer.Write(MemoryMarshal.AsBytes(f32.Memory.Span.Slice(rowStart, chunkRows)));
                        break;
                    case BooleanSeries b:
                        writer.Write(MemoryMarshal.AsBytes(b.Memory.Span.Slice(rowStart, chunkRows)));
                        break;
                    case Int8Series i8:
                        writer.Write(MemoryMarshal.AsBytes(i8.Memory.Span.Slice(rowStart, chunkRows)));
                        break;
                    case UInt8Series ui8:
                        writer.Write(MemoryMarshal.AsBytes(ui8.Memory.Span.Slice(rowStart, chunkRows)));
                        break;
                    case Int16Series i16:
                        writer.Write(MemoryMarshal.AsBytes(i16.Memory.Span.Slice(rowStart, chunkRows)));
                        break;
                    case UInt16Series ui16:
                        writer.Write(MemoryMarshal.AsBytes(ui16.Memory.Span.Slice(rowStart, chunkRows)));
                        break;
                    case UInt32Series ui32:
                        writer.Write(MemoryMarshal.AsBytes(ui32.Memory.Span.Slice(rowStart, chunkRows)));
                        break;
                    case UInt64Series ui64:
                        writer.Write(MemoryMarshal.AsBytes(ui64.Memory.Span.Slice(rowStart, chunkRows)));
                        break;
                    case DateSeries dt:
                        writer.Write(MemoryMarshal.AsBytes(dt.Memory.Span.Slice(rowStart, chunkRows)));
                        break;
                    case DatetimeSeries dtm:
                        writer.Write(MemoryMarshal.AsBytes(dtm.Memory.Span.Slice(rowStart, chunkRows)));
                        break;
                    case DecimalSeries dec:
                        writer.Write(MemoryMarshal.AsBytes(dec.Memory.Span.Slice(rowStart, chunkRows)));
                        break;
                    case DurationSeries dur:
                        writer.Write(MemoryMarshal.AsBytes(dur.Memory.Span.Slice(rowStart, chunkRows)));
                        break;
                    case TimeSeries tm:
                        writer.Write(MemoryMarshal.AsBytes(tm.Memory.Span.Slice(rowStart, chunkRows)));
                        break;
                    case NullSeries:
                        break;
                    default:
                    {
                        for (int i = 0; i < chunkRows; i++)
                        {
                            var v = col.Get(rowStart + i);
                            writer.Write(v?.ToString() ?? string.Empty);
                        }
                        break;
                    }
                }
            }

            public static List<ISeries> DecodeChunk(byte[] payload, int expectedRows, int expectedCols)
            {
                using var ms = new MemoryStream(payload, writable: false);
                using var reader = new BinaryReader(ms);

                var cols = new List<ISeries>(expectedCols);
                try
                {
                    for (int c = 0; c < expectedCols; c++)
                    {
                        string name = reader.ReadString();
                        var tag = (SpillColumnTag)reader.ReadByte();
                        int length = reader.ReadInt32();
                        if (length != expectedRows)
                            throw new InvalidDataException($"Spill column '{name}' length {length} != chunk row count {expectedRows}.");

                        bool hasNulls = reader.ReadBoolean();
                        ulong[]? words = null;
                        if (hasNulls)
                        {
                            int expectedWords = (length + 63) / 64;
                            int wordCount = reader.ReadInt32();
                            if (wordCount != expectedWords)
                                throw new InvalidDataException($"Spill column '{name}' validity word count {wordCount} != {expectedWords}.");
                            words = new ulong[wordCount];
                            for (int w = 0; w < wordCount; w++)
                                words[w] = reader.ReadUInt64();
                        }

                        ISeries series = tag switch
                        {
                            SpillColumnTag.Utf8View => ReadUtf8View(ms, reader, name, length),
                            SpillColumnTag.Utf8String => ReadUtf8(ms, reader, name, length),
                            SpillColumnTag.Binary => ReadBinary(ms, reader, name, length),
                            SpillColumnTag.Int32 => ReadFixed(ms, new Int32Series(name, length), static s => MemoryMarshal.AsBytes(s.Memory.Span)),
                            SpillColumnTag.Int64 => ReadFixed(ms, new Int64Series(name, length), static s => MemoryMarshal.AsBytes(s.Memory.Span)),
                            SpillColumnTag.Float64 => ReadFixed(ms, new Float64Series(name, length), static s => MemoryMarshal.AsBytes(s.Memory.Span)),
                            SpillColumnTag.Float32 => ReadFixed(ms, new Float32Series(name, length), static s => MemoryMarshal.AsBytes(s.Memory.Span)),
                            SpillColumnTag.Boolean => ReadFixed(ms, new BooleanSeries(name, length), static s => MemoryMarshal.AsBytes(s.Memory.Span)),
                            SpillColumnTag.Int8 => ReadFixed(ms, new Int8Series(name, length), static s => MemoryMarshal.AsBytes(s.Memory.Span)),
                            SpillColumnTag.UInt8 => ReadFixed(ms, new UInt8Series(name, length), static s => MemoryMarshal.AsBytes(s.Memory.Span)),
                            SpillColumnTag.Int16 => ReadFixed(ms, new Int16Series(name, length), static s => MemoryMarshal.AsBytes(s.Memory.Span)),
                            SpillColumnTag.UInt16 => ReadFixed(ms, new UInt16Series(name, length), static s => MemoryMarshal.AsBytes(s.Memory.Span)),
                            SpillColumnTag.UInt32 => ReadFixed(ms, new UInt32Series(name, length), static s => MemoryMarshal.AsBytes(s.Memory.Span)),
                            SpillColumnTag.UInt64 => ReadFixed(ms, new UInt64Series(name, length), static s => MemoryMarshal.AsBytes(s.Memory.Span)),
                            SpillColumnTag.Date => ReadFixed(ms, new DateSeries(name, length), static s => MemoryMarshal.AsBytes(s.Memory.Span)),
                            SpillColumnTag.Datetime => ReadFixed(ms, new DatetimeSeries(name, length), static s => MemoryMarshal.AsBytes(s.Memory.Span)),
                            SpillColumnTag.Decimal => ReadFixed(ms, new DecimalSeries(name, length), static s => MemoryMarshal.AsBytes(s.Memory.Span)),
                            SpillColumnTag.Duration => ReadFixed(ms, new DurationSeries(name, length), static s => MemoryMarshal.AsBytes(s.Memory.Span)),
                            SpillColumnTag.Time => ReadFixed(ms, new TimeSeries(name, length), static s => MemoryMarshal.AsBytes(s.Memory.Span)),
                            SpillColumnTag.Null => new NullSeries(name, length),
                            SpillColumnTag.FallbackUtf8 => ReadFallbackUtf8(reader, name, length),
                            _ => throw new InvalidDataException($"Unknown spill column tag: {(byte)tag}.")
                        };

                        if (hasNulls && words != null)
                        {
                            for (int w = 0; w < Math.Min(words.Length, series.ValidityMask.WordCount); w++)
                            {
                                series.ValidityMask.SetWord(w, words[w]);
                            }
                        }

                        cols.Add(series);
                    }

                    if (ms.Position != ms.Length)
                        throw new InvalidDataException($"Spill chunk has {ms.Length - ms.Position} unexpected trailing bytes.");

                    return cols;
                }
                catch
                {
                    foreach (var c in cols) c.Dispose();
                    throw;
                }
            }

            private static TSeries ReadFixed<TSeries>(Stream stream, TSeries series, Func<TSeries, Span<byte>> getSpan) where TSeries : ISeries
            {
                try
                {
                    stream.ReadExactly(getSpan(series));
                    return series;
                }
                catch
                {
                    series.Dispose();
                    throw;
                }
            }

            private static Utf8ViewSeries ReadUtf8View(MemoryStream ms, BinaryReader reader, string name, int length)
            {
                using var u8 = ReadUtf8(ms, reader, name, length);
                return Utf8ViewSeries.FromUtf8Series(u8);
            }

            private static Utf8StringSeries ReadUtf8(MemoryStream ms, BinaryReader reader, string name, int length)
            {
                int dataByteLength = reader.ReadInt32();
                long remaining = ms.Length - ms.Position;
                if (dataByteLength < 0 || dataByteLength > remaining)
                    throw new InvalidDataException($"Invalid UTF-8 spill dataByteLength: {dataByteLength}.");

                var u8 = new Utf8StringSeries(name, length, dataByteLength);
                try
                {
                    if (dataByteLength > 0)
                        ms.ReadExactly(u8.DataBytes.Span.Slice(0, dataByteLength));

                    int offsetByteLength = reader.ReadInt32();
                    long expectedOffsetBytes = (long)(length + 1) * sizeof(int);
                    remaining = ms.Length - ms.Position;
                    if (offsetByteLength != expectedOffsetBytes || offsetByteLength > remaining)
                        throw new InvalidDataException($"Invalid UTF-8 spill offsetByteLength: {offsetByteLength} (expected {expectedOffsetBytes}).");

                    ms.ReadExactly(MemoryMarshal.AsBytes(u8.Offsets.Span.Slice(0, length + 1)));
                    ValidateOffsets(u8.Offsets.Span, length, dataByteLength, name);
                    return u8;
                }
                catch
                {
                    u8.Dispose();
                    throw;
                }
            }

            private static BinarySeries ReadBinary(MemoryStream ms, BinaryReader reader, string name, int length)
            {
                int dataByteLength = reader.ReadInt32();
                long remaining = ms.Length - ms.Position;
                if (dataByteLength < 0 || dataByteLength > remaining)
                    throw new InvalidDataException($"Invalid Binary spill dataByteLength: {dataByteLength}.");

                var bin = new BinarySeries(name, length, dataByteLength);
                try
                {
                    if (dataByteLength > 0)
                        ms.ReadExactly(bin.DataBytes.Span.Slice(0, dataByteLength));

                    int offsetByteLength = reader.ReadInt32();
                    long expectedOffsetBytes = (long)(length + 1) * sizeof(int);
                    remaining = ms.Length - ms.Position;
                    if (offsetByteLength != expectedOffsetBytes || offsetByteLength > remaining)
                        throw new InvalidDataException($"Invalid Binary spill offsetByteLength: {offsetByteLength} (expected {expectedOffsetBytes}).");

                    ms.ReadExactly(MemoryMarshal.AsBytes(bin.Offsets.Span.Slice(0, length + 1)));
                    ValidateOffsets(bin.Offsets.Span, length, dataByteLength, name);
                    return bin;
                }
                catch
                {
                    bin.Dispose();
                    throw;
                }
            }

            private static void ValidateOffsets(ReadOnlySpan<int> offsets, int length, int dataByteLength, string name)
            {
                if (offsets[0] != 0)
                    throw new InvalidDataException($"Spill column '{name}' offset[0] must be 0.");
                for (int i = 1; i <= length; i++)
                {
                    if (offsets[i] < offsets[i - 1] || offsets[i] > dataByteLength)
                        throw new InvalidDataException($"Spill column '{name}' has invalid non-monotonic or out-of-range offset at index {i}.");
                }
            }

            private static Utf8StringSeries ReadFallbackUtf8(BinaryReader reader, string name, int length)
            {
                var strings = new string?[length];
                for (int i = 0; i < length; i++) strings[i] = reader.ReadString();
                return Utf8StringSeries.FromStrings(name, strings);
            }
        }
    }
}
