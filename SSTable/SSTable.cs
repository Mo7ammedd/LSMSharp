using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using LSMTree.Core;
using LSMTree.BloomFilter;

namespace LSMTree.SSTable
{
    public class SSTable : IDisposable
    {
        private readonly string _filePath;
        private readonly FileStream? _fileStream;
        private readonly IBlockCache? _blockCache;
        internal IndexBlock? _indexBlock;
        internal MetaBlock? _metaBlock;
        internal Footer? _footer;
        private bool _disposed = false;

        public string FilePath => _filePath;
        public int Level => (int)(_metaBlock?.Level ?? 0);
        public string? MinKey => _metaBlock?.MinKey;
        public string? MaxKey => _metaBlock?.MaxKey;
        public int EntryCount => _metaBlock?.EntryCount ?? 0;

        private SSTable(string filePath, FileStream? fileStream = null, IBlockCache? blockCache = null)
        {
            _filePath = filePath;
            _fileStream = fileStream;
            _blockCache = blockCache;
        }

        public async Task<(bool found, Entry entry)> SearchAsync(string key)
        {
            if (_disposed || _indexBlock == null)
                return (false, default);

            if (!string.IsNullOrEmpty(MinKey) && !string.IsNullOrEmpty(MaxKey))
            {
                if (string.Compare(key, MinKey, StringComparison.Ordinal) < 0 ||
                    string.Compare(key, MaxKey, StringComparison.Ordinal) > 0)
                    return (false, default);
            }

            var (found, blockHandle) = _indexBlock.Search(key);
            if (!found)
                return (false, default);

            var dataBlock = await ReadDataBlockAsync(blockHandle);
            return dataBlock.Search(key);
        }

        public async Task<IEnumerable<Entry>> GetAllEntriesAsync()
        {
            if (_disposed)
                throw new ObjectDisposedException(nameof(SSTable));

            if (_indexBlock == null || _indexBlock.Entries == null)
                return new List<Entry>();

            var allEntries = new List<Entry>();

            foreach (var indexEntry in _indexBlock.Entries)
            {
                var dataBlock = await ReadDataBlockAsync(indexEntry.DataHandle);
                allEntries.AddRange(dataBlock.Entries);
            }

            return allEntries;
        }

        private async Task<DataBlock> ReadDataBlockAsync(BlockHandle handle)
        {
            if (_fileStream == null)
                throw new InvalidOperationException("File stream is not available");

            var cacheKey = new BlockCacheKey(_filePath, handle.Offset).ToString();
            
            if (_blockCache?.TryGet(cacheKey, out var cachedBlock) == true)
            {
                return cachedBlock;
            }

            var buffer = await ReadBlockAsync(_fileStream, handle);
            
            var dataBlock = new DataBlock();
            dataBlock.Decode(buffer);
            
            _blockCache?.Put(cacheKey, dataBlock);
            
            return dataBlock;
        }

        private static async Task<byte[]> ReadBlockAsync(FileStream stream, BlockHandle handle)
        {
            var fileLength = (ulong)stream.Length;
            if (handle.Length == 0 || handle.Length > int.MaxValue ||
                handle.Offset > fileLength || handle.Length > fileLength - handle.Offset)
                throw new InvalidDataException("SSTable block is outside the file or has an invalid length");

            var buffer = new byte[(int)handle.Length];
            var bytesRead = 0;
            while (bytesRead < buffer.Length)
            {
                // Explicit offsets avoid racing on a shared FileStream cursor. A read may
                // return fewer bytes than requested, so only decode after filling the block.
                var count = await RandomAccess.ReadAsync(stream.SafeFileHandle,
                    buffer.AsMemory(bytesRead), (long)handle.Offset + bytesRead);
                if (count == 0)
                    throw new EndOfStreamException("SSTable block ended before its recorded length");
                bytesRead += count;
            }
            return buffer;
        }

        public static async Task<SSTable> OpenAsync(string filePath, IBlockCache? blockCache = null)
        {
            if (!File.Exists(filePath))
                throw new FileNotFoundException($"SSTable file not found: {filePath}");

            var stream = new FileStream(filePath, FileMode.Open, FileAccess.Read, FileShare.Read,
                bufferSize: 4096, options: FileOptions.Asynchronous | FileOptions.RandomAccess);
            
            try
            {
                if (stream.Length < Footer.FooterSize)
                    throw new InvalidDataException("File too small to contain valid SSTable");

                var footerBytes = await ReadBlockAsync(stream,
                    new BlockHandle((ulong)(stream.Length - Footer.FooterSize), (ulong)Footer.FooterSize));

                var footer = new Footer();
                footer.Decode(footerBytes);

                var metaBytes = await ReadBlockAsync(stream, footer.MetaBlockHandle);

                var metaBlock = new MetaBlock();
                metaBlock.Decode(metaBytes);

                var indexBytes = await ReadBlockAsync(stream, footer.IndexBlockHandle);

                var indexBlock = new IndexBlock();
                indexBlock.Decode(indexBytes);

                var sstable = new SSTable(filePath, stream, blockCache);
                sstable._indexBlock = indexBlock;
                sstable._metaBlock = metaBlock;
                sstable._footer = footer;

                return sstable;
            }
            catch
            {
                stream.Dispose();
                throw;
            }
        }

        public static async Task<SSTable> BuildAsync(
            string filePath, 
            IEnumerable<Entry> entries, 
            int level = 0, 
            int dataBlockSize = 4096,
            CompressionType compressionType = CompressionType.GZip)
        {
            var sortedEntries = entries.OrderBy(e => e.Key, StringComparer.Ordinal).ToList();
            
            if (!sortedEntries.Any())
                throw new ArgumentException("Cannot build SSTable with no entries");

            // Ensure directory exists
            var directory = Path.GetDirectoryName(filePath);
            if (!string.IsNullOrEmpty(directory) && !Directory.Exists(directory))
            {
                Directory.CreateDirectory(directory);
            }

            using var stream = new FileStream(filePath, FileMode.Create, FileAccess.Write);
            
            var indexBlock = new IndexBlock();
            var metaBlock = new MetaBlock
            {
                Level = (ulong)level,
                EntryCount = sortedEntries.Count,
                MinKey = sortedEntries.First().Key,
                MaxKey = sortedEntries.Last().Key
            };

            // Write data blocks
            var currentBlockEntries = new List<Entry>();
            int currentBlockSize = 0;

            foreach (var entry in sortedEntries)
            {
                var entrySize = EstimateEntrySize(entry);
                
                if (currentBlockSize + entrySize > dataBlockSize && currentBlockEntries.Any())
                {
                    await WriteDataBlock(stream, currentBlockEntries, indexBlock, compressionType);
                    currentBlockEntries.Clear();
                    currentBlockSize = 0;
                }

                currentBlockEntries.Add(entry);
                currentBlockSize += entrySize;
            }

            if (currentBlockEntries.Any())
            {
                await WriteDataBlock(stream, currentBlockEntries, indexBlock, compressionType);
            }

            // Write meta block
            var metaBytes = metaBlock.Encode();
            var metaOffset = stream.Position;
            await stream.WriteAsync(metaBytes, 0, metaBytes.Length);
            var metaHandle = new BlockHandle((ulong)metaOffset, (ulong)metaBytes.Length);

            // Write index block
            var indexBytes = indexBlock.Encode();
            var indexOffset = stream.Position;
            await stream.WriteAsync(indexBytes, 0, indexBytes.Length);
            var indexHandle = new BlockHandle((ulong)indexOffset, (ulong)indexBytes.Length);

            // Write footer
            var footer = new Footer
            {
                MetaBlockHandle = metaHandle,
                IndexBlockHandle = indexHandle
            };
            var footerBytes = footer.Encode();
            await stream.WriteAsync(footerBytes, 0, footerBytes.Length);

            await stream.FlushAsync();

            return new SSTable(filePath);
        }

        private static async Task WriteDataBlock(
            FileStream stream, 
            List<Entry> entries, 
            IndexBlock indexBlock,
            CompressionType compressionType = CompressionType.GZip)
        {
            var dataBlock = new DataBlock(entries, compressionType);
            var dataBytes = dataBlock.Encode();
            
            var offset = stream.Position;
            await stream.WriteAsync(dataBytes, 0, dataBytes.Length);
            
            var handle = new BlockHandle((ulong)offset, (ulong)dataBytes.Length);
            var indexEntry = new IndexEntry(
                entries.First().Key, 
                entries.Last().Key, 
                handle);
            
            indexBlock.Entries.Add(indexEntry);
        }

        private static int EstimateEntrySize(Entry entry)
        {
            return sizeof(long) + 
                   sizeof(bool) + 
                   (entry.Key?.Length ?? 0) * sizeof(char) + 
                   (entry.Value?.Length ?? 0) + 
                   64;
        }

        public void Dispose()
        {
            if (!_disposed)
            {
                _fileStream?.Dispose();
                _disposed = true;
            }
        }
    }

    public class TableHandle
    {
        public int LevelIndex { get; set; }
        public string FilePath { get; set; }
        public IBloomFilter BloomFilter { get; set; }
        public IndexBlock DataBlockIndex { get; set; }
        public MetaBlock Metadata { get; set; }

        public TableHandle(
            int levelIndex, 
            string filePath, 
            IBloomFilter bloomFilter, 
            IndexBlock dataBlockIndex,
            MetaBlock metadata)
        {
            LevelIndex = levelIndex;
            FilePath = filePath ?? throw new ArgumentNullException(nameof(filePath));
            BloomFilter = bloomFilter ?? throw new ArgumentNullException(nameof(bloomFilter));
            DataBlockIndex = dataBlockIndex ?? throw new ArgumentNullException(nameof(dataBlockIndex));
            Metadata = metadata ?? throw new ArgumentNullException(nameof(metadata));
        }

        public string? MinKey => Metadata.MinKey;
        public string? MaxKey => Metadata.MaxKey;
        public int Level => (int)Metadata.Level;
    }
}
