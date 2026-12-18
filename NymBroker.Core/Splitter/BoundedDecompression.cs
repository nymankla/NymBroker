using System.Buffers;

namespace NymBroker.Core.Splitter;

/// <summary>
/// A compressor that can stop decompressing once the output passes a size. The broker decompresses bytes that came from
/// a transport, so a few kilobytes of crafted data could otherwise expand until the process runs out of memory.
/// </summary>
internal interface IBoundedDecompressor
{
    /// <summary>Decompresses <paramref name="data"/>; throws <see cref="DecompressedTooLargeException"/> as soon as the output passes <paramref name="maxBytes"/>.</summary>
    byte[] Decompress(byte[] data, int maxBytes);
}

/// <summary>The decompressed output passed the limit; decompression stopped there.</summary>
internal sealed class DecompressedTooLargeException(int maxBytes)
    : Exception($"The decompressed data is larger than {maxBytes} bytes.");

internal static class BoundedDecompression
{
    private const int BufferSize = 81920;

    /// <summary>Reads <paramref name="decompressor"/> to the end, or throws once more than <paramref name="maxBytes"/> came out.</summary>
    public static byte[] ReadAtMost(Stream decompressor, int maxBytes)
    {
        using var output = new MemoryStream();
        var buffer = ArrayPool<byte>.Shared.Rent(BufferSize);
        try
        {
            int read;
            while ((read = decompressor.Read(buffer, 0, buffer.Length)) > 0)
            {
                if (output.Length + read > maxBytes)
                    throw new DecompressedTooLargeException(maxBytes);
                output.Write(buffer, 0, read);
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
        return output.ToArray();
    }
}
