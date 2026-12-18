namespace NymBroker.Core.Splitter;

/// <summary>
/// Compresses/decompresses the raw bytes of an oversized message before it is split into
/// <see cref="Aggregator.SplitMessage"/> parts. <see cref="Name"/> is stamped onto each part's
/// <see cref="Aggregator.SplitMessage.Compression"/> field so the receiving side knows how to
/// decode the reassembled bytes.
/// </summary>
public interface ICompressor
{
    /// <summary>Codec identifier stored in <see cref="Aggregator.SplitMessage.Compression"/>.</summary>
    string Name { get; }

    byte[] Compress(byte[] data);

    /// <summary>
    /// Decompresses received bytes. The broker rejects a result larger than its split message limit
    /// (<c>NymBrokerBuilder.LimitSplitMessageSize</c>). The built-in compressors stop as soon as they pass that limit;
    /// a custom one decompresses in full first, so read in chunks and cap the output yourself.
    /// </summary>
    byte[] Decompress(byte[] data);
}
