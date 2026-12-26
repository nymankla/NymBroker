using System.Text;

namespace NymBroker.Core.Serialize;

/// <summary>
/// Received envelope bytes as the UTF-8 without a byte order mark that System.Text.Json reads. A file written by another
/// program may start with one, or be UTF-16 (Windows PowerShell's <c>&gt;</c>), and an endpoint passes the bytes on
/// unchanged (#258).
/// </summary>
internal static class EnvelopeText
{
    /// <summary>The bytes without a UTF-8 byte order mark, converted if they start with a UTF-16 one; otherwise the same span.</summary>
    public static ReadOnlySpan<byte> ToUtf8(ReadOnlySpan<byte> received) => received switch
    {
        [0xEF, 0xBB, 0xBF, .. var utf8] => utf8,
        [0xFF, 0xFE, .. var utf16] => Convert(Encoding.Unicode, utf16),
        [0xFE, 0xFF, .. var utf16] => Convert(Encoding.BigEndianUnicode, utf16),
        _ => received
    };

    /// <summary><see cref="ToUtf8"/> for a caller that needs an array: the same one when there is no byte order mark.</summary>
    public static byte[] ToUtf8Array(byte[] received)
    {
        var utf8 = ToUtf8(received);
        return utf8 == received ? received : utf8.ToArray();   // compares the reference and the length, not the content
    }

    private static byte[] Convert(Encoding encoding, ReadOnlySpan<byte> text) => Encoding.UTF8.GetBytes(encoding.GetString(text));
}
