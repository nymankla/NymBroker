using System.Text;
using System.Text.Json;
using NymBroker.Core.Serialize;
using NymBroker.Core.Transform;

namespace NymBroker.CsvSample.Transform;

/// <summary>
/// Parses a single CSV line — orderId,customer,amount,priority — into a RawMessageContext
/// with messageType "order.created". Lines that don't have exactly 4 fields are dropped.
/// </summary>
public sealed class CsvOrderTransformer : IInputTransformer
{
    public RawMessageContext? Transform(ReadOnlySpan<byte> input, string? sourceEndpoint)
    {
        // This sample materializes to string for readability (Trim/Split); a span-first parser allocates less on hot paths.
        var line = Encoding.UTF8.GetString(input).Trim();
        var parts = line.Split(',');
        if (parts.Length != 4)
            return null;

        var orderId  = parts[0].Trim();
        var customer = parts[1].Trim();
        var priority = parts[3].Trim();

        if (!decimal.TryParse(parts[2].Trim(), System.Globalization.NumberStyles.Any,
                System.Globalization.CultureInfo.InvariantCulture, out var amount))
            return null;

        var json = JsonSerializer.SerializeToElement(new
        {
            orderId,
            customer,
            amount,
            priority
        });

        return new RawMessageContext
        {
            Id          = Guid.NewGuid(),
            CorrelationId = Guid.NewGuid(),
            MessageType = "order.created",
            Created     = DateTime.UtcNow,
            RawMessage  = json
        };
    }

    public RawMessageContext? TransformOptimized(ReadOnlySpan<byte> input, string? sourceEndpoint)
    {
        var line = TrimAsciiWhitespace(input);

        var firstComma = line.IndexOf((byte)',');
        if (firstComma < 0)
            return null;

        var secondSearch = line[(firstComma + 1)..];
        var secondCommaRelative = secondSearch.IndexOf((byte)',');
        if (secondCommaRelative < 0)
            return null;
        var secondComma = firstComma + 1 + secondCommaRelative;

        var thirdSearch = line[(secondComma + 1)..];
        var thirdCommaRelative = thirdSearch.IndexOf((byte)',');
        if (thirdCommaRelative < 0)
            return null;
        var thirdComma = secondComma + 1 + thirdCommaRelative;

        var first = line[..firstComma];
        var second = line[(firstComma + 1)..secondComma];
        var third = line[(secondComma + 1)..thirdComma];
        var fourth = line[(thirdComma + 1)..];

        if (fourth.IndexOf((byte)',') >= 0)
            return null;

        var orderId = Encoding.UTF8.GetString(first).Trim();
        var customer = Encoding.UTF8.GetString(second).Trim();
        var priority = Encoding.UTF8.GetString(fourth).Trim();

        var amountText = TrimAsciiWhitespace(third);
        if (!decimal.TryParse(amountText, System.Globalization.NumberStyles.Any,
                System.Globalization.CultureInfo.InvariantCulture, out var amount))
            return null;

        var json = JsonSerializer.SerializeToElement(new
        {
            orderId,
            customer,
            amount,
            priority
        });

        return new RawMessageContext
        {
            Id = Guid.NewGuid(),
            CorrelationId = Guid.NewGuid(),
            MessageType = "order.created",
            Created = DateTime.UtcNow,
            RawMessage = json
        };
    }

    private static ReadOnlySpan<byte> TrimAsciiWhitespace(ReadOnlySpan<byte> value)
    {
        var start = 0;
        while (start < value.Length && IsAsciiWhitespace(value[start]))
            start++;

        var end = value.Length - 1;
        while (end >= start && IsAsciiWhitespace(value[end]))
            end--;

        return value[start..(end + 1)];
    }

    private static bool IsAsciiWhitespace(byte value)
        => value is (byte)' ' or (byte)'\t' or (byte)'\r' or (byte)'\n' or (byte)'\f' or (byte)'\v';
}
