// CA2208: the name reported is the caller's settings parameter that is wrong, not this method's parameter.
#pragma warning disable CA2208

namespace NymBroker.Shared;

/// <summary>The connection-string check the four queue-table endpoints share (#154): there is no default to fall back on.</summary>
internal static class QueueConnectionString
{
    /// <summary>Throws when <paramref name="connectionString"/> is empty, naming the endpoint, so a missing setting fails at registration.</summary>
    public static void Require(string endpointKind, string endpointName, string? connectionString)
    {
        if (string.IsNullOrWhiteSpace(connectionString))
            throw new ArgumentException(
                $"{endpointKind} endpoint '{endpointName}': ConnectionString is required. There is no default; set it in the endpoint's settings or its configuration entry.",
                "settings");
    }
}
