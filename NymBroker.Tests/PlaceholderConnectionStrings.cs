namespace NymBroker.Tests;

/// <summary>
/// Connection strings for tests that register or construct an endpoint or store without connecting to it (#154: there is
/// no default). Nothing listens on these hosts.
/// </summary>
internal static class PlaceholderConnectionStrings
{
    public const string SqlServer = "Server=placeholder.invalid;Database=nymbroker;Integrated Security=true";
    public const string MySql = "Server=placeholder.invalid;Database=nymbroker;User ID=placeholder";
    public const string Postgres = "Host=placeholder.invalid;Database=nymbroker;Username=placeholder";
    public const string Sqlite = "Data Source=:memory:";
}
