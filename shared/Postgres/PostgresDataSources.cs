using System.Security.Cryptography;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Npgsql;

namespace NymBroker.Shared;

/// <summary>
/// One <see cref="NpgsqlDataSource"/> per connection string, shared by every PostgreSQL endpoint and store the builder
/// registers (#138). Npgsql pools connections per data source, so a data source per endpoint and store opened a pool of
/// up to <c>Maximum Pool Size</c> (100) connections each. The data source is a keyed singleton of Npgsql's own type, so
/// all four PostgreSQL packages find the same one; the container owns it and disposes it.
/// </summary>
internal static class PostgresDataSources
{
    /// <summary>
    /// Registers the shared data source for <paramref name="connectionString"/> (once) and returns how to resolve it.
    /// The key is a hash of the normalized connection string, so the password does not appear in it.
    /// </summary>
    public static Func<IServiceProvider, NpgsqlDataSource> Shared(IServiceCollection services, string connectionString)
    {
        var key = Key(connectionString);
        services.TryAddKeyedSingleton(key, (_, _) => Create(connectionString));
        return sp => sp.GetRequiredKeyedService<NpgsqlDataSource>(key);
    }

    /// <summary>
    /// A data source with automatic statement preparation: the endpoints and stores run the same few statements again
    /// and again, and a prepared statement skips parsing and planning. A value the connection string sets itself is
    /// kept (#196): <c>Max Auto Prepare=0</c> turns preparation off, which PgBouncer in transaction mode needs.
    /// </summary>
    public static NpgsqlDataSource Create(string connectionString)
    {
        var builder = new NpgsqlConnectionStringBuilder(connectionString);
        var set = KeywordsIn(connectionString);
        if (!set.Contains("maxautoprepare")) builder.MaxAutoPrepare = 32;
        if (!set.Contains("autoprepareminusages")) builder.AutoPrepareMinUsages = 2;
        return new NpgsqlDataSourceBuilder(builder.ConnectionString).Build();
    }

    /// <summary>
    /// The keywords the connection string sets, lower case and without spaces, so <c>Max Auto Prepare</c> and
    /// <c>MaxAutoPrepare</c> are one. <see cref="NpgsqlConnectionStringBuilder"/> can't tell: it reports a property's
    /// default value as if it had been set.
    /// </summary>
    private static HashSet<string> KeywordsIn(string connectionString)
    {
        var parsed = new System.Data.Common.DbConnectionStringBuilder { ConnectionString = connectionString };
        var keywords = new HashSet<string>(StringComparer.Ordinal);
        foreach (string keyword in parsed.Keys)
            keywords.Add(keyword.Replace(" ", "", StringComparison.Ordinal).ToLowerInvariant());
        return keywords;
    }

    internal static string Key(string connectionString)
    {
        var normalized = new NpgsqlConnectionStringBuilder(connectionString).ConnectionString;
        return "NymBroker.Npgsql:" + Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(normalized)));
    }
}
