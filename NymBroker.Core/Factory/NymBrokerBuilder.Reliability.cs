using System.Diagnostics.CodeAnalysis;
using NymBroker.Core.Filter;
using NymBroker.Core.Idempotency;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace NymBroker.Core.Factory;

public sealed partial class NymBrokerBuilder
{
    /// <summary>Forward failed and expired messages to this endpoint.</summary>
    public NymBrokerBuilder WithDeadLetterEndpoint(string endpointName)
    {
        _registrations.DeadLetterEndpoint = endpointName;
        return this;
    }

    /// <summary>
    /// Limits what the broker sends to <paramref name="endpointName"/>: posts, routes, topics, wire taps, dead letters,
    /// deferred and outbox sends. A send over the limit waits (backpressure) instead of failing: <c>PostAsync</c> returns
    /// later, and a route or topic forward holds its source message. Per process. Throws for an endpoint limited already;
    /// <see cref="Build"/> throws for an endpoint that is not registered.
    /// </summary>
    public NymBrokerBuilder LimitSendsTo(string endpointName, Action<Resilience.SendLimitOptions> configure)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        ArgumentNullException.ThrowIfNull(configure);
        var options = new Resilience.SendLimitOptions();
        configure(options);
        options.Validate();
        if (!_registrations.SendLimits.TryAdd(endpointName, new SendLimits(options.RateLimit, options.ConcurrencyLimit)))
            throw new InvalidOperationException($"Sends to endpoint '{endpointName}' are limited already; call LimitSendsTo once per endpoint.");
        return this;
    }

    /// <summary>
    /// Copy every incoming raw message to this endpoint before processing. Copies to several taps are sent at the same
    /// time; the message is processed once they have all been sent. A failing tap is logged and does not affect processing.
    /// </summary>
    public NymBrokerBuilder AddWireTap(string endpointName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        _registrations.WireTaps.Add((endpointName, null));
        return this;
    }

    /// <summary>
    /// Copy every incoming raw message to this endpoint, configured by <paramref name="configure"/>; for example
    /// <c>o =&gt; o.SendInBackground = true</c> so a slow tap never holds up processing (<see cref="WireTapOptions"/>).
    /// </summary>
    public NymBrokerBuilder AddWireTap(string endpointName, Action<WireTapOptions> configure)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        ArgumentNullException.ThrowIfNull(configure);
        var options = new WireTapOptions();
        configure(options);
        options.Validate();
        _registrations.WireTaps.Add((endpointName, options));
        return this;
    }

    /// <summary>Discard (and dead-letter if configured) messages older than maxAge.</summary>
    public NymBrokerBuilder DiscardMessagesOlderThan(TimeSpan maxAge)
    {
        _registrations.MaxMessageAge = maxAge;
        return this;
    }

    /// <summary>
    /// The largest split message this broker reassembles, measured after decompression (default 64 MiB). A larger one
    /// is dead-lettered with <see cref="Endpoint.DeadLetterReasons.MessageTooLarge"/>. The built-in compressors stop
    /// decompressing at the limit, so a small crafted message cannot expand until the process runs out of memory. Raise
    /// it only if your senders split messages larger than that.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxBytes"/> is 0 or negative.</exception>
    public NymBrokerBuilder LimitSplitMessageSize(int maxBytes)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBytes);
        _registrations.MaxSplitMessageBytes = maxBytes;
        return this;
    }

    /// <summary>Log every incoming message at Debug level before routing and consumer dispatch.</summary>
    public NymBrokerBuilder AddMessageLoggingFilter()
    {
        _services.AddSingleton<LoggingFilter>();
        _registrations.FilterTypes.Add(typeof(LoggingFilter));
        return this;
    }

    /// <summary>
    /// Register an idempotent receiver with the in-memory store: duplicate message IDs within the TTL window are
    /// dropped (per process). For a durable store shared by several instances use a database store package
    /// (e.g. <c>AddSqlServerIdempotency</c>) or <see cref="AddIdempotentReceiver(IIdempotencyStore)"/>.
    /// </summary>
    public NymBrokerBuilder AddIdempotentReceiver(TimeSpan? ttl = null)
        => AddIdempotentReceiver(new InMemoryIdempotencyStore(ttl ?? TimeSpan.FromHours(24)));

    /// <summary>Register an idempotent receiver backed by <paramref name="store"/>.</summary>
    public NymBrokerBuilder AddIdempotentReceiver(IIdempotencyStore store)
    {
        ArgumentNullException.ThrowIfNull(store);
        return AddIdempotentReceiver(_ => store);
    }

    /// <summary>Register an idempotent receiver backed by a store resolved from DI (e.g. registered by an extension package).</summary>
    public NymBrokerBuilder AddIdempotentReceiver<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TStore>() where TStore : class, IIdempotencyStore
    {
        _services.TryAddSingleton<TStore>();
        return AddIdempotentReceiver(sp => sp.GetRequiredService<TStore>());
    }

    /// <summary>Register an idempotent receiver backed by the store <paramref name="factory"/> creates. One store per broker; the last registration wins.</summary>
    public NymBrokerBuilder AddIdempotentReceiver(Func<IServiceProvider, IIdempotencyStore> factory)
    {
        ArgumentNullException.ThrowIfNull(factory);
        _services.RemoveAll<IIdempotencyStore>();
        _services.AddSingleton(factory);
        _registrations.IdempotentReceiver = true;
        return this;
    }

    /// <summary>
    /// Register an idempotent receiver backed by a database store that needs periodic cleanup (what the
    /// <c>NymBroker.Idempotency.*</c> packages call). <paramref name="factory"/> creates the store once (singleton); when
    /// <paramref name="cleanupInterval"/> is positive a hosted service calls
    /// <see cref="IExpiringIdempotencyStore.DeleteExpiredAsync"/> on that interval, logging failures and retrying at the
    /// next one. One store per broker; the last registration wins.
    /// </summary>
    /// <param name="tableName">Where the entries live, for log messages.</param>
    public NymBrokerBuilder AddIdempotencyStore<TStore>(Func<IServiceProvider, TStore> factory, TimeSpan cleanupInterval, string tableName)
        where TStore : class, IExpiringIdempotencyStore
    {
        ArgumentNullException.ThrowIfNull(factory);

        _services.RemoveAll<TStore>();
        _services.AddSingleton(factory);
        AddIdempotentReceiver(sp => sp.GetRequiredService<TStore>());

        // Replace an earlier registration of the same store type, including its cleanup service.
        _services.RemoveAll<IdempotencyCleanupOptions<TStore>>();
        for (var i = _services.Count - 1; i >= 0; i--)
        {
            if (_services[i].ServiceType == typeof(IHostedService) && _services[i].ImplementationType == typeof(IdempotencyCleanupService<TStore>))
                _services.RemoveAt(i);
        }

        if (cleanupInterval > TimeSpan.Zero)
        {
            _services.AddSingleton(new IdempotencyCleanupOptions<TStore>(cleanupInterval, tableName));
            _services.AddSingleton<IHostedService, IdempotencyCleanupService<TStore>>();
        }
        return this;
    }
}
