using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint;

namespace NymBroker.Core.Impl;

/// <summary>Starts and stops the endpoints' listeners.</summary>
/// <param name="logger">The broker's logger: the log category stays the broker's, because applications filter on it.</param>
internal sealed class EndpointListeners(EndpointRegistry endpoints, ILogger logger)
{
    /// <summary>The broker starts a listener on the endpoint.</summary>
    public static bool IsListenedOn(IEndPoint endpoint) => endpoint is IEndPointEventDriven && endpoint.Mode != EndpointMode.WriteOnly;

    /// <summary>Starts a listener on every event-driven endpoint that isn't write-only.</summary>
    /// <param name="process">Processes a received message; its second argument is the endpoint's name.</param>
    /// <param name="listening">Receives each endpoint once it listens, for the rollback of a failed start.</param>
    public async Task StartAsync(Func<byte[], string, CancellationToken, Task<ProcessResult>> process, List<(string Name, IEndPointEventDriven Endpoint)> listening, CancellationToken ct)
    {
        foreach (var (name, endpoint) in endpoints)
        {
            if (endpoint is IEndPointEventDriven ed && endpoint.Mode != EndpointMode.WriteOnly)
            {
                await ed.StartListeningAsync(
                    (raw, token) => process(raw, name, token),
                    ct);
                listening.Add((name, ed));
                logger.LogInformation("Started listening on endpoint '{Name}'", name);
            }
            else if (endpoint.Mode == EndpointMode.WriteOnly)
            {
                logger.LogInformation("Endpoint '{Name}' is write-only — listener not started", name);
            }
        }
    }

    /// <summary>Stops the listeners a failed start had started. Never throws: each failure is logged.</summary>
    public async Task RollBackAsync(List<(string Name, IEndPointEventDriven Endpoint)> listening)
    {
        foreach (var (name, endpoint) in listening)
        {
            try
            {
                await endpoint.StopListeningAsync();
                logger.LogInformation("Stopped listening on endpoint '{Name}' after the failed start", name);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Endpoint '{Name}' failed to stop listening after the failed start", name);
            }
        }
    }

    /// <summary>Stops every listener, also after one fails; returns the failures (logged), or null.</summary>
    public async Task<List<Exception>?> StopAsync()
    {
        List<Exception>? failures = null;
        foreach (var (name, endpoint) in endpoints)
        {
            if (endpoint is not IEndPointEventDriven eventDriven)
                continue;

            try
            {
                await eventDriven.StopListeningAsync();
                logger.LogInformation("Stopped listening on endpoint '{Name}'", name);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Endpoint '{Name}' failed to stop listening; stopping the other endpoints", name);
                (failures ??= []).Add(ex);
            }
        }
        return failures;
    }
}
