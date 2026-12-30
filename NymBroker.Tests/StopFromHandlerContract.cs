using Microsoft.Extensions.DependencyInjection;
using NymBroker.Core.Consume;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Impl;
using NymBroker.Core.Message;

namespace NymBroker.Tests;

/// <summary>
/// A consumer that awaits the broker's stop: every endpoint's listener waits for its running handler, so each used to wait
/// for the other.
/// </summary>
internal static class StopFromHandlerContract
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);

    private static readonly TimeSpan HangAfter = TimeSpan.FromSeconds(10);

    public sealed class StopCommand
    {
        public string Reason { get; set; } = "";
    }

    /// <summary>Returns when the broker has stopped; the caller checks that the message was settled.</summary>
    public static async Task AwaitedStop_ReturnsAndTheBrokerStops(IEndPoint endpoint)
    {
        var ct = TestContext.Current.CancellationToken;
        NymBrokerImpl? broker = null;
        var consumer = new StoppingConsumer(() => broker!.StopAsync(ct));
        await using var services = new ServiceCollection().AddKeyedSingleton<IMessageConsumer>("consumer", consumer).BuildServiceProvider();
        broker = TestBroker.Create(services);
        broker.HandlerStopWait = TimeSpan.FromMilliseconds(200);
        broker.AddEndpoint("queue", endpoint);
        broker.RegisterConsumer(typeof(StopCommand), "consumer");
        await broker.PostAsync("queue", new StopCommand { Reason = "done" }, ct);
        await broker.StartAsync(ct);

        await consumer.Returned.Task.WaitAsync(Timeout, ct);
        await broker.StopAsync(ct).WaitAsync(Timeout, ct);   // from outside: waits until the first stop has finished

        Assert.False(broker.Describe().Started);
    }

    private sealed class StoppingConsumer(Func<Task> stop) : IConsume<StopCommand>
    {
        public TaskCompletionSource Returned { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async Task ConsumeAsync(StopCommand message, IMessageContext context, CancellationToken ct = default)
        {
            try
            {
                await stop().WaitAsync(HangAfter, CancellationToken.None);   // bounded, so a hang fails the test and not the whole run
                Returned.TrySetResult();
            }
            catch (TimeoutException ex)
            {
                Returned.TrySetException(ex);
            }
        }
    }
}
