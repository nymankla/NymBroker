namespace NymBroker.Tests;

internal static class TestClock
{
    /// <summary>
    /// Waits until 0.8 to 0.9 seconds past a whole second of the clock, where a time cut to whole seconds is furthest off.
    /// </summary>
    public static async Task UntilLateInTheSecondAsync(CancellationToken ct)
    {
        while (DateTime.UtcNow.Millisecond is < 800 or > 900)
            await Task.Delay(10, ct);
    }
}
