namespace NymBroker.PayloadProtectionSample;

/// <summary>Prints each expectation as ok or FAIL and turns the result into the process exit code.</summary>
internal sealed class Checklist
{
    private int _failures;

    public static void Section(string title)
    {
        Console.WriteLine();
        Console.WriteLine(title);
    }

    public void Check(bool condition, string expectation)
    {
        Console.WriteLine($"  {(condition ? "ok  " : "FAIL")} {expectation}");
        if (!condition) _failures++;
    }

    /// <summary>Prints the summary and returns 0 when every check passed, 1 otherwise.</summary>
    public int Finish()
    {
        Console.WriteLine();
        Console.WriteLine(_failures == 0 ? "All checks passed." : $"{_failures} check(s) failed.");
        return _failures == 0 ? 0 : 1;
    }
}
