namespace Polecat.Tests.Compliance;

/// <summary>
///     #1250: shared compliance facts that fail on Polecat today because of a known Polecat bug. The suites gate these
///     facts with a flag that also covers facts Polecat passes, so switching the flag off would hide those too. Instead
///     the enrolment names the failing facts and skips just those, after the suite is initialized so its disposal
///     stays symmetric. Remove an entry when its issue is fixed. The same shape as Marten's
///     <c>MartenComplianceKnownGaps</c>.
/// </summary>
public static class PolecatComplianceKnownGaps
{
    /// <summary>
    ///     Skips the running fact if its method name is a key of <paramref name="gaps" />; the value names the bug.
    /// </summary>
    public static void SkipIfKnownGap(IReadOnlyDictionary<string, string> gaps)
    {
        var method = TestContext.Current.TestMethod?.MethodName;
        if (method != null && gaps.TryGetValue(method, out var bug))
        {
            Assert.Skip($"Known Polecat gap, {bug}: skipped until it is fixed.");
        }
    }
}
