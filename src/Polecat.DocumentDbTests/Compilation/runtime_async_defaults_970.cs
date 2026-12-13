using System.Reflection;
using System.Runtime.CompilerServices;

namespace Polecat.Tests.Compilation;

/// <summary>
///     #970: Polecat's own net11.0 assemblies are compiled with runtime-async unless a build opts out with
///     -p:PolecatRuntimeAsync=false; when on, it also defines POLECAT_RUNTIME_ASYNC. It was off for the 6.0 release
///     because crossgen2 (ReadyToRun) crashed on some runtime-async code (dotnet/runtime#137734, jasperfx#1338), and came
///     back on in 6.1 once a ReadyToRun publish of Polecat passed (#1189, src/Polecat.ReadyToRunSmoke). net10.0 cannot
///     load runtime-async code, so it stays off there.
///     Polecat has no runtime code generation, so there is no GenerationRules switch to pin. Modelled on Marten's
///     CoreTests.runtime_async_defaults_5886 and Wolverine's CoreTests.Compilation.runtime_async_defaults_5150.
/// </summary>
public class runtime_async_defaults_970
{
    // MethodImplAttributes.Async, the flag the compiler sets on a runtime-async method
    private const MethodImplAttributes AsyncFlag = (MethodImplAttributes)0x2000;

    [Fact]
    public void the_polecat_assembly_is_compiled_with_runtime_async_on_net11_unless_opted_out()
    {
        var types = typeof(DocumentStore).Assembly.GetTypes();

        var runtimeAsyncMethods = types
            .SelectMany(t => t.GetMethods(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance |
                                          BindingFlags.Static | BindingFlags.DeclaredOnly))
            .Count(m => (m.MethodImplementationFlags & AsyncFlag) != 0);

        var stateMachines = types
            .Where(t => typeof(IAsyncStateMachine).IsAssignableFrom(t) &&
                        t.IsDefined(typeof(CompilerGeneratedAttribute)))
            .ToArray();

#if NET11_0_OR_GREATER && POLECAT_RUNTIME_ASYNC
        runtimeAsyncMethods.ShouldBeGreaterThan(0);

        // Async iterators are not converted by runtime-async, so they keep their state machines. Every one left
        // must be an iterator's: an ordinary async method's state machine means the feature did not apply to it.
        stateMachines
            .Where(t => !t.GetInterfaces().Any(i =>
                i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IAsyncEnumerable<>)))
            .Select(t => t.FullName)
            .ShouldBeEmpty();
#else
        runtimeAsyncMethods.ShouldBe(0);
        stateMachines.Length.ShouldBeGreaterThan(100);
#endif
    }
}
