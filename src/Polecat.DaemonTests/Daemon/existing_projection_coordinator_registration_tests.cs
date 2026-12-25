using System.Reflection;
using JasperFx.Events.Daemon;
using Microsoft.Extensions.DependencyInjection;
using Polecat.TestUtils;
using PolecatCoordinator = Polecat.Events.Daemon.Coordination.IProjectionCoordinator;

namespace Polecat.Tests.Daemon;

/// <summary>
///     The parity check for marten#6319. Marten's <c>MartenDaemonModeIsSolo()</c> decided whether a coordinator was
///     already registered by its implementation type, so one registered through a factory (Wolverine's managed
///     distribution does that) was missed and shadowed by the Explicit coordinator. Polecat has no such helper; the
///     registrations that could do the same are <c>AddAsyncDaemon</c> and <c>AddProjectionCoordinator</c>, which ask
///     only whether the service type is registered at all. A coordinator registered through a factory has to survive
///     both, for every mode.
/// </summary>
public class existing_projection_coordinator_registration_tests
{
    public class StubCoordinator : DispatchProxy
    {
        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
            => throw new NotSupportedException("A stand-in for a coordinator registered by another library");
    }

    private static readonly PolecatCoordinator Registered = DispatchProxy.Create<PolecatCoordinator, StubCoordinator>();

    private static ServiceProvider Build(Action<PolecatConfigurationExpression> configure)
    {
        var services = Register(configure);

        // Nothing was added beside the factories: a second registration would win GetService
        services.Count(x => x.ServiceType == typeof(PolecatCoordinator)).ShouldBe(1);
        services.Count(x => x.ServiceType == typeof(IProjectionCoordinator)).ShouldBe(1);

        return services.BuildServiceProvider();
    }

    private static ServiceCollection Register(Action<PolecatConfigurationExpression> configure)
    {
        var services = new ServiceCollection();

        // Factories, so there is no implementation type for a check to find
        services.AddSingleton<PolecatCoordinator>(_ => Registered);
        services.AddSingleton<IProjectionCoordinator>(sp => sp.GetRequiredService<PolecatCoordinator>());

        configure(services.AddPolecat(opts =>
        {
            opts.ConnectionString = ConnectionSource.ConnectionString;
            opts.DatabaseSchemaName = "coord_reg";
        }));

        return services;
    }

    [Theory]
    [InlineData(DaemonMode.Solo)]
    [InlineData(DaemonMode.HotCold)]
    public void add_async_daemon_leaves_a_factory_registered_coordinator_alone(DaemonMode mode)
    {
        using var provider = Build(polecat => polecat.AddAsyncDaemon(mode));

        provider.GetRequiredService<PolecatCoordinator>().ShouldBeSameAs(Registered);
        provider.GetRequiredService<IProjectionCoordinator>().ShouldBeSameAs(Registered);
    }

    [Theory]
    [InlineData(DaemonMode.Solo)]
    [InlineData(DaemonMode.HotCold)]
    public void add_projection_coordinator_leaves_a_factory_registered_coordinator_alone(DaemonMode mode)
    {
        using var provider = Build(polecat => polecat.AddProjectionCoordinator(mode));

        provider.GetRequiredService<PolecatCoordinator>().ShouldBeSameAs(Registered);
        provider.GetRequiredService<IProjectionCoordinator>().ShouldBeSameAs(Registered);
    }
}
