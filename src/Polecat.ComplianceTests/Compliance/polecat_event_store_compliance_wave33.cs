using JasperFx.Events.ComplianceTests;

namespace Polecat.Tests.Compliance;

/*
 * Wave 33 -- the shared projection-lag health check (JasperFx.Events.ComplianceTests 3.22.0, jasperfx#1359 / #1360;
 * polecat#1196).
 */

/// <summary>
///     jasperfx#1359. <c>AddPolecatAsyncDaemonHealthCheck</c> registers JasperFx's <c>ProjectionLagHealthCheck</c>:
///     healthy while caught up, unhealthy at the lag, the <c>maxSameLagTime</c> clock, and one tracker per
///     registration. Polecat's own overloads, names and tags stay in Polecat.AspNetCore.Testing.
/// </summary>
public class projection_lag_health_check_compliance
    : ProjectionLagHealthCheckCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;
