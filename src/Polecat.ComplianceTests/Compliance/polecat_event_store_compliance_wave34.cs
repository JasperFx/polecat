using JasperFx.Events.ComplianceTests;

namespace Polecat.Tests.Compliance;

/*
 * Wave 34 -- DCB stream-identity tags and single-tag projections (JasperFx.Events.ComplianceTests 3.25.0,
 * jasperfx#1419 / #1420), parity with Marten 10.2.0.
 */

/// <summary>
///     jasperfx#1419. <c>RegisterTagType&lt;T&gt;().AsStreamIdentity()</c>: a DCB boundary appends an event to the stream its
///     stream-identity tag keys. Polecat's boundary is the shared <c>EventBoundary&lt;T&gt;</c>, and the store validates
///     the declarations through <c>ProjectionGraph.AssertValidity</c>, so both come with the JasperFx bump.
/// </summary>
public class dcb_stream_identity_tag_compliance
    : DcbStreamIdentityTagCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;

/// <summary>
///     jasperfx#1420. Polecat's <c>SingleTagProjection</c> in both identity forms, <c>[AggregateByTag]</c> documents and
///     <c>Advanced.RebuildSingleTagAsync&lt;T&gt;</c>. The identity-less facts skip: every Polecat document needs an
///     identity member.
/// </summary>
public class single_tag_projection_compliance
    : SingleTagProjectionCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;
