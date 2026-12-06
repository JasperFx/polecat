using JasperFx.Events.ComplianceTests;

namespace Polecat.Tests.Compliance;

/*
 * Wave 32 -- DCB parity with Marten (JasperFx.Events.ComplianceTests 3.21.0, jasperfx#1342 / #1343; polecat#1179).
 * Tag rules and [DcbTag] members live on JasperFx.Events' EventRegistry, and EventRegistry.ApplyEventTags, which
 * EventGraph.BuildEvent calls on both of its branches, is the one place every tag source is applied.
 */

/// <summary>
///     jasperfx#1343. <c>opts.Events.TagWith&lt;TEvent&gt;()</c> and <c>TagEventsBy()</c>, the shared rules, applied
///     wherever an event is built.
/// </summary>
public class dcb_tag_rule_compliance
    : DcbTagRuleCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;

/// <summary>
///     jasperfx#1342. <c>[DcbTag]</c> members on event types, and the refusal of a tag of an unregistered type,
///     explicit or not (marten#6226).
/// </summary>
public class dcb_tag_attribute_compliance
    : DcbTagAttributeCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;

/// <summary>
///     <c>IdentityFromTag&lt;TTag&gt;()</c> multi-stream grouping inline, async and on a rebuild, and the startup
///     refusal of an unregistered tag type (marten#6226).
/// </summary>
public class dcb_identity_from_tag_compliance
    : DcbIdentityFromTagCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;
