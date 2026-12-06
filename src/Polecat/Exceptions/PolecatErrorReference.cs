using JasperFx;

namespace Polecat.Exceptions;

/// <summary>
///     #1181 (jasperfx#1341, marten#6223). Where Polecat's own exceptions link to: one page per exception under
///     https://polecat.jasperfx.net/errors/, set as <see cref="Exception.HelpLink" /> and appended to the message as its
///     last line by <see cref="ExceptionHelpLink.AppendTo" />. Exceptions shared through JasperFx and JasperFx.Events
///     link to the shared pages on shared-libs.jasperfx.net instead, and Polecat doesn't duplicate those.
/// </summary>
internal static class PolecatErrorReference
{
    public const string Root = "https://polecat.jasperfx.net/errors/";

    public const string SessionTransactionUnusable = Root + "session-transaction-unusable-exception";
    public const string SnapshotWithoutStream = Root + "snapshot-without-stream-exception";
    public const string InvalidTenantForDatabase = Root + "invalid-tenant-for-database-exception";
    public const string KeyTooLong = Root + "key-too-long-exception";
    public const string NativeJsonNumber = Root + "native-json-number-exception";
    public const string StringIdOutsideCodePage = Root + "string-id-outside-code-page-exception";
    public const string TenantIdOutsideCodePage = Root + "tenant-id-outside-code-page-exception";
    public const string ColumnValueOutsideCodePage = Root + "column-value-outside-code-page-exception";
}
