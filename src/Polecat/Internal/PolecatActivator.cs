using JasperFx;
using JasperFx.Resources;
using Microsoft.Extensions.Logging;
using Polecat.Storage;

namespace Polecat.Internal;

/// <summary>
///     Always-on hosted service (registered unconditionally by <c>AddPolecat</c>, #219) that surfaces the
///     #345 application-assembly-reuse warning, applies database schema changes when
///     <c>ApplyAllDatabaseChangesOnStartup()</c> opted in, and runs InitialData seeders on startup.
/// </summary>
/// <remarks>
///     <para>
///         #1180 (marten#6196): JasperFx's <see cref="StoreActivator{TStore,TDatabase}" />, as Marten's and Fisher's
///         activators are. It rules on a failed migration with <see cref="StoreOptions.ResourceMigrationFailureMode" />,
///         which defaults from <c>JasperFxOptions.ActiveProfile</c>: under <c>FailFast</c> startup aborts, and under
///         <c>ContinueOnFailures</c> the failure is logged, startup continues and the seeders are skipped, because the
///         schema they would write to may not be the configured one yet. The hand-written activator this replaces
///         ran the seeders whatever happened to the migration, and nothing fed it the profile's failure mode.
///     </para>
///     <para>
///         Every <see cref="PolecatDatabase" /> stays on Weasel's <c>FailFast</c>, so a lost migration lock reaches
///         this class as an exception rather than as an apply that returned as if nothing needed doing.
///     </para>
/// </remarks>
internal class PolecatActivator : StoreActivator<IDocumentStore, PolecatDatabase>
{
    public PolecatActivator(IDocumentStore store, ILogger<PolecatActivator>? logger = null) : base(store, logger)
    {
    }

    protected override bool ShouldApplyChangesOnStartup => Store.Options.ShouldApplyChangesOnStartup;

    protected override ResourceMigrationFailureMode FailureMode => Store.Options.ResourceMigrationFailureMode;

    // Seeders always run (#219) once the schema step, if any, has settled
    protected override IEnumerable<JasperFx.IInitialData<IDocumentStore>> InitialData => Store.Options.InitialData;

    // #345: JasperFx's GH-3521 application-assembly-reuse warning (jasperfx#543), logged once, first, so it is heard
    // even if the migration then throws. JasperFx only detects the condition; consumers surface it.
    protected override string? ApplicationAssemblyReuseWarning => Store.Options.ApplicationAssemblyReuseWarning;

    /// <summary>
    ///     #514: EVERY tenant database, not just the one behind <c>StoreOptions.ConnectionString</c>. Resolved
    ///     asynchronously so a dynamic tenancy (<c>MasterTableTenancy</c>) reads its control table here.
    /// </summary>
    protected override async ValueTask<IReadOnlyList<PolecatDatabase>> BuildDatabasesAsync(CancellationToken token)
    {
        if (Store.Options.Tenancy is { } tenancy)
        {
            return await tenancy.BuildDatabasesAsync(token).ConfigureAwait(false);
        }

        return [((DocumentStore)Store).Database];
    }

    protected override Task ApplyChangesAsync(PolecatDatabase database, CancellationToken token)
        => database.ApplyAllConfiguredChangesToDatabaseAsync(Store.Options.BuildMigrationLock(), ct: token);

    /// <summary>
    ///     #386: roll every configured rolling-window RANGE partition forward and retire the aged ones. The migration
    ///     already provisions the leading edge, but migration never removes data, so the retention half is driven
    ///     here. Only over the databases that migrated: one that failed under <c>ContinueOnFailures</c>, a lost lock
    ///     included, is another node's to finish, and retiring a partition is emphatically a schema change.
    /// </summary>
    protected override async Task AfterApplyingChangesAsync(IReadOnlyList<PolecatDatabase> migrated,
        CancellationToken token)
    {
        if (migrated.Count == 0) return;

        await RollingPartitions.ApplyAsync(migrated, Logger, rollForward: true, dropAged: true, token)
            .ConfigureAwait(false);
    }

    protected override string DescribeDatabase(PolecatDatabase database) => database.Identifier;
}
