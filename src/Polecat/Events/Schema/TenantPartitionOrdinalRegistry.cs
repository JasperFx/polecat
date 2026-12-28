using System.Collections.Concurrent;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Polecat.Internal;
using Polecat.Storage;
using Weasel.SqlServer.Tables.Partitioning;

namespace Polecat.Events.Schema;

/// <summary>
///     Resolves (and lazily provisions) each tenant's compact partition ordinal against the store's
///     shared <see cref="ManagedTenantPartitions" /> strategy (#335). This is the single tenant →
///     ordinal cache shared by every managed-tenant-partitioned table in the store: <c>pc_events</c>
///     and <c>pc_streams</c> under <see cref="EventGraph.UseTenantPartitionedEvents" />, and the
///     tenant-partitioned document tables under
///     <see cref="StorePolicies.PartitionMultiTenantedDocumentsUsingPolecatManagement" />.
///     <para>
///     <see cref="ResolveAsync" /> is idempotent — a known tenant returns its cached ordinal with no
///     database traffic; an unknown tenant is registered in <c>pc_tenant_partitions</c> and every
///     table wired to the strategy is SPLIT for the new ordinal (all via Weasel's
///     <see cref="ManagedTenantPartitions.AddPartitionsToAllTables(ILogger,Weasel.Core.Migrations.IDatabase{Microsoft.Data.SqlClient.SqlConnection},IEnumerable{string},CancellationToken)" />).
///     <see cref="TryGetOrdinal" /> is the synchronous read used by SQL-building closures that run
///     strictly after a resolve (the append planner, flush-time binders).
///     </para>
///     <para>
///     #892: having an ordinal and having a partition are two different things. Weasel registers the
///     ordinal and then isolates each table's SPLIT, so a SPLIT that loses to another session's lock
///     still returns the ordinal, and the write goes ahead into the neighbouring partition. That is the
///     chosen outcome, because a busy <c>pc_streams</c> should not become a failed write, so the tenant
///     keeps its ordinal here and is also recorded as unsplit until a later resolve gets the SPLIT
///     through. SQL Server moves the misplaced rows when that happens.
///     </para>
///     <para>
///     #906 and #883: everything that allocates an ordinal or SPLITs goes through
///     <see cref="ProvisionAsync" />, which is where the migration lock is taken and where a map that has
///     gone stale is reloaded.
///     </para>
/// </summary>
internal sealed class TenantPartitionOrdinalRegistry
{
    /// <summary>
    ///     SQL Server's number for a duplicate key on a unique index, as opposed to a constraint.
    /// </summary>
    private const int DuplicateKeyOnUniqueIndex = 2601;

    /// <summary>
    ///     Every failed attempt means another tenant got the ordinal, so this is only reached by that many
    ///     tenants arriving at once outside the migration lock. See <see cref="ProvisionAsync" />.
    /// </summary>
    private const int MaxOrdinalAttempts = 8;

    private readonly ManagedTenantPartitions _partitions;
    private readonly PolecatDatabase _database;
    private readonly StoreOptions _options;
    private readonly ILogger _logger;

    private readonly ConcurrentDictionary<string, int> _cache = new(StringComparer.Ordinal);

    // #892: tenants whose SPLIT failed on at least one table, and the Environment.TickCount64 from which
    // the next attempt may start. Claiming a retry is what moves the value on, so a save with five streams
    // for the tenant, or fifty saves at once, make one attempt between them.
    private readonly ConcurrentDictionary<string, long> _unsplit = new(StringComparer.Ordinal);

    private PolecatDatabase? _splitRetryDatabase;

    // #1297: one provisioner at a time in this process, waited for before any connection is opened.
    private readonly SemaphoreSlim _provisioning = new(1, 1);

    public TenantPartitionOrdinalRegistry(ManagedTenantPartitions partitions, PolecatDatabase database,
        StoreOptions options, ILogger logger)
    {
        _partitions = partitions;
        _database = database;
        _options = options;
        _logger = logger;
    }

    internal ILogger Logger => _logger;

    /// <summary>
    ///     How long a retried SPLIT may run, in seconds. It is short because of who else pays: while a SPLIT
    ///     waits for its schema-modification lock, later readers and writers of the table queue behind it,
    ///     so every tenant waits out this attempt and not only the one that made it. It covers moving the
    ///     rows as well as waiting for the lock, since a command timeout can't tell the two apart. Unlike
    ///     <see cref="FirstSplitTimeoutSeconds" /> it is the whole retry's connection limit, registry
    ///     statements included, because a retry that can't finish quickly is better given up and tried
    ///     again later. See <see cref="PolecatDatabase.WithCommandTimeout" />.
    /// </summary>
    internal int SplitRetryTimeoutSeconds { get; set; } = 3;

    /// <summary>
    ///     The same limit for a tenant's first SPLIT, per table. It is longer than a retry's because the
    ///     tenant's partition is empty at this point and nothing has been written yet, so this is the
    ///     attempt worth some patience, but it has the same queue behind it. It is safe to lose, because a
    ///     SPLIT that gives up leaves the tenant with an ordinal and a retry owed. It applies to the SPLIT
    ///     alone: the registry write before it keeps the connection's limit (#1058, weasel#877).
    /// </summary>
    internal int FirstSplitTimeoutSeconds { get; set; } = 5;

    /// <summary>
    ///     The least time between two attempts at one tenant's SPLIT in this process. With
    ///     <see cref="SplitRetryTimeoutSeconds" />, this caps the share of the time a tenant that keeps
    ///     failing can hold everyone else up.
    /// </summary>
    internal TimeSpan SplitRetryInterval { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    ///     The tenant's partition ordinal, provisioning the registry row + physical partitions on
    ///     first use (idempotent — an already-registered tenant just hydrates the cache).
    /// </summary>
    /// <param name="tenantId">The tenant.</param>
    /// <param name="insideTransaction">
    ///     Whether the caller has a transaction open, on the model of the same parameter on
    ///     <see cref="DocumentTableEnsurer" />. Required rather than defaulted, so that the compiler
    ///     classifies every call site. A caller inside one never waits for the migration lock (#868), and a
    ///     tenant whose SPLIT failed doesn't try again now, because a SPLIT cannot run behind a lock the
    ///     caller holds on the table (#864, #892). A tenant with no ordinal yet is provisioned regardless,
    ///     which the write can't happen without.
    /// </param>
    /// <param name="token">The token.</param>
    public async ValueTask<int> ResolveAsync(string tenantId, bool insideTransaction, CancellationToken token)
    {
        if (_cache.TryGetValue(tenantId, out var cached))
        {
            if (!insideTransaction && tryClaimSplitRetry(tenantId))
            {
                await retrySplitAsync(tenantId, cached, token).ConfigureAwait(false);
            }

            return cached;
        }

        var serialized = await enterProvisioningAsync(insideTransaction, token).ConfigureAwait(false);
        try
        {
            // Another save may have provisioned this tenant while this one waited its turn.
            if (_cache.TryGetValue(tenantId, out var raced)) return raced;

            var result = await provisionAsync(() => firstRegistrationAsync(tenantId, token), insideTransaction, token)
                .ConfigureAwait(false);

            var ordinal = result.Ordinals[tenantId];
            recordSplitOutcome(tenantId, ordinal, result.Tables);

            return _cache.GetOrAdd(tenantId, ordinal);
        }
        finally
        {
            if (serialized) _provisioning.Release();
        }
    }

    /// <summary>
    ///     Take this process's turn at provisioning, which is waited for without a connection (#1297).
    /// </summary>
    /// <remarks>
    ///     A caller inside a transaction doesn't wait for it, for the same reason it doesn't wait for the
    ///     migration lock (#868): the provisioner ahead of it may be SPLITting a table that caller's
    ///     transaction holds locks on. It goes ahead the way it did before, on connections of its own, and
    ///     it was already holding one. The result says whether there is a turn to give back.
    /// </remarks>
    private async ValueTask<bool> enterProvisioningAsync(bool insideTransaction, CancellationToken token)
    {
        if (insideTransaction) return _provisioning.Wait(0, CancellationToken.None);

        await _provisioning.WaitAsync(token).ConfigureAwait(false);
        return true;
    }

    /// <summary>
    ///     A tenant's registration and first SPLIT, with the SPLIT on a shorter limit than the connection's.
    /// </summary>
    /// <remarks>
    ///     #1058: Weasel does both on one connection, and a write can't go ahead without the registry row,
    ///     so only the SPLIT gets <see cref="FirstSplitTimeoutSeconds" /> and the registry keeps the
    ///     connection's limit. Before weasel#877 the short limit covered the registry as well, and a slow
    ///     registry sent the whole call round again on the connection's limit, SPLIT included, which put
    ///     every tenant back in the 30 second queue that #916 took them out of.
    /// </remarks>
    private Task<TenantPartitionAddResult> firstRegistrationAsync(string tenantId, CancellationToken token)
    {
        return _partitions.AddPartitionsToAllTables(_logger, _database, new[] { tenantId },
            _database.CommandTimeoutNoLongerThan(FirstSplitTimeoutSeconds), token);
    }

    /// <summary>
    ///     Run something that registers tenants against <see cref="ManagedTenantPartitions" /> under the
    ///     rules for doing that.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///     #883: Weasel takes no lock here, so a SPLIT could meet a migration or the daemon's ensure, and
    ///     two replicas could register and SPLIT at once. The lock is held on a connection of its own while
    ///     Weasel works on another. A caller inside a transaction never waits for it, for the reason on
    ///     <see cref="SchemaMigrationLock.HoldForFirstUseAsync" />.
    ///     </para>
    ///     <para>
    ///     Unlike an ensure, this goes ahead without the lock when it can't be had. The caller can't skip it,
    ///     since the write needs the ordinal, and #892 settled that a busy schema doesn't fail a write. That
    ///     is safe here in a way it isn't for an ensure: the SPLIT fails per table and is retried, and a
    ///     lost race for an ordinal is the retry below.
    ///     </para>
    ///     <para>
    ///     #906: Weasel allocates the next ordinal from the map it cached when it first loaded, and nothing
    ///     reloads it, so once another process has registered a tenant the unique index refuses that number
    ///     on every attempt. The lock alone doesn't help, because the stale value is in the map. Reloading on
    ///     that one error, rather than ahead of every new tenant, is what Weasel's own comment on the MERGE
    ///     asks of a caller. The reload publishes what it read over whatever is in the map, so this relies on
    ///     the lock to keep one reload from overtaking another caller's registration. An attempt that goes
    ///     ahead without the lock could lose a concurrent tenant's SPLIT that way, and the next tenant's SPLIT
    ///     fills it in.
    ///     </para>
    ///     <para>
    ///     #1297: the lock is waited for on a connection, and the work is done on another, so in one process
    ///     the provisioners take turns before either is opened. Otherwise every provisioner waiting for the
    ///     lock holds a connection, and once they fill the pool the one holding the lock can't get the
    ///     connection it needs to finish, and everyone times out waiting for the pool.
    ///     </para>
    /// </remarks>
    internal async Task<TenantPartitionAddResult> ProvisionAsync(Func<Task<TenantPartitionAddResult>> register,
        bool insideTransaction, CancellationToken token)
    {
        var serialized = await enterProvisioningAsync(insideTransaction, token).ConfigureAwait(false);
        try
        {
            return await provisionAsync(register, insideTransaction, token).ConfigureAwait(false);
        }
        finally
        {
            if (serialized) _provisioning.Release();
        }
    }

    private async Task<TenantPartitionAddResult> provisionAsync(Func<Task<TenantPartitionAddResult>> register,
        bool insideTransaction, CancellationToken token)
    {
        await using var conn = _database.CreateConnection();
        await conn.OpenAsync(token).ConfigureAwait(false);

        await using var migrationLock = (await SchemaMigrationLock
            .TryHoldForProvisioningAsync(_options, conn, insideTransaction, token).ConfigureAwait(false));

        for (var attempt = 1;; attempt++)
        {
            try
            {
                return await register().ConfigureAwait(false);
            }
            catch (SqlException e) when (attempt < MaxOrdinalAttempts && isOrdinalCollision(e))
            {
                _partitions.ForceReload();
            }
        }
    }

    private bool isOrdinalCollision(SqlException e)
        => e.Number == DuplicateKeyOnUniqueIndex
           && e.Message.Contains($"uniq_{_partitions.RegistryTableIdentifier.Name}_ordinal", StringComparison.Ordinal);

    private bool tryClaimSplitRetry(string tenantId)
    {
        if (!_unsplit.TryGetValue(tenantId, out var due)) return false;

        var now = Environment.TickCount64;
        return now >= due && _unsplit.TryUpdate(tenantId, now + (long)SplitRetryInterval.TotalMilliseconds, due);
    }

    private async Task retrySplitAsync(string tenantId, int ordinal, CancellationToken token)
    {
        _splitRetryDatabase ??= _database.WithCommandTimeout(SplitRetryTimeoutSeconds);

        try
        {
            // A retry has nothing riding on it, so unlike a first attempt it doesn't wait for the lock or
            // go without it. This tenant's next retry comes round on the interval either way.
            await using var conn = _splitRetryDatabase.CreateConnection();
            await conn.OpenAsync(token).ConfigureAwait(false);

            await using var migrationLock = (await SchemaMigrationLock
                .TryHoldForProvisioningAsync(_options, conn, insideTransaction: true, token).ConfigureAwait(false));
            if (migrationLock is null) return;

            var result = await _partitions
                .AddPartitionsToAllTables(_logger, _splitRetryDatabase, new[] { tenantId }, token)
                .ConfigureAwait(false);

            recordSplitOutcome(tenantId, ordinal, result.Tables);
        }
        catch (Exception e) when (!token.IsCancellationRequested)
        {
            // Unlike a first attempt, nothing about this write depends on the answer, so a retry that
            // could not even run is not worth failing the write for.
            _logger.LogWarning(e,
                "Retrying the partition SPLIT for tenant {TenantId} (ordinal {Ordinal}) failed. A later save will try again.",
                tenantId, ordinal);
        }
    }

    private void recordSplitOutcome(string tenantId, int ordinal, TablePartitionStatus[] tables)
    {
        var failed = tables
            .Where(x => x.Status != PartitionMigrationStatus.Complete)
            .Select(x => x.Identifier.QualifiedName)
            .ToArray();

        if (failed.Length == 0)
        {
            if (_unsplit.TryRemove(tenantId, out _))
            {
                _logger.LogInformation("The partition SPLIT for tenant {TenantId} (ordinal {Ordinal}) has caught up.",
                    tenantId, ordinal);
            }

            return;
        }

        _unsplit[tenantId] = Environment.TickCount64 + (long)SplitRetryInterval.TotalMilliseconds;

        _logger.LogWarning(
            "The partition SPLIT for tenant {TenantId} (ordinal {Ordinal}) failed on {Tables}. The tenant's rows on those tables go into a neighbouring partition until it succeeds, and it reads them correctly in the meantime. A later save retries the SPLIT, which moves the rows, and AddPolecatManagedTenantsAsync does the same on demand.",
            tenantId, ordinal, string.Join(", ", failed));
    }

    /// <summary>
    ///     Synchronous cache read for SQL-building code that runs after the planner/flush pipeline
    ///     has already resolved the tenant. Returns false when the tenant has not been resolved in
    ///     this process yet.
    /// </summary>
    public bool TryGetOrdinal(string tenantId, out int ordinal) => _cache.TryGetValue(tenantId, out ordinal);

    /// <summary>
    ///     Drop a tenant from the in-memory cache after
    ///     <see cref="AdvancedOperations.RemovePolecatManagedTenantsAsync(string[],CancellationToken)" />
    ///     removes it from the registry, so a later write for the same tenant re-provisions instead of
    ///     stamping a stale ordinal.
    /// </summary>
    public void Evict(string tenantId)
    {
        _cache.TryRemove(tenantId, out _);
        _unsplit.TryRemove(tenantId, out _);
    }
}
