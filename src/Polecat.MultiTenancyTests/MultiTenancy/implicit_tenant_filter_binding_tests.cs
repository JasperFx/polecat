using System.Data;
using JasperFx.Events;
using Microsoft.Data.SqlClient;
using Polecat.Events.Linq;
using Polecat.Internal;
using Polecat.Linq;
using Polecat.Linq.SqlGeneration;
using Polecat.Patching;
using Polecat.Tests.Harness;
using Polecat.Tests.Linq;
using Shouldly;
using Weasel.SqlServer;

namespace Polecat.Tests.MultiTenancy;

/// <summary>
///     #363 on the implicit tenant filter: a session's own tenant is bound as the type of the tenant_id column,
///     as <c>TenantIsOneOf()</c> already binds it, so a conjoined query seeks instead of scanning every tenant.
/// </summary>
public class implicit_tenant_filter_binding_tests : OneOffConfigurationsContext
{
    private const string Tenant = "tenant-a";
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public implicit_tenant_filter_binding_tests()
    {
        ConfigureStore(opts =>
        {
            opts.Policies.AllDocumentsAreMultiTenanted();
            opts.Events.TenancyStyle = TenancyStyle.Conjoined;
        });
    }

    [Theory]
    [InlineData(false, SqlDbType.VarChar, 8000)]
    [InlineData(true, SqlDbType.NVarChar, 4000)]
    public void the_tenant_is_bound_as_the_key_column_type(bool unicode, SqlDbType expected, int size)
    {
        var (sql, parameters) = Render(new TenantFilter(Tenant, "d.tenant_id", unicode).Apply);

        sql.ShouldStartWith("d.tenant_id = @");

        var parameter = parameters.ShouldHaveSingleItem();
        parameter.Value.ShouldBe(Tenant);
        parameter.SqlDbType.ShouldBe(expected);
        parameter.Size.ShouldBe(size);
    }

    /// <summary>
    ///     The closed-shape storages' filter goes through Weasel's dialect-neutral fragment, and used to be a
    ///     second TenantFilter that typed the parameter but left its size to the value, one plan per tenant id
    ///     length.
    /// </summary>
    [Fact]
    public async Task the_closed_shape_storage_filter_binds_the_tenant_as_the_key_column_type()
    {
        await using var session = theStore.LightweightSession(Tenant);
        var storage = (Weasel.Storage.IDocumentStorage<StringDoc>)((Weasel.Storage.IStorageSession)session)
            .StorageFor<StringDoc>();

        var filter = storage.FilterDocuments(new Polecat.Storage.ClosedShape.HardCodedFilter("1 = 1"),
            (Weasel.Storage.IStorageSession)session);

        var (sql, parameters) = Render(b => filter.Apply(b));

        sql.ShouldContain("d.tenant_id = @");

        var parameter = parameters.ShouldHaveSingleItem();
        parameter.Value.ShouldBe(Tenant);
        parameter.SqlDbType.ShouldBe(SqlDbType.VarChar);
        parameter.Size.ShouldBe(8000);
    }

    [Fact]
    public async Task a_document_query_seeks_the_session_tenant()
    {
        foreach (var tenant in new[] { Tenant, "tenant-b" })
        {
            await using var session = theStore.LightweightSession(tenant);
            for (var i = 0; i < 200; i++) session.Store(new StringDoc { Id = $"doc-{i}", Name = $"{i}" });
            await session.SaveChangesAsync(Ct);
        }

        await using var query = theStore.QuerySession(Tenant);
        var queryable = query.Query<StringDoc>();

        (await queryable.ToListAsync(Ct)).Count.ShouldBe(200);

        var statement = ((PolecatLinqQueryProvider)queryable.Provider).BuildStatement(queryable.Expression, Tenant);
        TenantParameter(statement).SqlDbType.ShouldBe(SqlDbType.VarChar);

        (await QueryPlanProbe.AccessesAsync(query, queryable, Ct))
            .ShouldHaveSingleItem().Operator.ShouldBe("Clustered Index Seek");
    }

    [Fact]
    public async Task an_event_query_binds_the_session_tenant_as_varchar()
    {
        await using var query = theStore.QuerySession(Tenant);
        var queryable = query.Events.QueryAllRawEvents();

        var statement = ((EventLinqQueryProvider)queryable.Provider).Parse(queryable.Expression).Statement;

        TenantParameter(statement).SqlDbType.ShouldBe(SqlDbType.VarChar);
    }

    [Fact]
    public void a_stream_state_query_binds_the_session_tenant_as_varchar()
    {
        var queryable = ((IEventStore)theStore).OpenReadOnlyEventStore(Tenant).QueryStreamStates();

        var statement = ((StreamStateLinqQueryProvider)queryable.Provider).Parse(queryable.Expression).Statement;

        TenantParameter(statement).SqlDbType.ShouldBe(SqlDbType.VarChar);
    }

    [Fact]
    public async Task a_patch_by_id_binds_the_tenant_as_varchar()
    {
        await using var session = theStore.LightweightSession(Tenant);
        session.Patch<StringDoc>("doc-1").Set(x => x.Name, "patched");

        TenantParameters(session).ShouldHaveSingleItem().SqlDbType.ShouldBe(SqlDbType.VarChar);
    }

    [Fact]
    public async Task a_patch_by_filter_binds_the_tenant_as_varchar()
    {
        await using var session = theStore.LightweightSession(Tenant);
        session.Patch<StringDoc>(x => x.Name == "1").Set(x => x.Name, "patched");

        TenantParameters(session).ShouldHaveSingleItem().SqlDbType.ShouldBe(SqlDbType.VarChar);
    }

    [Fact]
    public async Task a_patch_by_filter_with_several_actions_binds_the_tenant_as_varchar()
    {
        await using var session = theStore.LightweightSession(Tenant);
        session.Patch<StringDoc>(x => x.Name == "1").Set(x => x.Name, "patched").Set(x => x.Name, "again");

        var parameters = TenantParameters(session);
        parameters.ShouldNotBeEmpty();
        parameters.ShouldAllBe(x => x.SqlDbType == SqlDbType.VarChar);
    }

    private static SqlParameter[] TenantParameters(IDocumentSession session)
    {
        var patch = ((DocumentSessionBase)session).WorkTracker.Operations.OfType<PatchOperation>().ShouldHaveSingleItem();

        return Render(patch.ConfigureCommand).Parameters.Where(x => Equals(x.Value, Tenant)).ToArray();
    }

    private static SqlParameter TenantParameter(Statement statement)
        => Render(statement.Apply).Parameters.Where(x => Equals(x.Value, Tenant)).ShouldHaveSingleItem();

    private static (string Sql, SqlParameter[] Parameters) Render(Action<ICommandBuilder> apply)
    {
        var builder = new BatchBuilder();
        apply(builder);
        var command = builder.Compile().BatchCommands[0];

        return (command.CommandText, command.Parameters.Cast<SqlParameter>().ToArray());
    }
}
