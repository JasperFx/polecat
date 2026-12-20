using System.Text.Json.Serialization;
using JasperFx;
using Polecat.Linq;
using Polecat.Patching;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Unions
{
    public record Bug1235Cash(decimal Amount);
}

// Two versions of one application, reading and writing the same table. Version 2 adds Holder to Card.
namespace Polecat.Tests.Unions.Bug1235V1
{
    public record Card(string Last4);

    [JsonUnion(TypeClassifier = typeof(JsonUnionTypeStructuralClassifier))]
    public union Payment(Card, Bug1235Cash);

    public class Bug1235Invoice
    {
        public Guid Id { get; set; }
        public string Name { get; set; } = "";
        public Payment Payment { get; set; }
    }
}

namespace Polecat.Tests.Unions.Bug1235V2
{
    public record Card(string Last4, string Holder);

    [JsonUnion(TypeClassifier = typeof(JsonUnionTypeStructuralClassifier))]
    public union Payment(Card, Bug1235Cash);

    public class Bug1235Invoice
    {
        public Guid Id { get; set; }
        public string Name { get; set; } = "";
        public Payment Payment { get; set; }
    }

    // A case the absent properties cannot rule out: Withdrawn has everything Deposited has, so a Withdrawn is
    // told from a Deposited only by Reason and Teller. Those stay required; Amount, which both write, does not.
    public record Deposited(decimal Amount);

    public record Withdrawn(decimal Amount, string Reason, string Teller);

    public union Entry(Deposited, Withdrawn);

    public class Bug1235Ledger
    {
        public Guid Id { get; set; }
        public string Name { get; set; } = "";
        public Entry Entry { get; set; }
    }
}

namespace Polecat.Tests.Unions
{
    /// <summary>
    ///     #1234, reported by @robertodalmonte. <c>Patch().Set(x => x.Union.Value, ...)</c> wrote a stray <c>value</c>
    ///     node beside the stored case and left the union unchanged. A union is stored as its bare active case, so a
    ///     member of a case has no fixed path, and the expression is refused, as Marten refuses it.
    /// </summary>
    public class Bug_1234_patch_through_union_value: OneOffConfigurationsContext
    {
        private static CancellationToken Ct => TestContext.Current.CancellationToken;

        [Fact]
        public async Task patching_the_value_of_a_union_is_refused_and_nothing_is_written()
        {
            var target = new UnionOrder
            {
                Id = Guid.NewGuid(), Name = "x", Payment = new UnionPayment(new UnionCard("1234"))
            };

            await using (var session = theStore.LightweightSession())
            {
                session.Store(target);
                await session.SaveChangesAsync(Ct);
            }

            await using (var session = theStore.LightweightSession())
            {
                Should.Throw<BadLinqExpressionException>(() =>
                        session.Patch<UnionOrder>(target.Id).Set(x => x.Payment.Value, new UnionCash(8m)))
                    .Message.ShouldContain("a member of a case has no fixed path");

                Should.Throw<BadLinqExpressionException>(() =>
                        session.Patch<UnionOrder>(target.Id).Set(x => ((UnionCard)x.Payment.Value!).Last4, "9999"))
                    .Message.ShouldContain("a member of a case has no fixed path");
            }

            await using var query = theStore.QuerySession();
            (await query.LoadAsync<UnionOrder>(target.Id, Ct))!.Payment.Value.ShouldBe(new UnionCard("1234"));
        }

        [Fact]
        public async Task patching_the_whole_union_member_still_works()
        {
            var target = new UnionOrder
            {
                Id = Guid.NewGuid(), Name = "x", Payment = new UnionPayment(new UnionCard("1234"))
            };

            await using (var session = theStore.LightweightSession())
            {
                session.Store(target);
                await session.SaveChangesAsync(Ct);
            }

            await using (var session = theStore.LightweightSession())
            {
                session.Patch<UnionOrder>(target.Id).Set(x => x.Payment, new UnionPayment(new UnionCash(8m)));
                await session.SaveChangesAsync(Ct);
            }

            await using var query = theStore.QuerySession();
            (await query.LoadAsync<UnionOrder>(target.Id, Ct))!.Payment.Value.ShouldBe(new UnionCash(8m));
        }
    }

    /// <summary>
    ///     #1235, reported by @robertodalmonte (marten#6329). A union case was recognised in SQL by requiring every
    ///     property it always writes. Adding a property to the case hid every row stored before the change from
    ///     LINQ, with no error, and moved them to the other side of a negated type test, while the same rows still
    ///     loaded as that case. A case now requires only the properties needed to tell it from another case.
    /// </summary>
    public class Bug_1235_union_case_gains_a_property: OneOffConfigurationsContext
    {
        private static CancellationToken Ct => TestContext.Current.CancellationToken;

        private string Schema => GetType().Name.ToLowerInvariant();

        public override async ValueTask InitializeAsync()
        {
            await base.InitializeAsync();

            // Version 1 writes Card(Last4), into the same pc_doc_bug1235invoice table version 2 reads
            await using var v1 = new DocumentStore(new StoreOptions
            {
                ConnectionString = ConnectionSource.ConnectionString,
                AutoCreateSchemaObjects = AutoCreate.All,
                DatabaseSchemaName = Schema,
                UseNativeJsonType = ConnectionSource.SupportsNativeJson
            });

            await using var session = v1.LightweightSession();
            session.Store(new Bug1235V1.Bug1235Invoice
            {
                Id = Guid.NewGuid(), Name = "old card", Payment = new Bug1235V1.Card("1234")
            });
            session.Store(new Bug1235V1.Bug1235Invoice
            {
                Id = Guid.NewGuid(), Name = "old cash", Payment = new Bug1235Cash(1m)
            });
            await session.SaveChangesAsync(Ct);
        }

        private static async Task<string[]> names(IQueryable<Bug1235V2.Bug1235Invoice> query)
            => (await query.Select(x => x.Name).ToListAsync(Ct)).Order().ToArray();

        [Fact]
        public async Task rows_stored_before_a_case_gained_a_property_are_still_that_case()
        {
            // Version 2 adds Holder to Card and reads the same table
            await using (var session = theStore.LightweightSession())
            {
                session.Store(new Bug1235V2.Bug1235Invoice
                {
                    Id = Guid.NewGuid(), Name = "new card", Payment = new Bug1235V2.Card("1234", "bob")
                });
                await session.SaveChangesAsync(Ct);
            }

            await using var query = theStore.QuerySession();
            var docs = query.Query<Bug1235V2.Bug1235Invoice>();

            // What loads, and what LINQ now agrees with
            var loaded = await docs.ToListAsync(Ct);
            loaded.Where(x => x.Payment.Value is Bug1235V2.Card).Select(x => x.Name).Order()
                .ShouldBe(["new card", "old card"]);

            (await names(docs.Where(x => x.Payment.Value is Bug1235V2.Card))).ShouldBe(["new card", "old card"]);
            (await names(docs.Where(x => !(x.Payment.Value is Bug1235V2.Card)))).ShouldBe(["old cash"]);
            (await names(docs.Where(x => x.Payment.Value is Bug1235Cash))).ShouldBe(["old cash"]);

            // A member that did not change still finds the old row
            (await names(docs.Where(x => ((Bug1235V2.Card)x.Payment.Value!).Last4 == "1234")))
                .ShouldBe(["new card", "old card"]);
        }

        [Fact]
        public async Task a_case_still_requires_the_property_that_tells_it_from_another_case()
        {
            await using (var session = theStore.LightweightSession())
            {
                session.Store(new Bug1235V2.Bug1235Ledger
                {
                    Id = Guid.NewGuid(), Name = "deposit", Entry = new Bug1235V2.Deposited(10m)
                });
                session.Store(new Bug1235V2.Bug1235Ledger
                {
                    Id = Guid.NewGuid(), Name = "withdrawal", Entry = new Bug1235V2.Withdrawn(5m, "rent", "ann")
                });
                await session.SaveChangesAsync(Ct);
            }

            await using var query = theStore.QuerySession();
            var docs = query.Query<Bug1235V2.Bug1235Ledger>();

            (await docs.Where(x => x.Entry.Value is Bug1235V2.Deposited).Select(x => x.Name).ToListAsync(Ct))
                .ShouldBe(["deposit"]);

            IReadOnlyList<string> withdrawals;
            string sql;
            using (var capture = ExecutedStatements.Start($"%{Schema}%pc_doc_bug1235ledger%"))
            {
                withdrawals = await docs.Where(x => x.Entry.Value is Bug1235V2.Withdrawn).Select(x => x.Name)
                    .ToListAsync(Ct);
                sql = capture.Statements.ShouldHaveSingleItem();
            }

            withdrawals.ShouldBe(["withdrawal"]);

            // Withdrawn is told from Deposited by what Deposited lacks, Reason and Teller, so those stay required;
            // Amount, which Deposited writes too, tells nothing apart and is not required
            sql.ShouldContain("Reason", Case.Insensitive);
            sql.ShouldContain("Teller", Case.Insensitive);
            sql.ShouldNotContain("Amount", Case.Insensitive);
        }
    }
}
