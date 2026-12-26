using JasperFx.Core.Reflection;
using Polecat.Storage;
using Polecat.Tests.Harness;
using Weasel.Core;

namespace Polecat.Tests.Storage;

/// <summary>
///     #1288, the port of marten#6449 / marten#6458: a second declaration of a foreign key that resolves to the
///     same constraint name with different settings used to be dropped without a word, so the first declaration
///     won and the other's cascade action or referenced document was simply not there. An identical declaration
///     is still kept once (see <see cref="foreign_key_declared_twice_tests" />); one that differs now throws when
///     the document is configured, naming the document, the key and both definitions.
/// </summary>
public class foreign_key_declared_differently_tests : OneOffConfigurationsContext
{
    private const string DefaultName = "fk_pc_doc_fkissue_cc_assigneeid";

    private InvalidOperationException configurationFailure(Action<StoreOptions> configure)
    {
        return Should.Throw<InvalidOperationException>(() =>
        {
            ConfigureStore(configure);
            theStore.Options.Providers.GetProvider<FkIssue>();
        });
    }

    private DocumentForeignKey[] foreignKeysFor<T>() =>
        theStore.Options.Providers.GetProvider<T>().Mapping.ForeignKeys.ToArray();

    [Fact]
    public void a_different_cascade_action_throws()
    {
        var ex = configurationFailure(opts =>
        {
            opts.Schema.For<FkIssue>().ForeignKey<FkUser>(x => x.AssigneeId);

            // e.g. in another module's configuration
            opts.Schema.For<FkIssue>().ForeignKey<FkUser>(x => x.AssigneeId, fk => fk.OnDelete = CascadeAction.Cascade);
        });

        ex.Message.ShouldContain(typeof(FkIssue).FullNameInCode());
        ex.Message.ShouldContain(DefaultName);
        ex.Message.ShouldContain("on delete NoAction");
        ex.Message.ShouldContain("on delete Cascade");
        ex.Message.ShouldContain("ConstraintName");
    }

    [Fact]
    public void a_different_referenced_document_throws()
    {
        var ex = configurationFailure(opts =>
        {
            opts.Schema.For<FkIssue>().ForeignKey<FkUser>(x => x.AssigneeId);
            opts.Schema.For<FkIssue>().ForeignKey<FkComment>(x => x.AssigneeId);
        });

        ex.Message.ShouldContain(DefaultName);
        ex.Message.ShouldContain("pc_doc_fkuser");
        ex.Message.ShouldContain("pc_doc_fkcomment");
    }

    [Fact]
    public void another_member_under_the_same_constraint_name_throws()
    {
        var ex = configurationFailure(opts =>
        {
            opts.Schema.For<FkComment>();
            opts.Schema.For<FkIssue>().ForeignKey<FkUser>(x => x.AssigneeId, fk => fk.ConstraintName = "fk_issue_link");
            opts.Schema.For<FkIssue>().ForeignKey<FkComment>(x => x.Title, fk => fk.ConstraintName = "fk_issue_link");
        });

        ex.Message.ShouldContain("fk_issue_link");
        ex.Message.ShouldContain("cc_assigneeid");
        ex.Message.ShouldContain("cc_title");
    }

    [Fact]
    public void constraint_names_are_compared_ignoring_case()
    {
        var ex = configurationFailure(opts =>
        {
            opts.Schema.For<FkIssue>().ForeignKey<FkUser>(x => x.AssigneeId);
            opts.Schema.For<FkIssue>().ForeignKey<FkUser>(x => x.AssigneeId, fk =>
            {
                fk.ConstraintName = DefaultName.ToUpperInvariant();
                fk.OnDelete = CascadeAction.Cascade;
            });
        });

        ex.Message.ShouldContain("on delete Cascade");
    }

    [Fact]
    public void the_same_settings_twice_are_declared_once()
    {
        ConfigureStore(opts =>
        {
            opts.Schema.For<FkIssue>().ForeignKey<FkUser>(x => x.AssigneeId, fk => fk.OnDelete = CascadeAction.Cascade);
            opts.Schema.For<FkIssue>().ForeignKey<FkUser>(x => x.AssigneeId, fk => fk.OnDelete = CascadeAction.Cascade);
        });

        foreignKeysFor<FkIssue>().Single().OnDelete.ShouldBe(CascadeAction.Cascade);
    }

    [Fact]
    public void the_default_name_spelled_out_is_the_same_key()
    {
        ConfigureStore(opts =>
        {
            opts.Schema.For<FkIssue>().ForeignKey<FkUser>(x => x.AssigneeId);
            opts.Schema.For<FkIssue>().ForeignKey<FkUser>(x => x.AssigneeId, fk => fk.ConstraintName = DefaultName);
        });

        foreignKeysFor<FkIssue>().Length.ShouldBe(1);
    }

    [Fact]
    public void a_second_foreign_key_with_its_own_name_is_kept()
    {
        ConfigureStore(opts =>
        {
            opts.Schema.For<FkIssue>().ForeignKey<FkUser>(x => x.AssigneeId);
            opts.Schema.For<FkIssue>().ForeignKey<FkComment>(x => x.AssigneeId, fk => fk.ConstraintName = "fk_issue_comment");
        });

        foreignKeysFor<FkIssue>().Select(x => x.ReferenceDocumentType)
            .ShouldBe([typeof(FkUser), typeof(FkComment)], ignoreOrder: true);
    }
}
