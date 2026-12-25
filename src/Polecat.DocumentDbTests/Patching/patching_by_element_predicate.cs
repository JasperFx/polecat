using JasperFx;
using JasperFx.Events;
using Polecat.Patching;
using Polecat.Tests.Harness;
using Shouldly;

namespace Polecat.Tests.Patching;

/// <summary>
///     #1270 (marten#6406): the element-predicate overloads of <c>Remove</c>, <c>AppendIfNotExists</c> and
///     <c>InsertIfNotExists</c>. The shared <c>PatchingCompliance</c> facts cover object elements; these cover scalar
///     elements, which the predicate reads as the element itself, and both storage shapes.
/// </summary>
public class patching_by_element_predicate : OneOffConfigurationsContext
{
    public record Child(string Name, int Size);

    public class Doc
    {
        public Guid Id { get; set; }
        public int Number { get; set; }
        public List<int> Numbers { get; set; } = [];
        public List<string> Names { get; set; } = [];
        public List<Child> Kids { get; set; } = [];
        public List<Child>? OptionalKids { get; set; }
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private void ConfigureFor(bool nativeJson)
    {
        if (nativeJson)
        {
            Assert.SkipUnless(ConnectionSource.SupportsNativeJson, "This server has no native json type.");
        }

        ConfigureStore(opts => opts.UseNativeJsonType = nativeJson);
    }

    private async Task<Guid> storeAsync(Doc doc)
    {
        doc.Id = Guid.NewGuid();
        await using var session = theStore.LightweightSession();
        session.Store(doc);
        await session.SaveChangesAsync(Ct);
        return doc.Id;
    }

    private async Task patchAsync(Guid id, Action<IPatchExpression<Doc>> patch)
    {
        await using var session = theStore.LightweightSession();
        patch(session.Patch<Doc>(id));
        await session.SaveChangesAsync(Ct);
    }

    private async Task<Doc> loadAsync(Guid id)
    {
        await using var session = theStore.QuerySession();
        return (await session.LoadAsync<Doc>(id, Ct)).ShouldNotBeNull();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task remove_by_predicate_takes_only_the_first_scalar_match_by_default(bool nativeJson)
    {
        ConfigureFor(nativeJson);
        var id = await storeAsync(new Doc { Numbers = [1, 7, 2, 7, 9] });

        await patchAsync(id, p => p.Remove(x => x.Numbers, n => n > 5));

        (await loadAsync(id)).Numbers.ShouldBe([1, 2, 7, 9]);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task remove_by_predicate_with_remove_all_takes_every_scalar_match(bool nativeJson)
    {
        ConfigureFor(nativeJson);
        var id = await storeAsync(new Doc { Numbers = [1, 7, 2, 7, 9] });

        await patchAsync(id, p => p.Remove(x => x.Numbers, n => n > 5, RemoveAction.RemoveAll));

        (await loadAsync(id)).Numbers.ShouldBe([1, 2]);
    }

    [Theory]
    [InlineData(true, RemoveAction.RemoveFirst)]
    [InlineData(false, RemoveAction.RemoveFirst)]
    [InlineData(true, RemoveAction.RemoveAll)]
    [InlineData(false, RemoveAction.RemoveAll)]
    public async Task remove_by_predicate_reads_a_string_element(bool nativeJson, RemoveAction action)
    {
        ConfigureFor(nativeJson);
        var id = await storeAsync(new Doc { Names = ["keep", "drop-1", "also", "drop-2"] });

        await patchAsync(id, p => p.Remove(x => x.Names, n => n.StartsWith("drop"), action));

        (await loadAsync(id)).Names.ShouldBe(action == RemoveAction.RemoveAll
            ? ["keep", "also"]
            : ["keep", "also", "drop-2"]);
    }

    [Theory]
    [InlineData(true, RemoveAction.RemoveFirst)]
    [InlineData(false, RemoveAction.RemoveFirst)]
    [InlineData(true, RemoveAction.RemoveAll)]
    [InlineData(false, RemoveAction.RemoveAll)]
    public async Task remove_by_predicate_that_matches_nothing_leaves_the_array_alone(bool nativeJson,
        RemoveAction action)
    {
        ConfigureFor(nativeJson);
        var id = await storeAsync(new Doc { Number = 5, Kids = [new Child("a", 1), new Child("b", 2)] });

        await patchAsync(id, p => p.Remove(x => x.Kids, k => k.Size > 10, action));

        var loaded = await loadAsync(id);
        loaded.Number.ShouldBe(5);
        loaded.Kids.ShouldBe([new Child("a", 1), new Child("b", 2)]);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task remove_by_predicate_combines_conditions_on_an_object(bool nativeJson)
    {
        ConfigureFor(nativeJson);
        var id = await storeAsync(new Doc
        {
            Kids = [new Child("a", 1), new Child("b", 2), new Child("a", 3), new Child("a", 4)]
        });

        await patchAsync(id, p => p.Remove(x => x.Kids, k => k.Name == "a" && k.Size >= 3, RemoveAction.RemoveAll));

        (await loadAsync(id)).Kids.ShouldBe([new Child("a", 1), new Child("b", 2)]);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task append_if_not_exists_by_predicate_on_scalars(bool nativeJson)
    {
        ConfigureFor(nativeJson);
        var id = await storeAsync(new Doc { Numbers = [1, 12] });

        // 12 is already over 10, so 15 is not appended; nothing is 3, so 3 is
        await patchAsync(id, p => p.AppendIfNotExists(x => x.Numbers, 15, n => n > 10));
        await patchAsync(id, p => p.AppendIfNotExists(x => x.Numbers, 3, n => n == 3));

        (await loadAsync(id)).Numbers.ShouldBe([1, 12, 3]);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task insert_if_not_exists_by_predicate_at_an_index(bool nativeJson)
    {
        ConfigureFor(nativeJson);
        var id = await storeAsync(new Doc { Kids = [new Child("a", 1), new Child("b", 2)] });

        await patchAsync(id, p => p.InsertIfNotExists(x => x.Kids, new Child("c", 3), k => k.Name == "c", 1));
        await patchAsync(id, p => p.InsertIfNotExists(x => x.Kids, new Child("c", 30), k => k.Name == "c", 0));

        (await loadAsync(id)).Kids.ShouldBe([new Child("a", 1), new Child("c", 3), new Child("b", 2)]);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task append_if_not_exists_by_predicate_creates_an_absent_member(bool nativeJson)
    {
        ConfigureFor(nativeJson);
        var id = await storeAsync(new Doc { Number = 8 });

        await patchAsync(id, p => p.AppendIfNotExists(x => x.OptionalKids!, new Child("a", 1), k => k.Name == "a"));

        var loaded = await loadAsync(id);
        loaded.Number.ShouldBe(8);
        loaded.OptionalKids.ShouldBe([new Child("a", 1)]);
    }

    [Fact]
    public async Task a_predicate_sql_cannot_answer_is_refused_where_it_is_written()
    {
        ConfigureFor(false);
        await using var session = theStore.LightweightSession();

        Should.Throw<BadLinqExpressionException>(() =>
            session.Patch<Doc>(Guid.NewGuid()).Remove(x => x.Kids, k => k.GetHashCode() == 3));
    }
}
