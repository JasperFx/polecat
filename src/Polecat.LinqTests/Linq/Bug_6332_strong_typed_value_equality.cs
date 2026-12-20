using System.Text.Json;
using JasperFx;
using Polecat.Linq;
using Polecat.Tests.Harness;
using StjConverter = System.Text.Json.Serialization.JsonConverterAttribute;

namespace Polecat.Tests.Linq;

[StjConverter(typeof(Bug6332BareEmailConverter))]
public readonly record struct Bug6332BareEmail(string Value);

public class Bug6332BareEmailConverter : System.Text.Json.Serialization.JsonConverter<Bug6332BareEmail>
{
    public override Bug6332BareEmail Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
        => new(reader.GetString()!);

    public override void Write(Utf8JsonWriter writer, Bug6332BareEmail value, JsonSerializerOptions options)
        => writer.WriteStringValue(value.Value);
}

// No converter: stored as {"value": "a@b.com"}
public readonly record struct Bug6332PlainEmail(string Value);

public class Bug6332Guest
{
    public Guid Id { get; set; }
    public Bug6332BareEmail Email { get; set; }
    public Bug6332PlainEmail Contact { get; set; }
}

/// <summary>
///     marten#6332/#6335. Polecat compares a strong-typed value member by its inner value, which assumed the serializer
///     writes the bare value, as the converters Vogen and StronglyTypedId emit do. A wrapper with no converter is
///     written as an object, <c>{"value": ...}</c>, and comparing one silently matched nothing. Such a member is now
///     located at its inner value's key, so equality, ordering and <c>Contains</c> agree with what loads.
/// </summary>
public class Bug_6332_strong_typed_value_equality : OneOffConfigurationsContext
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private readonly Bug6332Guest _alice = new()
    {
        Id = Guid.NewGuid(), Email = new("alice@example.com"), Contact = new("alice@contact.example.com")
    };

    private readonly Bug6332Guest _bob = new()
    {
        Id = Guid.NewGuid(), Email = new("bob@example.com"), Contact = new("bob@contact.example.com")
    };

    private async Task<IQuerySession> seedAsync()
    {
        await using (var session = theStore.LightweightSession())
        {
            session.Store(_alice, _bob);
            await session.SaveChangesAsync(Ct);
        }

        return theStore.QuerySession();
    }

    [Fact]
    public async Task equality_on_a_value_its_converter_writes_bare()
    {
        await using var query = await seedAsync();
        var email = new Bug6332BareEmail("alice@example.com");
        (await query.Query<Bug6332Guest>().Where(x => x.Email == email).ToListAsync(Ct))
            .Select(x => x.Id).ShouldBe([_alice.Id]);
    }

    [Fact]
    public async Task equality_on_a_value_stored_as_an_object()
    {
        await using var query = await seedAsync();
        var contact = new Bug6332PlainEmail("alice@contact.example.com");
        (await query.Query<Bug6332Guest>().Where(x => x.Contact == contact).ToListAsync(Ct))
            .Select(x => x.Id).ShouldBe([_alice.Id]);
    }

    [Fact]
    public async Task a_value_stored_as_an_object_orders_negates_and_matches_a_list()
    {
        await using var query = await seedAsync();
        var contact = new Bug6332PlainEmail("alice@contact.example.com");

        (await query.Query<Bug6332Guest>().Where(x => x.Contact.Value == "alice@contact.example.com").ToListAsync(Ct))
            .Select(x => x.Id).ShouldBe([_alice.Id]);
        (await query.Query<Bug6332Guest>().Where(x => x.Contact != contact).ToListAsync(Ct))
            .Select(x => x.Id).ShouldBe([_bob.Id]);
        (await query.Query<Bug6332Guest>().OrderByDescending(x => x.Contact).Select(x => x.Contact).ToListAsync(Ct))
            .ShouldBe([_bob.Contact, _alice.Contact]);
        (await query.Query<Bug6332Guest>().Where(x => new[] { contact }.Contains(x.Contact)).ToListAsync(Ct))
            .Select(x => x.Id).ShouldBe([_alice.Id]);
    }
}
