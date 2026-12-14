using System.Collections.Concurrent;
using Polecat.Internal;
using Weasel.Core.Migrations;
using Weasel.Core.Sequences;

namespace Polecat.Schema.Identity.Sequences;

// #273: implements the Weasel.Core ISequenceSource seam (SequenceFor(Type) -> ISequence, already
// present) so the shared Weasel.Core.Identity strategies can resolve Hi-Lo sequences through it.
internal class SequenceFactory : ISequenceSource
{
    private readonly ConcurrentDictionary<string, ISequence> _sequences = new();
    private readonly ConnectionFactory _connectionFactory;
    private readonly IDatabaseWithMigrationLogger _database;
    private readonly StoreOptions _options;

    public SequenceFactory(StoreOptions options, ConnectionFactory connectionFactory,
        IDatabaseWithMigrationLogger database)
    {
        _options = options;
        _connectionFactory = connectionFactory;
        _database = database;
    }

    public ISequence SequenceFor(Type documentType)
    {
        var provider = _options.Providers.GetProvider(documentType);
        var settings = provider.Mapping.HiloSettings ?? _options.HiloSequenceDefaults;
        return Hilo(documentType, settings);
    }

    public ISequence Hilo(Type documentType, HiloSettings settings)
    {
        var name = GetSequenceName(documentType, settings);
        return _sequences.GetOrAdd(name,
            sequenceName => new HiloSequence(_connectionFactory, _options, sequenceName, settings, _database));
    }

    /// <summary>
    ///     For after <c>pc_hilo</c> has been dropped, so that the next id creates it again.
    /// </summary>
    internal void ForgetEnsuredTables()
    {
        foreach (var sequence in _sequences.Values.OfType<HiloSequence>())
        {
            sequence.ForgetEnsuredTable();
        }
    }

    private static string GetSequenceName(Type documentType, HiloSettings settings)
    {
        return !string.IsNullOrEmpty(settings.SequenceName)
            ? settings.SequenceName!
            : documentType.Name;
    }
}
