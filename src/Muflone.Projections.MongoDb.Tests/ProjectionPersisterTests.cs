using Microsoft.Extensions.Logging.Abstractions;
using MongoDB.Driver;
using Muflone.Persistence;

namespace Muflone.Projections.MongoDb.Tests;

/// <summary>
/// Out-of-order arrival must give the document the in-order stream would have given. Run against a real
/// MongoDB: set <c>MUFLONE_TEST_MONGO_URL</c>.
/// </summary>
public class ProjectionPersisterTests
{
	private readonly IMongoDatabase _database = MongoFactAttribute.CreateDatabase();
	private readonly Guid _id = Guid.NewGuid();
	private readonly BasketPersister _persister;

	public ProjectionPersisterTests() => _persister = new BasketPersister(_database);

	[MongoFact]
	public async Task PushesArrivedOutOfOrder_EndInStreamOrder()
	{
		await _persister.Create(_id, 1);
		await _persister.Add(_id, 3, "b");
		await _persister.Add(_id, 2, "a");

		var basket = await _persister.Get(_id);
		Assert.Equal(["a", "b"], basket.Items);
		Assert.Equal(3, basket.ProjectionVersion);
		Assert.NotEqual(default, basket.RefoldedAt);
	}

	[MongoFact]
	public async Task ARedelivery_IsNotAppliedTwice()
	{
		await _persister.Create(_id, 1);
		await _persister.Add(_id, 2, "a");
		await _persister.Add(_id, 2, "a");

		Assert.Equal(["a"], (await _persister.Get(_id)).Items);
	}

	[MongoFact]
	public async Task AnEventArrivedBeforeTheCreation_IsRecoveredByIt()
	{
		await _persister.Add(_id, 2, "a");
		await _persister.Create(_id, 1);

		Assert.Equal(["a"], (await _persister.Get(_id)).Items);
	}

	[MongoFact]
	public async Task ARefold_KeepsTheUnprojectedFieldsAsTheyAre()
	{
		await _persister.Create(_id, 1);
		await _persister.Add(_id, 2, "a");
		await _persister.SetNoteDirectly(_id, "by hand");
		await _persister.Add(_id, 4, "c");
		await _persister.Add(_id, 3, "b");

		var basket = await _persister.Get(_id);
		Assert.Equal(["a", "b", "c"], basket.Items);
		Assert.Equal("by hand", basket.Note);
	}

	[MongoFact]
	public async Task Compaction_EmptiesOnlyTheLogsOfQuietDocuments_AndWritesGoOnAfterIt()
	{
		await _persister.Create(_id, 1);
		await _persister.Add(_id, 2, "a");

		Assert.Equal(0, await _persister.CompactLogAsync(TimeSpan.FromDays(1)));
		Assert.Equal(1, await _persister.CompactLogAsync(TimeSpan.Zero));
		Assert.Equal(0, await _database.GetCollection<ProjectionLogEntry>($"{nameof(Basket)}ProjectionLog")
			.CountDocumentsAsync(FilterDefinition<ProjectionLogEntry>.Empty));

		await _persister.Add(_id, 4, "c");
		await _persister.Add(_id, 3, "b");

		Assert.Equal(["a", "b", "c"], (await _persister.Get(_id)).Items);
	}

	public sealed class Basket : IProjectionDocument
	{
		public Guid Id { get; set; }
		public DateTime UpdatedAt { get; set; }
		public long ProjectionVersion { get; set; }
		public DateTime RefoldedAt { get; set; }
		public List<string> Items { get; set; } = [];
		public string? Note { get; set; }
	}

	private sealed class BasketPersister(IMongoDatabase database)
		: ProjectionPersister<Basket>(database, NullLoggerFactory.Instance)
	{
		// The edit date comes from the event, so a redelivery carries the same one.
		private static DateTime EditDate(long revision) => new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc).AddMinutes(revision);

		protected override TimeSpan RefoldQuietPeriod => TimeSpan.Zero;

		protected override IReadOnlyCollection<string> UnprojectedFields => [nameof(Basket.Note)];

		public Task Create(Guid id, long revision)
			=> TryApply(id, revision, Builders<Basket>.Update.SetOnInsert(x => x.Items, []), upsert: true, EditDate(revision));

		public Task Add(Guid id, long revision, string item)
			=> TryApply(id, revision, Builders<Basket>.Update.Push(x => x.Items, item), upsert: false, EditDate(revision));

		public Task SetNoteDirectly(Guid id, string note)
			=> Collection.UpdateOneAsync(x => x.Id == id, Builders<Basket>.Update.Set(x => x.Note, note));

		public Task<Basket> Get(Guid id) => Collection.Find(x => x.Id == id).FirstAsync();
	}
}
