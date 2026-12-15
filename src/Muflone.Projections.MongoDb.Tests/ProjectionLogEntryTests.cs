using MongoDB.Bson;

namespace Muflone.Projections.MongoDb.Tests;

public class ProjectionLogEntryTests
{
	private static readonly Guid DocumentId = Guid.NewGuid();
	private static readonly BsonDocument Push = new("$push", new BsonDocument("Items", "a"));

	[Fact]
	public void TheSameWriteDeliveredTwice_HasTheSameId()
	{
		var first = ProjectionLogEntry.ForUpdate(DocumentId, 2, Push, null, false, DateTime.UtcNow);
		var redelivered = ProjectionLogEntry.ForUpdate(DocumentId, 2, Push.DeepClone(), null, false, DateTime.UtcNow.AddSeconds(5));

		Assert.Equal(first.Id, redelivered.Id);
	}

	[Fact]
	public void ADifferentWriteOfTheSameRevision_HasAnotherId()
	{
		var first = ProjectionLogEntry.ForUpdate(DocumentId, 2, Push, null, false, DateTime.UtcNow);
		var other = ProjectionLogEntry.ForUpdate(DocumentId, 2, new BsonDocument("$push", new BsonDocument("Items", "b")),
			null, false, DateTime.UtcNow);

		Assert.NotEqual(first.Id, other.Id);
	}

	[Fact]
	public void FollowsInOrder_ComparesRevisionThenSequence()
	{
		var latest = Entry(revision: 3, sequence: 10);

		Assert.True(Entry(4, 1).FollowsInOrder(latest));
		Assert.True(Entry(3, 11).FollowsInOrder(latest));
		Assert.False(Entry(3, 9).FollowsInOrder(latest));
		Assert.False(Entry(2, 99).FollowsInOrder(latest));
	}

	[Fact]
	public void ASnapshot_SortsAfterEveryWriteOfItsRevision()
	{
		var snapshot = ProjectionLogEntry.ForSnapshot(DocumentId, 3, new BsonDocument());

		Assert.False(Entry(3, long.MaxValue - 1).FollowsInOrder(snapshot));
		Assert.True(Entry(4, 1).FollowsInOrder(snapshot));
	}

	private static ProjectionLogEntry Entry(long revision, long sequence)
	{
		var entry = ProjectionLogEntry.ForUpdate(DocumentId, revision, Push, null, false, DateTime.UtcNow);
		entry.Sequence = sequence;
		return entry;
	}
}
