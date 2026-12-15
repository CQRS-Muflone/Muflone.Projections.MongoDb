#nullable enable
using MongoDB.Bson;
using MongoDB.Bson.Serialization.Attributes;
using System;
using System.Security.Cryptography;

namespace Muflone.Projections.MongoDb;

/// <summary>
/// A projection write as it arrived, kept so it can be replayed. The read model document is always the
/// result of these entries applied in revision order: when an event arrives after a newer one, the
/// document is rebuilt from here instead of losing it.
/// </summary>
/// <remarks>
/// Property names are the stored field names and take part in the hash of <see cref="Id" />: renaming one
/// invalidates the logs already on disk.
/// </remarks>
public sealed class ProjectionLogEntry
{
	/// <summary>A Mongo update already rendered to BSON, with its <c>arrayFilters</c>.</summary>
	public const string UpdateKind = "update";

	/// <summary>
	/// The document as it was when its log was born. It sorts after every other entry of the same revision,
	/// because those are already inside it.
	/// </summary>
	public const string SnapshotKind = "snapshot";

	/// <summary>
	/// The identity of the write: document, revision and a hash of the content. A redelivery of the same
	/// event produces the same write, hence the same id, and the unique index recognises it.
	/// </summary>
	[BsonId]
	public string Id { get; set; } = string.Empty;

	[BsonGuidRepresentation(GuidRepresentation.Standard)]
	public Guid DocumentId { get; set; }

	public long Revision { get; set; }

	/// <summary>The arrival order among the writes of the same revision, which has to be respected.</summary>
	public long Sequence { get; set; }

	/// <summary><see cref="UpdateKind" />, <see cref="SnapshotKind" /> or the name of a computed write.</summary>
	public string Kind { get; set; } = UpdateKind;

	[BsonIgnoreIfNull]
	public BsonValue? Update { get; set; }

	[BsonIgnoreIfNull]
	public BsonArray? ArrayFilters { get; set; }

	public bool Upsert { get; set; }

	/// <summary>The document snapshot, or the input of a computed write.</summary>
	[BsonIgnoreIfNull]
	public BsonDocument? Document { get; set; }

	public DateTime EditDate { get; set; }

	/// <summary>When the entry entered the log: it says how long the document has been quiet.</summary>
	public DateTime LoggedAt { get; set; } = DateTime.UtcNow;

	public static ProjectionLogEntry ForUpdate(
		Guid documentId, long revision, BsonValue update, BsonArray? arrayFilters, bool upsert, DateTime editDate)
		=> Create(documentId, revision, UpdateKind, update, arrayFilters, upsert, null, editDate);

	public static ProjectionLogEntry ForComputed(
		Guid documentId, long revision, string kind, BsonDocument input, DateTime editDate)
		=> Create(documentId, revision, kind, null, null, false, input, editDate);

	public static ProjectionLogEntry ForSnapshot(Guid documentId, long revision, BsonDocument document)
		=> new()
		{
			Id = $"{documentId:N}:{revision}:{SnapshotKind}",
			DocumentId = documentId,
			Revision = revision,
			Sequence = long.MaxValue,
			Kind = SnapshotKind,
			Document = document
		};

	/// <summary>Whether this entry comes after <paramref name="latest" />, i.e. can be applied as it is.</summary>
	public bool FollowsInOrder(ProjectionLogEntry latest)
		=> Revision > latest.Revision || (Revision == latest.Revision && Sequence > latest.Sequence);

	private static ProjectionLogEntry Create(
		Guid documentId,
		long revision,
		string kind,
		BsonValue? update,
		BsonArray? arrayFilters,
		bool upsert,
		BsonDocument? document,
		DateTime editDate)
	{
		var content = new BsonDocument
		{
			{ nameof(Kind), kind },
			{ nameof(Update), update ?? BsonNull.Value },
			{ nameof(ArrayFilters), (BsonValue?)arrayFilters ?? BsonNull.Value },
			{ nameof(Upsert), upsert },
			{ nameof(Document), (BsonValue?)document ?? BsonNull.Value }
		};
		var hash = Convert.ToHexString(SHA256.HashData(content.ToBson()))[..32];

		return new ProjectionLogEntry
		{
			Id = $"{documentId:N}:{revision}:{hash}",
			DocumentId = documentId,
			Revision = revision,
			Kind = kind,
			Update = update,
			ArrayFilters = arrayFilters,
			Upsert = upsert,
			Document = document,
			EditDate = editDate
		};
	}
}
