#nullable enable
namespace Muflone.Projections.MongoDb;

/// <summary>
/// What a document must expose for its projection to be written safely.
/// </summary>
/// <remarks>
/// <see cref="ProjectionVersion" /> is the whole point: it is the stream revision of the last event
/// applied, and it is what lets a write be rejected because a newer one already landed. Without it two
/// events of the same aggregate, consumed off different queues, overwrite each other and the last one
/// to arrive wins - which is not the last one that happened.
/// </remarks>
public interface IProjectionDocument
{
	System.Guid Id { get; set; }

	System.DateTime UpdatedAt { get; set; }

	long ProjectionVersion { get; set; }
}
