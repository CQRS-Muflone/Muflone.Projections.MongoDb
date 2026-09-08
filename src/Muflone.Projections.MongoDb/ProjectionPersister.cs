#nullable enable
using Microsoft.Extensions.Logging;
using MongoDB.Driver;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace Muflone.Projections.MongoDb;

/// <summary>
/// Writes a projection document under a version filter, so an out-of-order write is refused rather than
/// silently overwriting a newer one.
/// </summary>
public abstract class ProjectionPersister<T> : IProjectionPersister<T>
	where T : class, IProjectionDocument
{
	private readonly ILogger _logger;

	protected ProjectionPersister(IMongoDatabase database, ILoggerFactory loggerFactory)
	{
		Collection = database.GetCollection<T>(typeof(T).Name);
		_logger = loggerFactory.CreateLogger<ProjectionPersister<T>>();
	}

	protected IMongoCollection<T> Collection { get; }

	public Task<long?> GetProjectionVersionAsync(Guid id, CancellationToken ct = default)
		=> Collection
			.Find(Builders<T>.Filter.Eq(x => x.Id, id))
			.Project(x => (long?)x.ProjectionVersion)
			.FirstOrDefaultAsync(ct);

	public async Task<bool> TryApply(
		Guid id,
		long version,
		UpdateDefinition<T> updateDefinition,
		bool upsert,
		DateTime editDate,
		IEnumerable<ArrayFilterDefinition>? arrayFilters = null,
		CancellationToken ct = default)
	{
		var expectedVersion = version - 1;

		// On the very first event the document may not carry the field at all, so an absent version has
		// to count as zero; from then on the filter is "not already past this revision".
		var versionFilter = expectedVersion == 0
			? Builders<T>.Filter.Or(
				Builders<T>.Filter.Eq(x => x.ProjectionVersion, expectedVersion),
				Builders<T>.Filter.Exists(x => x.ProjectionVersion, false))
			: Builders<T>.Filter.Lte(x => x.ProjectionVersion, version);

		var filter = Builders<T>.Filter.And(Builders<T>.Filter.Eq(x => x.Id, id), versionFilter);

		var update = updateDefinition
			.Set(x => x.ProjectionVersion, version)
			.Set(x => x.UpdatedAt, editDate);

		var options = new UpdateOptions { IsUpsert = upsert };
		if (arrayFilters is not null)
			options.ArrayFilters = arrayFilters.ToList();

		var result = await Collection.UpdateOneAsync(filter, update, options, ct);
		var inserted = result.UpsertedId is not null;

		if (result.MatchedCount == 0 && !inserted)
		{
			_logger.LogWarning(
				"[ProjectionPersister.TryApply] Update rejected for Id={Id}, Expected={Expected}, New={New}",
				id, expectedVersion, version);
			return false;
		}

		_logger.LogDebug(
			"[ProjectionPersister.TryApply] Update applied for Id={Id}, Expected={Expected}, New={New}, Inserted={Inserted}",
			id, expectedVersion, version, inserted);
		return true;
	}

	/// <summary>
	/// The second phase of an update MongoDB cannot do in one operation (typically a <c>$pull</c> and a
	/// <c>$push</c> on the same path, which conflict). Filters on the id alone: the first phase already
	/// passed the version check and already wrote this <c>ProjectionVersion</c>, and both phases run
	/// under the same per-aggregate lock.
	/// </summary>
	/// <remarks>
	/// Repeating the version filter here would be stricter but not safer: if another process slipped
	/// between the phases, the second would fail and the document would keep only the first - for a
	/// remove-then-add that means an item removed and never written back, the opposite of what the event
	/// asked for.
	/// </remarks>
	protected async Task<bool> TryApplyCompletion(
		Guid id,
		long version,
		UpdateDefinition<T> updateDefinition,
		DateTime editDate,
		CancellationToken ct = default)
	{
		var update = updateDefinition
			.Set(x => x.ProjectionVersion, version)
			.Set(x => x.UpdatedAt, editDate);

		var result = await Collection.UpdateOneAsync(
			Builders<T>.Filter.Eq(x => x.Id, id), update, new UpdateOptions { IsUpsert = false }, ct);

		if (result.MatchedCount > 0)
			return true;

		_logger.LogError(
			"[ProjectionPersister.TryApplyCompletion] Second phase lost its document for Id={Id}, Version={Version}",
			id, version);
		return false;
	}
}
