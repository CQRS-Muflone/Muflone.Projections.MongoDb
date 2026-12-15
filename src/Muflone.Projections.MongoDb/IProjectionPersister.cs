#nullable enable
using MongoDB.Driver;
using Muflone.Persistence;
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace Muflone.Projections.MongoDb;

public interface IProjectionPersister<T> where T : class, IProjectionDocument
{
	/// <summary>
	/// Logs the write and brings it onto the document, whatever the order it arrived in. Returns <c>true</c>
	/// once logged: a write for a document that does not exist yet waits in the log for its creation, and
	/// a late one is already inside the rebuilt document.
	/// </summary>
	Task<bool> TryApply(
		Guid id,
		long version,
		UpdateDefinition<T> updateDefinition,
		bool upsert,
		DateTime editDate,
		IEnumerable<ArrayFilterDefinition>? arrayFilters = null,
		CancellationToken ct = default);

	/// <summary>Empties the log of the documents with no writes for at least <paramref name="quietFor" />.</summary>
	Task<int> CompactLogAsync(TimeSpan quietFor, CancellationToken ct = default);
}
