#nullable enable
using MongoDB.Driver;
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace Muflone.Projections.MongoDb;

public interface IProjectionPersister<T> where T : class, IProjectionDocument
{
	/// <summary>The version on the document, or <c>null</c> if the document does not exist.</summary>
	Task<long?> GetProjectionVersionAsync(Guid id, CancellationToken ct = default);

	/// <summary>
	/// Applies the update only if the document has not already moved past <paramref name="version" />.
	/// Returns <c>false</c> when the filter rejected it.
	/// </summary>
	Task<bool> TryApply(
		Guid id,
		long version,
		UpdateDefinition<T> updateDefinition,
		bool upsert,
		DateTime editDate,
		IEnumerable<ArrayFilterDefinition>? arrayFilters = null,
		CancellationToken ct = default);
}
