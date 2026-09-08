#nullable enable
using System;
using System.Collections.Generic;

namespace Muflone.Projections.MongoDb;

public sealed class ProjectionCoordinatorOptions
{
	/// <summary>How long the buffer waits before draining, to let nearby revisions arrive.</summary>
	public TimeSpan OrderingDebounce { get; init; } = TimeSpan.FromMilliseconds(100);

	/// <summary>
	/// How long to wait between attempts when a write was rejected because of a gap in the projection.
	/// The length of the list is the number of retries.
	/// </summary>
	public IReadOnlyList<TimeSpan> GapRetryDelays { get; init; } = new[]
	{
		TimeSpan.FromMilliseconds(150),
		TimeSpan.FromMilliseconds(400),
		TimeSpan.FromMilliseconds(1000)
	};
}
