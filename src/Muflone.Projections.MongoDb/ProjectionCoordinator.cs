#nullable enable
using Microsoft.Extensions.Logging;
using Muflone.Projections.MongoDb.Internal;
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace Muflone.Projections.MongoDb;

public sealed class ProjectionCoordinator : IProjectionCoordinator
{
	private readonly IReadOnlyList<TimeSpan> _gapRetryDelays;
	private readonly KeyedSemaphore<Guid> _locks = new();
	private readonly KeyedRevisionBuffer<Guid> _buffer;

	public ProjectionCoordinator(ProjectionCoordinatorOptions? options = null)
	{
		var settings = options ?? new ProjectionCoordinatorOptions();
		_gapRetryDelays = settings.GapRetryDelays;
		_buffer = new KeyedRevisionBuffer<Guid>(settings.OrderingDebounce);
	}

	public async Task<bool> ApplyAsync(ProjectionWrite write, CancellationToken ct)
	{
		if (write.Revision <= 0)
		{
			write.Logger.LogWarning(
				"[{ServiceName}.ApplyAsync] Invalid event revision {EventRevision} for Id={Id}",
				write.ProjectionName, write.Revision, write.Id);
			return false;
		}

		var appliedInOrder = await _buffer.EnqueueAsync(write.Id, write.Revision,
			() => ApplyUnderLockAsync(write, ct), ct);

		return appliedInOrder || await ResolveRejectionAsync(write, ct);
	}

	/// <summary>
	/// Why the write was rejected. The persister's version filter treats all three the same, but only one
	/// of them is recoverable by retrying, and only one of them is a loss.
	/// </summary>
	private async Task<bool> ResolveRejectionAsync(ProjectionWrite write, CancellationToken ct)
	{
		var storedVersion = await write.StoredVersion(ct);

		// The document does not exist yet: the event's causal predecessor - usually the creation of the
		// aggregate - is in flight on another queue. Retrying here, *outside* the ordering buffer, lets
		// it be enqueued and applied instead of being starved by our own loop.
		if (storedVersion is null)
			return await RetryAfterGapAsync(write, ct);

		// Same revision already applied: a broker redelivery, not a loss. An expected, quiet outcome, and
		// above all one without the retry ladder, which here would have nothing to recover.
		if (storedVersion == write.Revision)
		{
			write.Logger.LogDebug(
				"[{ServiceName}.ApplyAsync] Duplicate delivery ignored for Id={Id}, Revision={Revision}",
				write.ProjectionName, write.Id, write.Revision);
			return false;
		}

		// Overtaken: a later event of the same aggregate has already been projected. The version filter
		// will never let this one through, and retrying is useless by construction - the stored version
		// only grows. This is the one case where an event is genuinely lost, so it is logged at Error:
		// the document now diverges from the stream and has to be repaired.
		if (storedVersion > write.Revision)
		{
			write.Logger.LogError(
				"[{ServiceName}.ApplyAsync] Event overtaken and permanently lost for Id={Id}, Revision={Revision}, StoredVersion={StoredVersion}: the projection is out of sync with the aggregate stream",
				write.ProjectionName, write.Id, write.Revision, storedVersion);
			return false;
		}

		// The document is there and older than the event: the write can still succeed (a transient
		// conflict, or the predecessor landing between the failed attempt and this read).
		return await RetryAfterGapAsync(write, ct);
	}

	private async Task<bool> ApplyUnderLockAsync(ProjectionWrite write, CancellationToken ct)
	{
		using var _ = await _locks.AcquireAsync(write.Id, ct);
		return await write.Apply(ct);
	}

	private async Task<bool> RetryAfterGapAsync(ProjectionWrite write, CancellationToken ct)
	{
		foreach (var delay in _gapRetryDelays)
		{
			await Task.Delay(delay, ct);

			if (!await ApplyUnderLockAsync(write, ct)) continue;

			write.Logger.LogDebug(
				"[{ServiceName}.ApplyAsync] Update applied for Id={Id}, Revision={Revision} after retrying past a projection gap",
				write.ProjectionName, write.Id, write.Revision);
			return true;
		}

		write.Logger.LogError(
			"[{ServiceName}.ApplyAsync] Projection gap never closed for Id={Id}, Revision={Revision} after {Attempts} retries: the event is lost and the document is out of sync with the aggregate stream",
			write.ProjectionName, write.Id, write.Revision, _gapRetryDelays.Count);
		return false;
	}
}
