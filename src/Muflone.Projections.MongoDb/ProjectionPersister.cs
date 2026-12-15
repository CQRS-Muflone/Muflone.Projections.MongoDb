#nullable enable
using Microsoft.Extensions.Logging;
using MongoDB.Bson;
using MongoDB.Bson.Serialization;
using MongoDB.Driver;
using Muflone.Persistence;
using Muflone.Projections.MongoDb.Internal;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace Muflone.Projections.MongoDb;

/// <summary>
/// A per-aggregate read model that stays equal to the stream whatever the order its events arrive in.
/// </summary>
/// <remarks>
/// <para>
/// Every event travels on its own queue, so the arrival order is not the stream order. Every write is
/// logged (<see cref="ProjectionLogEntry" />) before it touches the document: if it is the most recent
/// one logged it is applied as it is, otherwise the document is rebuilt by replaying the log in revision
/// order on a copy, and the copy replaces it. By construction the result is that of the events applied in
/// order, for any update: even those that depend on what is already there, like a <c>$push</c> or an
/// array rewritten whole. An event that arrived before the document was created stays logged, and the
/// creation picks it up.
/// </para>
/// <para>
/// The writes of one document are serialised by an in-memory lock: this holds only while the projections
/// of a read model run in a single process.
/// </para>
/// </remarks>
public abstract class ProjectionPersister<T> : IProjectionPersister<T>
	where T : class, IProjectionDocument
{
	// ponytail: in-memory lock, holds while the projection runs in one process; several instances need a
	// distributed lock per document.
	private static readonly KeyedSemaphore<Guid> Locks = new();
	private static readonly ConcurrentDictionary<Guid, PendingRefold> PendingRefolds = new();
	private static readonly ConcurrentDictionary<Guid, Task> ScheduledRefolds = new();
	private static long _lastSequence;
	private static Task? _logIndex;
	private static Task? _recovery;

	private const string RequestedField = "Requested";

	private readonly ILogger _logger;

	protected ProjectionPersister(IMongoDatabase database, ILoggerFactory loggerFactory)
	{
		Collection = database.GetCollection<T>(typeof(T).Name);
		_logger = loggerFactory.CreateLogger<ProjectionPersister<T>>();
	}

	protected IMongoCollection<T> Collection { get; }

	private string CollectionName => Collection.CollectionNamespace.CollectionName;

	private IMongoCollection<BsonDocument> Documents => Collection.Database.GetCollection<BsonDocument>(CollectionName);

	private IMongoCollection<ProjectionLogEntry> Log =>
		Collection.Database.GetCollection<ProjectionLogEntry>($"{CollectionName}ProjectionLog");

	private IMongoCollection<BsonDocument> Refolds =>
		Collection.Database.GetCollection<BsonDocument>($"{CollectionName}ProjectionRefold");

	private IMongoCollection<BsonDocument> Pending =>
		Collection.Database.GetCollection<BsonDocument>($"{CollectionName}ProjectionPending");

	/// <summary>
	/// How long to wait after the last late write before rebuilding. Within a wave of a bulk command the late
	/// writes of the same document are a few tens of milliseconds apart. Zero rebuilds at once, on every write.
	/// </summary>
	protected virtual TimeSpan RefoldQuietPeriod => TimeSpan.FromMilliseconds(500);

	/// <summary>
	/// The longest a late write waits to enter the document: the waves of a bulk command go on for tens of
	/// seconds, and the document does not stay behind for all of them.
	/// </summary>
	protected virtual TimeSpan RefoldMaxDelay => TimeSpan.FromSeconds(2);

	/// <summary>
	/// The document fields that do not come from events but that someone else writes directly. A rebuild takes
	/// them from the document as it is at that moment, instead of bringing them back to what the log says.
	/// </summary>
	protected virtual IReadOnlyCollection<string> UnprojectedFields => Array.Empty<string>();

	public Task<bool> TryApply(
		Guid id,
		long version,
		UpdateDefinition<T> updateDefinition,
		bool upsert,
		DateTime editDate,
		IEnumerable<ArrayFilterDefinition>? arrayFilters = null,
		CancellationToken ct = default)
	{
		var entry = ProjectionLogEntry.ForUpdate(
			id,
			version,
			RenderStamped(updateDefinition, version, editDate),
			arrayFilters is null ? null : new BsonArray(arrayFilters.Select(Render)),
			upsert,
			editDate);

		return ProjectAsync(entry, ct);
	}

	/// <summary>
	/// A write computed by reading the document. Its input is logged, not the update: a rebuild recomputes it
	/// on the state the document has at that revision, not on the one it had when the event arrived.
	/// </summary>
	protected Task<bool> TryApplyComputed(
		Guid id,
		long version,
		string kind,
		BsonDocument input,
		DateTime editDate,
		CancellationToken ct = default)
		=> ProjectAsync(ProjectionLogEntry.ForComputed(id, version, kind, input, editDate), ct);

	/// <summary>
	/// The update of a write logged with <see cref="TryApplyComputed" />, computed on the document as it is
	/// now. <c>null</c> when there is nothing to write.
	/// </summary>
	protected virtual UpdateDefinition<T>? ComputeUpdate(string kind, T document, BsonDocument input)
		=> throw new NotSupportedException($"{GetType().Name} does not compute '{kind}' writes");

	private async Task<bool> ProjectAsync(ProjectionLogEntry entry, CancellationToken ct)
	{
		await EnsureLogIndexAsync(Log);
		await EnsureRecoveryAsync();

		using var _ = await Locks.AcquireAsync(entry.DocumentId, ct);

		var latest = await LatestEntryAsync(entry.DocumentId, ct)
		             ?? await SnapshotExistingDocumentAsync(entry.DocumentId, ct);
		entry.Sequence = NextSequence();

		if (!await TryLogAsync(entry, ct))
		{
			// The same write is already logged: a redelivery. Usually it is already in the document, but not
			// if the process stopped between logging and updating - and rebuilding is cheap and right either way.
			_logger.LogDebug(
				"[ProjectionPersister.TryApply] Redelivered write for Id={Id}, Revision={Revision}: refolding",
				entry.DocumentId, entry.Revision);
			await RequestRefoldAsync(entry.DocumentId, ct);
			return true;
		}

		// With a rebuild already booked even an in-order write waits for it: applied now, on a document still
		// missing the late write, it would make it differ from the stream instead of just lag behind.
		if ((latest is not null && !entry.FollowsInOrder(latest)) || PendingRefolds.ContainsKey(entry.DocumentId))
		{
			await RequestRefoldAsync(entry.DocumentId, ct);
			return true;
		}

		// If the update fails the entry stays logged: the next rebuild recovers a transient error, and skips
		// one the server always refuses.
		await ReplayAsync(Documents, entry, ct);
		return true;
	}

	/// <summary>
	/// Has the document rebuilt. The late writes of a command touching many rows arrive in waves, one per
	/// queue, and rebuilding on each replays the whole log every time: the rebuild is booked, and done once
	/// when the late writes stop arriving. The booking is also stored on Mongo, so a restart does not lose it.
	/// </summary>
	private async Task RequestRefoldAsync(Guid id, CancellationToken ct)
	{
		// A document that does not exist yet is rebuilt at once: the creation events almost always arrive out
		// of order, and waiting for the batching would keep it invisible for up to RefoldMaxDelay to whoever
		// just created it and looks for it straight away.
		if (RefoldQuietPeriod <= TimeSpan.Zero || !await Documents.Find(IdFilter(id)).AnyAsync(ct))
		{
			await RefoldAsync(id, ct);
			return;
		}

		await Pending.UpdateOneAsync(IdFilter(id),
			Builders<BsonDocument>.Update.Max(RequestedField, NextSequence()),
			new UpdateOptions { IsUpsert = true }, ct);
		ScheduleRefold(id);
	}

	private void ScheduleRefold(Guid id)
	{
		while (true)
		{
			var pending = PendingRefolds.GetOrAdd(id, _ => new PendingRefold(Environment.TickCount64));
			if (!pending.Touch(Environment.TickCount64))
			{
				// It is already starting and about to leave the map: the next round books a new one.
				Thread.Yield();
				continue;
			}

			if (pending.TryStart())
			{
				ScheduledRefolds[id] = pending.Done.Task;
				_ = RunScheduledRefoldAsync(id, pending);
			}

			return;
		}
	}

	private async Task RunScheduledRefoldAsync(Guid id, PendingRefold pending)
	{
		try
		{
			while (!pending.TryFire(Environment.TickCount64, RefoldQuietPeriod, RefoldMaxDelay, out var wait))
				await Task.Delay(wait);

			PendingRefolds.TryRemove(new KeyValuePair<Guid, PendingRefold>(id, pending));

			using var _ = await Locks.AcquireAsync(id);
			// Everything booked so far is already in the log, and the rebuild reads it afterwards: the booking
			// on Mongo is deleted only if nobody renewed it in the meantime.
			var firedAt = NextSequence();
			await RefoldAsync(id, CancellationToken.None);
			await Pending.DeleteOneAsync(Builders<BsonDocument>.Filter.And(
				IdFilter(id), Builders<BsonDocument>.Filter.Lte(RequestedField, firedAt)));
		}
		catch (Exception ex)
		{
			// The booking stays on Mongo: the next start picks it up, or the next late write of the same document.
			_logger.LogError(ex, "[ProjectionPersister.Refold] Scheduled refold failed for Id={Id} of {Collection}",
				id, CollectionName);
		}
		finally
		{
			ScheduledRefolds.TryRemove(new KeyValuePair<Guid, Task>(id, pending.Done.Task));
			pending.Done.TrySetResult();
		}
	}

	/// <summary>The rebuilds booked by a process that stopped before doing them.</summary>
	private async Task RecoverPendingRefoldsAsync()
	{
		var ids = await Pending.Find(FilterDefinition<BsonDocument>.Empty)
			.Project(Builders<BsonDocument>.Projection.Include("_id"))
			.ToListAsync();

		foreach (var document in ids)
			ScheduleRefold(document["_id"].AsBsonBinaryData.ToGuid(GuidRepresentation.Standard));

		if (ids.Count > 0)
			_logger.LogInformation("[ProjectionPersister.Refold] Resumed {Count} refolds of {Collection} left pending",
				ids.Count, CollectionName);
	}

	/// <summary>
	/// Completes when the document has no more rebuilds booked: for whoever has to read it right after
	/// writing it, such as tests.
	/// </summary>
	protected static async Task WhenRefoldedAsync(Guid id)
	{
		while (ScheduledRefolds.TryGetValue(id, out var refold))
			await refold;
	}

	/// <summary>
	/// Empties the log of the documents quiet for at least <paramref name="quietFor" />. The log is needed only
	/// while a late write can arrive; after that the document already holds everything, and on the next write
	/// the log restarts from a snapshot of it. The log of a document is deleted all at once, never halfway: a
	/// rebuild from a log without the creation would give a maimed document.
	/// </summary>
	public async Task<int> CompactLogAsync(TimeSpan quietFor, CancellationToken ct = default)
	{
		var cutoff = DateTime.UtcNow - quietFor;
		// ponytail: scans the whole log on every run; an index on LoggedAt if it gets slow.
		var candidates = await Log.Aggregate()
			.Group(e => e.DocumentId, g => new { Id = g.Key, LastLoggedAt = g.Max(e => e.LoggedAt) })
			.Match(g => g.LastLoggedAt < cutoff)
			.Project(g => g.Id)
			.ToListAsync(ct);

		var compacted = 0;
		var entries = 0L;
		foreach (var id in candidates)
		{
			using var _ = await Locks.AcquireAsync(id, ct);
			// Under the lock the document is that of its log, unless a rebuild is still to be done: that one
			// needs the log, and the document stays as it is until the next run.
			if (PendingRefolds.ContainsKey(id)
			    || await Pending.Find(IdFilter(id)).AnyAsync(ct)
			    || await Log.Find(e => e.DocumentId == id && e.LoggedAt >= cutoff).AnyAsync(ct))
				continue;

			entries += (await Log.DeleteManyAsync(e => e.DocumentId == id, ct)).DeletedCount;
			compacted++;
		}

		_logger.LogInformation(
			"[ProjectionPersister.Compact] Emptied the log of {Count} documents of {Collection} quiet since {Cutoff}: {Entries} entries removed",
			compacted, CollectionName, cutoff, entries);
		return compacted;
	}

	private async Task RefoldAsync(Guid id, CancellationToken ct)
	{
		var entries = await Log
			.Find(e => e.DocumentId == id)
			.SortBy(e => e.Revision)
			.ThenBy(e => e.Sequence)
			.ToListAsync(ct);

		var filter = IdFilter(id);
		await Refolds.DeleteOneAsync(filter, ct);

		foreach (var entry in entries)
		{
			try
			{
				await ReplayAsync(Refolds, entry, ct);
			}
			catch (Exception ex) when (ex is not OperationCanceledException)
			{
				// It fails again as it failed the first time: the in-order document would not have had it.
				_logger.LogError(ex,
					"[ProjectionPersister.Refold] Write {EntryId} skipped while refolding Id={Id}",
					entry.Id, id);
			}
		}

		var rebuilt = await Refolds.Find(filter).FirstOrDefaultAsync(ct);
		if (rebuilt is not null)
		{
			// The rebuilt document has the revision and edit date of the most recent event, the same as before:
			// without a mark of its own, whoever waits for a change would not see the event that got back in.
			rebuilt[nameof(IProjectionDocument.RefoldedAt)] = DateTime.UtcNow;
			await Documents.UpdateOneAsync(filter, ReplaceKeepingUnprojectedFields(rebuilt),
				new UpdateOptions { IsUpsert = true }, ct);
		}

		await Refolds.DeleteOneAsync(filter, ct);

		_logger.LogInformation(
			"[ProjectionPersister.Refold] Rebuilt Id={Id} of {Collection} from {Count} writes",
			id, CollectionName, entries.Count);
	}

	private async Task ReplayAsync(IMongoCollection<BsonDocument> target, ProjectionLogEntry entry, CancellationToken ct)
	{
		var filter = IdFilter(entry.DocumentId);

		switch (entry.Kind)
		{
			case ProjectionLogEntry.SnapshotKind:
				await target.ReplaceOneAsync(filter, entry.Document!, new ReplaceOptions { IsUpsert = true }, ct);
				return;

			case ProjectionLogEntry.UpdateKind:
				await target.UpdateOneAsync(filter, ToUpdate(entry.Update!), new UpdateOptions
				{
					IsUpsert = entry.Upsert,
					ArrayFilters = entry.ArrayFilters?
						.Select(f => (ArrayFilterDefinition)new BsonDocumentArrayFilterDefinition<BsonDocument>(f.AsBsonDocument))
						.ToList()
				}, ct);
				return;

			default:
				var current = await target.Find(filter).FirstOrDefaultAsync(ct);
				if (current is null)
					return;

				var update = ComputeUpdate(entry.Kind, BsonSerializer.Deserialize<T>(current), entry.Document!);
				if (update is null)
					return;

				await target.UpdateOneAsync(filter, ToUpdate(RenderStamped(update, entry.Revision, entry.EditDate)),
					cancellationToken: ct);
				return;
		}
	}

	private async Task<ProjectionLogEntry?> LatestEntryAsync(Guid id, CancellationToken ct)
		=> await Log
			.Find(e => e.DocumentId == id)
			.SortByDescending(e => e.Revision)
			.ThenByDescending(e => e.Sequence)
			.Limit(1)
			.FirstOrDefaultAsync(ct);

	/// <summary>
	/// A document born before its log has no entries: its snapshot becomes the point a rebuild starts from.
	/// Events older than the snapshot are either already inside it, or were lost before the log existed.
	/// </summary>
	private async Task<ProjectionLogEntry?> SnapshotExistingDocumentAsync(Guid id, CancellationToken ct)
	{
		var current = await Documents.Find(IdFilter(id)).FirstOrDefaultAsync(ct);
		if (current is null)
			return null;

		var revision = current.GetValue(nameof(IProjectionDocument.ProjectionVersion), 0L).ToInt64();
		var snapshot = ProjectionLogEntry.ForSnapshot(id, revision, current);
		await Log.InsertOneAsync(snapshot, cancellationToken: ct);
		return snapshot;
	}

	private async Task<bool> TryLogAsync(ProjectionLogEntry entry, CancellationToken ct)
	{
		try
		{
			await Log.InsertOneAsync(entry, cancellationToken: ct);
			return true;
		}
		catch (MongoWriteException ex) when (ex.WriteError.Category == ServerErrorCategory.DuplicateKey)
		{
			return false;
		}
	}

	private Task EnsureRecoveryAsync() => EnsureRecoveryAsync(RecoverPendingRefoldsAsync);

	private static async Task EnsureRecoveryAsync(Func<Task> recover)
	{
		try
		{
			await (_recovery ??= recover());
		}
		catch
		{
			_recovery = null;
			throw;
		}
	}

	private static async Task EnsureLogIndexAsync(IMongoCollection<ProjectionLogEntry> log)
	{
		try
		{
			await (_logIndex ??= log.Indexes.CreateOneAsync(new CreateIndexModel<ProjectionLogEntry>(
				Builders<ProjectionLogEntry>.IndexKeys
					.Ascending(e => e.DocumentId)
					.Ascending(e => e.Revision)
					.Ascending(e => e.Sequence),
				new CreateIndexOptions { Name = "ix_projectionlog_document_revision_sequence" })));
		}
		catch
		{
			_logIndex = null;
			throw;
		}
	}

	/// <summary>
	/// The rebuilt document in place of the current one, in a single operation, with the fields that do not
	/// come from events read from the current document at the very moment of the replacement.
	/// </summary>
	private PipelineUpdateDefinition<BsonDocument> ReplaceKeepingUnprojectedFields(BsonDocument rebuilt)
	{
		var current = new BsonDocument(UnprojectedFields.Select(field => new BsonElement(field, "$" + field)));
		var stage = new BsonDocument("$replaceWith", new BsonDocument("$mergeObjects", new BsonArray
		{
			new BsonDocument("$literal", rebuilt),
			current
		}));

		return new PipelineUpdateDefinition<BsonDocument>(
			new BsonDocumentStagePipelineDefinition<BsonDocument, BsonDocument>(new[] { stage }));
	}

	/// <summary>
	/// The update with version and edit date. A pipeline does not combine with an operator update, so there
	/// the two are written by a trailing <c>$set</c> stage.
	/// </summary>
	private BsonValue RenderStamped(UpdateDefinition<T> update, long version, DateTime editDate)
	{
		var stamp = Builders<T>.Update
			.Set(x => x.ProjectionVersion, version)
			.Set(x => x.UpdatedAt, editDate);

		var rendered = Render(update);
		return rendered is BsonArray pipeline
			? new BsonArray(pipeline.Append(Render(stamp)))
			: Render(Builders<T>.Update.Combine(update, stamp));
	}

	private BsonValue Render(UpdateDefinition<T> update)
		=> update.Render(new RenderArgs<T>(Collection.DocumentSerializer, Collection.Settings.SerializerRegistry));

	private BsonDocument Render(ArrayFilterDefinition filter)
		=> filter.Render(Collection.Settings.SerializerRegistry.GetSerializer(filter.ItemType),
			Collection.Settings.SerializerRegistry);

	private static UpdateDefinition<BsonDocument> ToUpdate(BsonValue update)
		=> update is BsonArray pipeline
			? new PipelineUpdateDefinition<BsonDocument>(
				new BsonDocumentStagePipelineDefinition<BsonDocument, BsonDocument>(pipeline.Select(stage => stage.AsBsonDocument)))
			: new BsonDocumentUpdateDefinition<BsonDocument>(update.AsBsonDocument);

	private static FilterDefinition<BsonDocument> IdFilter(Guid id)
		=> Builders<BsonDocument>.Filter.Eq("_id", new BsonBinaryData(id, GuidRepresentation.Standard));

	/// <summary>Increasing even between two writes in the same tick, and across restarts.</summary>
	private static long NextSequence()
	{
		while (true)
		{
			var last = Interlocked.Read(ref _lastSequence);
			var next = Math.Max(DateTime.UtcNow.Ticks, last + 1);
			if (Interlocked.CompareExchange(ref _lastSequence, next, last) == last)
				return next;
		}
	}

	/// <summary>
	/// A booked rebuild: it starts when the late writes stop arriving for <see cref="RefoldQuietPeriod" />,
	/// or at the latest <see cref="RefoldMaxDelay" /> after the first.
	/// </summary>
	private sealed class PendingRefold(long firstRequestAt)
	{
		private readonly object _gate = new();
		private readonly long _firstRequestAt = firstRequestAt;
		private long _lastRequestAt = firstRequestAt;
		private bool _started;
		private bool _fired;

		public TaskCompletionSource Done { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

		/// <summary>Postpones the start; <c>false</c> if it already started and would not see the write.</summary>
		public bool Touch(long now)
		{
			lock (_gate)
			{
				if (_fired)
					return false;
				_lastRequestAt = now;
				return true;
			}
		}

		public bool TryStart()
		{
			lock (_gate)
			{
				if (_started)
					return false;
				_started = true;
				return true;
			}
		}

		public bool TryFire(long now, TimeSpan quietPeriod, TimeSpan maxDelay, out TimeSpan wait)
		{
			lock (_gate)
			{
				var due = Math.Min(_lastRequestAt + (long)quietPeriod.TotalMilliseconds,
					_firstRequestAt + (long)maxDelay.TotalMilliseconds);
				wait = TimeSpan.FromMilliseconds(Math.Max(due - now, 0));
				if (wait > TimeSpan.Zero)
					return false;
				_fired = true;
				return true;
			}
		}
	}
}
