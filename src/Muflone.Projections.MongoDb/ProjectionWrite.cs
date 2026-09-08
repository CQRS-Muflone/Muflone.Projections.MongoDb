#nullable enable
using Microsoft.Extensions.Logging;
using System;
using System.Threading;
using System.Threading.Tasks;

namespace Muflone.Projections.MongoDb;

/// <summary>
/// One projection write, with everything the coordinator needs to order it, serialise it per aggregate
/// and classify its rejection.
/// </summary>
/// <param name="Id">The aggregate the write belongs to: the key for both the ordering and the lock.</param>
/// <param name="Revision">The event's revision in the stream. Must be positive.</param>
/// <param name="Apply">The write itself. Returns <c>false</c> if the version filter rejected it.</param>
/// <param name="StoredVersion">The <c>ProjectionVersion</c> on the document, or <c>null</c> if there is none.</param>
/// <param name="Logger">
/// The caller's logger, not the coordinator's: the coordinator logs on behalf of a read model, and the
/// category has to stay the one production log filters are written against.
/// </param>
/// <param name="ProjectionName">Name of the read model, for the message prefix.</param>
public sealed record ProjectionWrite(
	Guid Id,
	long Revision,
	Func<CancellationToken, Task<bool>> Apply,
	Func<CancellationToken, Task<long?>> StoredVersion,
	ILogger Logger,
	string ProjectionName);
