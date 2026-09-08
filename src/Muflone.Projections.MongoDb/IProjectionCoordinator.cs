#nullable enable
using System.Threading;
using System.Threading.Tasks;

namespace Muflone.Projections.MongoDb;

/// <summary>
/// Orders, serialises and retries projection writes.
/// </summary>
/// <remarks>
/// Register it as a singleton. Its per-aggregate structures are the only thing stopping two events of
/// the same stream, consumed by different read models, from overtaking each other.
/// </remarks>
public interface IProjectionCoordinator
{
	Task<bool> ApplyAsync(ProjectionWrite write, CancellationToken ct);
}
