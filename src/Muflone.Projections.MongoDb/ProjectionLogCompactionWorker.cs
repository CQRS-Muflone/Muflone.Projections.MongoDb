#nullable enable
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Muflone.Persistence;
using System;
using System.Threading;
using System.Threading.Tasks;

namespace Muflone.Projections.MongoDb;

/// <summary>
/// Empties the projection log of the documents quiet for a day. A late write arrives within a few tens of
/// seconds: a day is a wide margin, and the log stays the last twenty-four hours instead of growing with
/// every event. It has to run in the process that projects, because the per-document lock that keeps it
/// apart from the writes is in memory.
/// </summary>
/// <example><c>services.AddHostedService&lt;ProjectionLogCompactionWorker&lt;Cart&gt;&gt;();</c></example>
public sealed class ProjectionLogCompactionWorker<T>(
	IServiceScopeFactory scopeFactory,
	ILogger<ProjectionLogCompactionWorker<T>> logger)
	: BackgroundService
	where T : class, IProjectionDocument
{
	private static readonly TimeSpan Interval = TimeSpan.FromHours(1);
	private static readonly TimeSpan QuietFor = TimeSpan.FromDays(1);

	protected override async Task ExecuteAsync(CancellationToken stoppingToken)
	{
		while (!stoppingToken.IsCancellationRequested)
		{
			try
			{
				using var scope = scopeFactory.CreateScope();
				await scope.ServiceProvider.GetRequiredService<IProjectionPersister<T>>()
					.CompactLogAsync(QuietFor, stoppingToken);
			}
			catch (OperationCanceledException)
			{
				break;
			}
			catch (Exception ex)
			{
				logger.LogError(ex,
					"[ProjectionLogCompactionWorker] Unexpected error while compacting the {Type} projection log",
					typeof(T).Name);
			}

			try
			{
				await Task.Delay(Interval, stoppingToken);
			}
			catch (OperationCanceledException)
			{
				break;
			}
		}
	}
}
