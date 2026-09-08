using Microsoft.Extensions.Logging.Abstractions;
using System;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace Muflone.Projections.MongoDb.Tests;

public class ProjectionCoordinatorTests
{
	private readonly ProjectionCoordinator _coordinator = new();

	[Fact]
	public async Task WhenTheFirstAttemptSucceeds_DoesNotRetry()
	{
		var attempts = 0;

		Assert.True(await Apply(revision: 1, storedVersion: null, apply: () => ++attempts > 0));
		Assert.Equal(1, attempts);
	}

	[Fact]
	public async Task WhenThePredecessorLandsDuringTheRetries_EventuallyApplies()
	{
		// The event whose causal predecessor is still in flight on another queue.
		var attempts = 0;

		Assert.True(await Apply(revision: 2, storedVersion: null, apply: () => ++attempts >= 2));
		Assert.Equal(2, attempts);
	}

	[Fact]
	public async Task WhenThePredecessorNeverLands_GivesUpAfterTheLadder()
	{
		var attempts = 0;

		Assert.False(await Apply(revision: 3, storedVersion: null, apply: () => { attempts++; return false; }));
		// One attempt through the ordering buffer, then one per configured delay.
		Assert.Equal(4, attempts);
	}

	[Fact]
	public async Task WhenTheSameRevisionIsAlreadyStored_DoesNotRetryTheDuplicate()
	{
		// A broker redelivery: nothing to recover, so the ladder would be three failures' worth of time.
		var attempts = 0;

		Assert.False(await Apply(revision: 5, storedVersion: 5, apply: () => { attempts++; return false; }));
		Assert.Equal(1, attempts);
	}

	[Fact]
	public async Task WhenANewerRevisionIsAlreadyStored_DoesNotRetryTheOvertakenEvent()
	{
		// The stored version only grows, so retrying is useless by construction.
		var attempts = 0;

		Assert.False(await Apply(revision: 5, storedVersion: 99, apply: () => { attempts++; return false; }));
		Assert.Equal(1, attempts);
	}

	[Fact]
	public async Task WhenTheStoredVersionIsOlder_StillRetries()
	{
		var attempts = 0;

		Assert.True(await Apply(revision: 5, storedVersion: 4, apply: () => ++attempts >= 2));
		Assert.Equal(2, attempts);
	}

	[Theory]
	[InlineData(0)]
	[InlineData(-1)]
	public async Task WhenTheRevisionIsNotPositive_NeverTouchesTheDocument(long revision)
	{
		var attempts = 0;

		Assert.False(await Apply(revision, storedVersion: null, apply: () => { attempts++; return true; }));
		Assert.Equal(0, attempts);
	}

	[Fact]
	public async Task RetryDelaysAreConfigurable()
	{
		var coordinator = new ProjectionCoordinator(new ProjectionCoordinatorOptions
		{
			OrderingDebounce = TimeSpan.Zero,
			GapRetryDelays = new[] { TimeSpan.Zero }
		});
		var attempts = 0;

		await coordinator.ApplyAsync(Write(1, null, () => { attempts++; return false; }), CancellationToken.None);

		// One through the buffer plus the single configured retry.
		Assert.Equal(2, attempts);
	}

	private Task<bool> Apply(long revision, long? storedVersion, Func<bool> apply)
		=> _coordinator.ApplyAsync(Write(revision, storedVersion, apply), CancellationToken.None);

	private static ProjectionWrite Write(long revision, long? storedVersion, Func<bool> apply)
		=> new(
			Guid.NewGuid(),
			revision,
			_ => Task.FromResult(apply()),
			_ => Task.FromResult(storedVersion),
			NullLogger.Instance,
			"TestReadModel");
}
