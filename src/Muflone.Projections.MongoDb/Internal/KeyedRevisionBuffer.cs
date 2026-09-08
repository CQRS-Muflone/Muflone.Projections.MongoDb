#nullable enable
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace Muflone.Projections.MongoDb.Internal;

internal sealed class KeyedRevisionBuffer<TKey>(TimeSpan debounce)
    where TKey : notnull
{
    private readonly ConcurrentDictionary<TKey, BufferState> _buffers = new();

    public Task<T> EnqueueAsync<T>(TKey key, long revision, Func<Task<T>> action, CancellationToken ct = default)
    {
        if (ct.IsCancellationRequested)
            return Task.FromCanceled<T>(ct);

        var state = _buffers.GetOrAdd(key, _ => new BufferState());
        var tcs = new TaskCompletionSource<T>(TaskCreationOptions.RunContinuationsAsynchronously);

        lock (state.Gate)
        {
            if (!state.Items.TryGetValue(revision, out var queue))
            {
                queue = new Queue<IWorkItem>();
                state.Items[revision] = queue;
            }

            queue.Enqueue(new WorkItem<T>(action, tcs, ct));

            if (state.Processing) return tcs.Task;
            
            state.Processing = true;
            _ = Task.Run(() => ProcessAsync(key, state), ct);
        }

        return tcs.Task;
    }

    private async Task ProcessAsync(TKey key, BufferState state)
    {
        if (debounce > TimeSpan.Zero)
            await Task.Delay(debounce);

        while (true)
        {
            IWorkItem? item;
            lock (state.Gate)
            {
                if (state.Items.Count == 0)
                {
                    state.Processing = false;
                    _buffers.TryRemove(key, out _);
                    return;
                }

                var (l, queue) = state.Items.First();
                item = queue.Dequeue();
                if (queue.Count == 0)
                    state.Items.Remove(l);
            }

            await item.ExecuteAsync();
        }
    }

    private sealed class BufferState
    {
        public object Gate { get; } = new();
        public SortedDictionary<long, Queue<IWorkItem>> Items { get; } = new();
        public bool Processing { get; set; }
    }

    private interface IWorkItem
    {
        Task ExecuteAsync();
    }

    private sealed class WorkItem<T>(Func<Task<T>> action, TaskCompletionSource<T> tcs, CancellationToken ct) : IWorkItem
    {
        public async Task ExecuteAsync()
        {
            if (ct.IsCancellationRequested)
            {
                tcs.TrySetCanceled(ct);
                return;
            }

            try
            {
                var result = await action();
                tcs.TrySetResult(result);
            }
            catch (Exception ex)
            {
                tcs.TrySetException(ex);
            }
        }
    }
}
