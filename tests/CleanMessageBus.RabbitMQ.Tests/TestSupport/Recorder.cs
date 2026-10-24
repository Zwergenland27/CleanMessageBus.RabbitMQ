namespace CleanMessageBus.RabbitMQ.Tests.TestSupport;

/// <summary>
/// Collects items from handlers and lets tests await a number of them instead of polling or sleeping.
/// </summary>
internal sealed class Recorder<T>
{
    private static readonly TimeSpan DefaultTimeout = TimeSpan.FromSeconds(15);

    private readonly object _sync = new();
    private readonly List<T> _items = [];
    private readonly List<(int Count, TaskCompletionSource<IReadOnlyList<T>> Source)> _waiters = [];

    public IReadOnlyList<T> Items
    {
        get
        {
            lock (_sync)
            {
                return _items.ToArray();
            }
        }
    }

    public void Add(T item)
    {
        lock (_sync)
        {
            _items.Add(item);
            foreach (var waiter in _waiters.Where(w => w.Count <= _items.Count).ToArray())
            {
                _waiters.Remove(waiter);
                waiter.Source.TrySetResult(_items.ToArray());
            }
        }
    }

    /// <summary>
    /// Completes with the first <paramref name="count"/> recorded items.
    /// </summary>
    public async Task<IReadOnlyList<T>> WaitForAsync(int count)
    {
        Task<IReadOnlyList<T>> task;
        lock (_sync)
        {
            if (_items.Count >= count)
            {
                return _items.Take(count).ToArray();
            }

            var source = new TaskCompletionSource<IReadOnlyList<T>>(TaskCreationOptions.RunContinuationsAsynchronously);
            _waiters.Add((count, source));
            task = source.Task;
        }

        try
        {
            return (await task.WaitAsync(DefaultTimeout)).Take(count).ToArray();
        }
        catch (TimeoutException)
        {
            Assert.Fail($"Expected {count} item(s), but only {Items.Count} arrived within {DefaultTimeout}.");
            throw;
        }
    }
}