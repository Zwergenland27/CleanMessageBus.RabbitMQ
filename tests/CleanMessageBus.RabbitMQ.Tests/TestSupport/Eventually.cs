namespace CleanMessageBus.RabbitMQ.Tests.TestSupport;

internal static class Eventually
{
    public static async Task AssertAsync(Func<bool> condition, string because, TimeSpan? timeout = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(15));
        while (!condition())
        {
            if (DateTime.UtcNow >= deadline)
            {
                Assert.Fail($"Condition was not met in time: {because}");
            }

            await Task.Delay(20);
        }
    }

    public static async Task AssertAsync(Func<Task<bool>> condition, string because, TimeSpan? timeout = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(15));
        while (!await condition())
        {
            if (DateTime.UtcNow >= deadline)
            {
                Assert.Fail($"Condition was not met in time: {because}");
            }

            await Task.Delay(50);
        }
    }
}