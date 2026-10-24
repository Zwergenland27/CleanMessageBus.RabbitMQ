using CleanMessageBus.RabbitMQ.Internals;

namespace CleanMessageBus.RabbitMQ.Tests;

public sealed class DelayLevelsTests
{
    [Theory]
    [InlineData(1, 1_000)]
    [InlineData(1_000, 1_000)]
    [InlineData(1_001, 2_000)]
    [InlineData(5_000, 5_000)]
    [InlineData(45_000, 60_000)]
    [InlineData(120_000, 120_000)]
    [InlineData(48 * 3_600_000L, 24 * 3_600_000L)]
    public void RoundUp_ShouldReturnSmallestLevelNotShorterThanDelay_WhenCalled(long delayMilliseconds, long expectedMilliseconds)
    {
        var level = DelayLevels.RoundUp(TimeSpan.FromMilliseconds(delayMilliseconds));

        Assert.Equal(TimeSpan.FromMilliseconds(expectedMilliseconds), level);
    }

    [Fact]
    public void All_ShouldBeSortedAscending_WhenEnumerated()
    {
        Assert.Equal(DelayLevels.All.OrderBy(l => l).ToArray(), DelayLevels.All.ToArray());
    }
}