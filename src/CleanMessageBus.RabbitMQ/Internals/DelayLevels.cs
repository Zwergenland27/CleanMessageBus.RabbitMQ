namespace CleanMessageBus.RabbitMQ.Internals;

/// <summary>
/// Retry delays are rounded up to a fixed set of levels, so every application needs at most one delay queue per level
/// and every delay queue holds messages with the same TTL (no head-of-line blocking).
/// </summary>
internal static class DelayLevels
{
    public static IReadOnlyList<TimeSpan> All { get; } =
    [
        TimeSpan.FromSeconds(1),
        TimeSpan.FromSeconds(2),
        TimeSpan.FromSeconds(5),
        TimeSpan.FromSeconds(10),
        TimeSpan.FromSeconds(30),
        TimeSpan.FromMinutes(1),
        TimeSpan.FromMinutes(2),
        TimeSpan.FromMinutes(5),
        TimeSpan.FromMinutes(10),
        TimeSpan.FromMinutes(30),
        TimeSpan.FromHours(1),
        TimeSpan.FromHours(2),
        TimeSpan.FromHours(6),
        TimeSpan.FromHours(12),
        TimeSpan.FromHours(24),
    ];

    /// <summary>
    /// Smallest level not shorter than <paramref name="delay"/>; longer delays are capped at 24 hours.
    /// </summary>
    public static TimeSpan RoundUp(TimeSpan delay)
    {
        foreach (var level in All)
        {
            if (level >= delay)
            {
                return level;
            }
        }

        return All[^1];
    }
}