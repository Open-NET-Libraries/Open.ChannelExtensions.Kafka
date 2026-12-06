using System.Collections.Concurrent;
using Confluent.Kafka.Admin;

namespace Samples;

/// <summary>An order, as the samples send it to Kafka (JSON in the message value).</summary>
public sealed record Order(int Id, decimal Total, bool IsTest = false);

/// <summary>
/// Stand-ins for the work a real application does (a database write).
/// They are not shown in the docs; the samples call them so that the code reads like an application.
/// </summary>
public static class Steps
{
    /// <summary>Everything the "save" steps received, so Program.cs can check it.</summary>
    public static readonly ConcurrentQueue<object> Saved = new();

    /// <summary>Orders 1 to <paramref name="count"/>; every tenth one is a test order.</summary>
    public static IEnumerable<Order> Orders(int count)
        => Enumerable.Range(1, count).Select(i => new Order(i, i * 10m, IsTest: i % 10 == 0));

    public static async ValueTask SaveAsync<T>(T item)
    {
        await Task.Yield();
        Saved.Enqueue(item!);
    }

    public static void Save<T>(T item) => Saved.Enqueue(item!);

    /// <summary>How many orders were saved, counting each order in a saved batch.</summary>
    public static int SavedOrders => Saved.Sum(item => item is List<Order> batch ? batch.Count : 1);

    public static void Reset() => Saved.Clear();
}

/// <summary>The broker the samples run against. Not shown in the docs.</summary>
public static class Broker
{
    /// <summary>The samples use localhost:9092, as the docs do; the docs workflow maps its broker container there.</summary>
    public const string BootstrapServers = "localhost:9092";

    /// <summary>Creates a new topic with one partition, so each sample starts empty and reads its messages in order.</summary>
    public static async Task<string> NewTopicAsync(string name)
    {
        string topic = $"{name}-{Guid.NewGuid():N}";
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = BootstrapServers }).Build();
        await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 1, ReplicationFactor = 1 }]);
        return topic;
    }

    /// <summary>A consumer configuration with a new group, so no offsets are committed for it yet.</summary>
    public static ConsumerConfig NewConsumerConfig() => new()
    {
        BootstrapServers = BootstrapServers,
        GroupId = $"samples-{Guid.NewGuid():N}",
        AutoOffsetReset = AutoOffsetReset.Earliest
    };
}
