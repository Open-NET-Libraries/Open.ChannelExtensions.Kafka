// Runs every sample against a real Kafka broker (localhost:9092) and checks what it produces,
// so the docs cannot drift from the library's behavior. Any failed check throws, which fails the docs workflow.
// Each sample gets a new topic, filled by the producer sample, so it starts from a known state.
using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Samples;
using static Samples.Steps;

int checks = 0;

void Check(bool condition, string what)
{
    if (!condition) throw new InvalidOperationException($"Sample check failed: {what}");
    checks++;
    Console.WriteLine($"ok  {what}");
}

// A sample that hangs fails the run after 60 seconds instead of stalling it.
async Task Run(Func<Task> sample)
{
    Reset();
    await sample().WaitAsync(TimeSpan.FromSeconds(60));
}

// The consuming samples run until their token is cancelled, as a service would; this cancels it once the condition holds.
static CancellationTokenSource StopWhen(Func<bool> condition)
{
    var stop = new CancellationTokenSource();
    _ = Task.Run(async () =>
    {
        while (!condition()) await Task.Delay(20);
        await stop.CancelAsync();
    });
    return stop;
}

// Waits until the consumer has consumed up to the given offset (exclusive) of the topic's only partition.
static async Task WaitForPosition(IConsumer<string, string> consumer, string topic, long offset)
{
    var partition = new TopicPartition(topic, 0);
    while (consumer.Position(partition).Value < offset) await Task.Delay(20);
}

using ServiceProvider services = GettingStarted.RegisterProducer();
var producers = services.GetRequiredService<IKafkaProducerProvider<string, string>>();

// Creates a topic and fills it with orders 1 to count, with the producer sample.
async Task<string> OrdersTopic(string name, int count)
{
    string topic = await Broker.NewTopicAsync(name);
    int undelivered = await GettingStarted.PublishOrders(producers, topic, count);
    Check(undelivered == 0, $"publish_orders delivers {count} orders to {name}");
    return topic;
}

static IConsumer<TKey, TValue> Subscribed<TKey, TValue>(string topic)
{
    var consumer = new ConsumerBuilder<TKey, TValue>(Broker.NewConsumerConfig()).Build();
    consumer.Subscribe(topic);
    return consumer;
}

Check(producers is KafkaProducerSingleton<string, string>, "register_producer registers a KafkaProducerSingleton");

await Run(async () =>
{
    string topic = await OrdersTopic("first-pipeline", 1000);
    using var stop = StopWhen(() => SavedOrders >= 1000);
    long batches = await GettingStarted.FirstPipeline(GettingStarted.ConsumerConfig(), topic, stop.Token);
    List<Order> saved = Saved.Cast<List<Order>>().SelectMany(b => b).ToList();
    Check(batches == 10 && saved.Select(o => o.Id).SequenceEqual(Enumerable.Range(1, 1000)),
        "first_pipeline saves the 1,000 orders in 10 batches, in order, and ends when stopped");
});

await Run(async () =>
{
    string topic = await OrdersTopic("plain-pipeline", 1000);
    using var stop = StopWhen(() => SavedOrders >= 1000);
    long batches = await BeforeAfter.Plain(Broker.NewConsumerConfig(), topic, stop.Token);
    List<Order> saved = Saved.Cast<List<Order>>().SelectMany(b => b).ToList();
    Check(batches == 10 && saved.Select(o => o.Id).SequenceEqual(Enumerable.Range(1, 1000)),
        "plain_pipeline does the same work as first_pipeline: 1,000 orders in 10 batches, in order");
});

await Run(async () =>
{
    string topic = await OrdersTopic("read-concurrently", 1000);
    using var consumer = Subscribed<string, string>(topic);
    using var stop = StopWhen(() => Saved.Count >= 1000);
    long saved = await Consuming.ReadConcurrently(consumer, stop.Token);
    Check(saved == 1000 && Saved.Count == 1000, "read_concurrently saves every message and returns the count when stopped");
    consumer.Close();
});

await Run(async () =>
{
    string topic = await OrdersTopic("batches-concurrently", 1000);
    using var consumer = Subscribed<string, string>(topic);
    using var stop = StopWhen(() => SavedOrders >= 1000);
    long batches = await Consuming.BatchesConcurrently(consumer, stop.Token);
    Check(batches == 10 && SavedOrders == 1000, "ReadAllConcurrentlyAsync(4, SaveAsync) saves the 1,000 orders in 10 batches");
    consumer.Close();
});

await Run(async () =>
{
    string topic = await OrdersTopic("buffered", 1000);
    using var consumer = Subscribed<string, string>(topic);
    using var stop = StopWhen(() => Saved.Count >= 1000);
    long count = await Consuming.Buffered(consumer, stop.Token);
    Check(count == 1000, "buffered yields every message and ends without throwing when stopped");
    consumer.Close();
});

await Run(async () =>
{
    string topic = await OrdersTopic("unbuffered", 100);
    using var consumer = Subscribed<string, string>(topic);
    List<Order> firstTen = await Consuming.Unbuffered(consumer, CancellationToken.None);
    Check(firstTen.Select(o => o.Id).SequenceEqual([1, 2, 3, 4, 5, 6, 7, 8, 9, 11]), "unbuffered takes the first ten orders that are not test orders");
    Check(consumer.Position(new TopicPartition(topic, 0)).Value == 11, "unbuffered consumes only the 11 messages Take(10) needed");
    consumer.Close();
});

await Run(async () =>
{
    string topic = await OrdersTopic("consume-error", 10);
    using var consumer = Subscribed<string, int>(topic);
    ConsumeException? error = await Consuming.ConsumeError(consumer, CancellationToken.None);
    Check(error is { Error.Code: ErrorCode.Local_ValueDeserialization } && Saved.IsEmpty,
        "consume_error: a value that fails to deserialize fails the channel, and the reader gets the ConsumeException");
    consumer.Close();
});

await Run(async () =>
{
    string topic = await OrdersTopic("consume-until-cancelled", 1000);
    using var stop = StopWhen(() => Saved.Count >= 1000);
    long count = await Resilient.ConsumeUntilCancelled(Broker.NewConsumerConfig(), topic, NullLogger.Instance, stop.Token);
    Check(count == 1000, "consume_until_cancelled yields every message and ends without throwing when stopped");
});

await Run(async () =>
{
    string topic = await Broker.NewTopicAsync("singleton");
    (PersistenceStatus status, bool shared, Exception? afterDispose) = await Producing.Singleton(topic);
    Check(status == PersistenceStatus.Persisted, "singleton: the message is persisted");
    Check(shared, "singleton: GetProducerAsync returns the same producer each time");
    Check(afterDispose is ObjectDisposedException, "singleton: GetProducerAsync throws ObjectDisposedException after Dispose");
});

// Behaviors the guide states without a sample of their own.

await Run(async () =>
{
    // The last, partial batch is saved when the consumer is stopped.
    string topic = await OrdersTopic("partial-batch", 30);
    using var consumer = Subscribed<string, string>(topic);
    using var stop = new CancellationTokenSource();
    Task<long> pipeline = consumer
        .ToChannelReader(capacity: 1000, cancellationToken: stop.Token)
        .Batch(100)
        .ReadAllAsync(SaveAsync)
        .AsTask();
    await WaitForPosition(consumer, topic, 30);
    await stop.CancelAsync();
    long batches = await pipeline;
    Check(batches == 1 && Saved.Cast<List<ConsumeResult<string, string>>>().Single().Count == 30,
        "stopping the consumer completes the channel, so Batch releases the last, partial batch");
    consumer.Close();
});

await Run(async () =>
{
    // A full channel holds the consumer back.
    string topic = await OrdersTopic("back-pressure", 50);
    using var consumer = Subscribed<string, string>(topic);
    using var stop = new CancellationTokenSource();
    ChannelReader<ConsumeResult<string, string>> reader = consumer.ToChannelReader(capacity: 10, cancellationToken: stop.Token);
    await WaitForPosition(consumer, topic, 10);
    await Task.Delay(TimeSpan.FromSeconds(2));
    long position = consumer.Position(new TopicPartition(topic, 0)).Value;
    Check(position == 11, $"a full channel of 10 pauses consuming: {position} of 50 messages consumed (10 in the channel, 1 waiting)");
    await stop.CancelAsync();
    // A channel's Completion finishes once it is completed and empty, so read what is left.
    long left = await reader.ReadAll(_ => { });
    Check(reader.Completion.IsCompletedSuccessfully && left == 10,
        "cancelling the token completes the channel without an error; the 10 messages in it can still be read, the one waiting for room is not written");
    consumer.Close();
});

await Run(async () =>
{
    // ConsumeUntilCancelled waits 5 seconds after a consume error, then builds a new consumer.
    string topic = await OrdersTopic("retry", 10);
    var builds = new List<long>();
    var clock = Stopwatch.StartNew();
    ConsumerConfig config = Broker.NewConsumerConfig();
    Func<ConsumerBuilder<string, int>> newConsumer = () =>
    {
        lock (builds) builds.Add(clock.ElapsedMilliseconds);
        return new ConsumerBuilder<string, int>(config);
    };
    var errors = new ErrorLog();
    using var stop = StopWhen(() => { lock (builds) return builds.Count >= 3; });
    long yielded = 0;
    await foreach (var _ in newConsumer.ConsumeUntilCancelled(topic, errors, stop.Token)) yielded++;
    Check(yielded == 0 && builds.Count == 3 && builds[1] - builds[0] >= 4900,
        $"consume_until_cancelled: after a consume error it waits 5 seconds, then builds a new consumer ({builds[1] - builds[0]} ms)");
    long[] failed = errors.Offsets();
    Check(failed.Length >= 2 && failed.All(offset => offset == 0),
        $"consume_until_cancelled: each new consumer meets the same failing message again (offsets {string.Join(", ", failed)})");
});

await Run(async () =>
{
    // A token that is already cancelled completes the channel at once (release notes, 2.0.0).
    string topic = await OrdersTopic("cancelled-token", 10);
    using var consumer = Subscribed<string, string>(topic);
    long read = await consumer.ToChannelReader(capacity: 10, cancellationToken: new CancellationToken(true)).ReadAll(_ => { });
    long yielded = 0;
    await foreach (var _ in consumer.ToBufferedAsyncEnumerable(bufferSize: 10, new CancellationToken(true))) yielded++;
    Check(read == 0 && yielded == 0, "a token that is already cancelled completes the channel and the buffered enumerable at once");
    consumer.Close();
});

// Disposing the container disposes the registered singleton.
await services.DisposeAsync();
Exception? afterContainer = null;
try { await producers.GetProducerAsync(); }
catch (Exception ex) { afterContainer = ex; }
Check(afterContainer is ObjectDisposedException, "register_producer: disposing the container disposes the producer singleton");

Console.WriteLine($"{checks} checks passed.");

// Records the offset of each message that failed to consume, from the errors the library logs.
sealed class ErrorLog : Microsoft.Extensions.Logging.ILogger
{
    private readonly List<long> _offsets = [];

    public long[] Offsets() { lock (_offsets) return [.. _offsets]; }

    public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

    public bool IsEnabled(Microsoft.Extensions.Logging.LogLevel logLevel) => true;

    public void Log<TState>(Microsoft.Extensions.Logging.LogLevel logLevel, Microsoft.Extensions.Logging.EventId eventId,
        TState state, Exception? exception, Func<TState, Exception?, string> formatter)
    {
        if (exception is ConsumeException { ConsumerRecord: { } record })
            lock (_offsets) _offsets.Add(record.Offset.Value);
    }
}
