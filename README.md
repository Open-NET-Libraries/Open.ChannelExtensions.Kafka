# Open.ChannelExtensions.Kafka

[![NuGet](https://img.shields.io/nuget/v/Open.ChannelExtensions.Kafka.svg?style=flat)](https://www.nuget.org/packages/Open.ChannelExtensions.Kafka/)

Bridges [Confluent.Kafka](https://github.com/confluentinc/confluent-kafka-dotnet) with [System.Threading.Channels](https://learn.microsoft.com/dotnet/core/extensions/channels) and [Open.ChannelExtensions](https://github.com/Open-NET-Libraries/Open.ChannelExtensions), giving you resilient, back-pressure-aware Kafka producers and consumers with minimal ceremony.

## Features

- **Consumer → `ChannelReader`**: pipe Kafka messages into a bounded channel with built-in back-pressure.
- **Consumer → `IAsyncEnumerable`**: iterate consumed messages, buffered or unbuffered. The unbuffered form is safe to compose with async LINQ.
- **Resilient consumption**: `ConsumeUntilCancelled` rebuilds and resubscribes the consumer after failures, with a delay between attempts.
- **Managed producer singleton**: one thread-safe, lazily built `IProducer`, rebuilt after a fatal error with an exponential back-off.
- **Dependency injection**: register a Kafka producer as a singleton service in one call.
- **Logging**: optional `ILogger` support throughout.
- **Targets**: `netstandard2.0`, `netstandard2.1`, `net8.0`, `net9.0`, `net10.0` and `net11.0`.

## Installation

```shell
dotnet add package Open.ChannelExtensions.Kafka
```

Or with the Package Manager Console:

```powershell
Install-Package Open.ChannelExtensions.Kafka
```

## Quick start

The examples assume a `CancellationTokenSource cts` that you cancel to stop consuming.

### Consuming

#### As a `ChannelReader`

Turn any `IConsumer<TKey, TValue>` into a bounded `ChannelReader` that a background task fills:

```csharp
using Confluent.Kafka;
using Open.ChannelExtensions;
using Open.ChannelExtensions.Kafka;
using System.Threading.Channels;

var config = new ConsumerConfig
{
    BootstrapServers = "localhost:9092",
    GroupId = "my-group",
    AutoOffsetReset = AutoOffsetReset.Earliest
};

using var consumer = new ConsumerBuilder<string, string>(config).Build();
consumer.Subscribe("my-topic");

// A bounded channel that holds up to 100 consumed messages.
ChannelReader<ConsumeResult<string, string>> reader =
    consumer.ToChannelReader(capacity: 100, cancellationToken: cts.Token);

// Process them with Open.ChannelExtensions:
await reader.ReadAll(
    result => Console.WriteLine($"{result.Message.Key}: {result.Message.Value}"),
    cts.Token);
```

- When the channel is full, consuming pauses until there is room (back-pressure).
- Cancelling the token while it consumes completes the channel. If `Consume` throws, the channel completes with that exception, so `reader.Completion` faults with it.
- Pass `singleReader: true` when only one reader will read at a time; the channel can then optimize for it. The overloads without `singleReader` use `false`.

#### As an `IAsyncEnumerable`

**Buffered**: a background task reads ahead into a channel of `bufferSize` messages:

```csharp
await foreach (var result in consumer.ToBufferedAsyncEnumerable(bufferSize: 50, cancellationToken: cts.Token))
{
    Console.WriteLine(result.Message.Value);
}
```

> **Note:** The buffer keeps filling while you process, even after you stop iterating, and the background task holds the consumer until the token is cancelled. So this is *not* safe to compose with async LINQ: after a `Take(10)`, for example, the messages already read ahead are consumed but never processed. After cancellation, messages already in the buffer are still yielded before the sequence ends. A `bufferSize` of `0` means no buffering: you get the unbuffered form below.

**Unbuffered**: consumes one message per iteration, only when you ask for the next one. Safe to compose with async LINQ:

```csharp
await foreach (var result in consumer.AsAsyncEnumerable(logger: null, cancellationToken: cts.Token))
{
    Console.WriteLine(result.Message.Value);
}
```

Each `Consume` call runs on the thread pool, so a blocking `Consume` does not block the caller. Cancellation ends the sequence without throwing.

#### Resilient consumption with `ConsumeUntilCancelled`

For long-lived consumers that must survive broker restarts, network blips and transient errors:

```csharp
Func<ConsumerBuilder<string, string>> builderFactory =
    () => new ConsumerBuilder<string, string>(config);

await foreach (var result in builderFactory.ConsumeUntilCancelled("my-topic", logger, cts.Token))
{
    Process(result);
}
```

This method:

- Builds a new consumer and subscribes it. If building or subscribing fails, it waits **30 seconds** and tries again.
- If consuming fails, it disposes the consumer, waits **5 seconds**, then builds and subscribes a new one.
- Ends without throwing when the token is cancelled, and disposes the consumer.

`logger` is an `ILogger`, or `null`. You can also pass several topics:

```csharp
builderFactory.ConsumeUntilCancelled(["topic-a", "topic-b"], logger, cts.Token);
```

### Producing

#### Registering with dependency injection

Register a managed producer singleton in your container:

```csharp
// Using a ProducerConfig:
services.AddKafkaProducer<string, string>(sp =>
    new ProducerConfig { BootstrapServers = "localhost:9092" });

// Or using a ProducerBuilder factory, for full control:
services.AddKafkaProducer<string, string>(sp =>
    () => new ProducerBuilder<string, string>(
        new ProducerConfig { BootstrapServers = "localhost:9092" }));
```

This registers `IKafkaProducerProvider<TKey, TValue>` as a singleton. If one is already registered for the same key and value types, the first registration wins. The singleton logs to `ILogger<KafkaProducerSingleton<TKey, TValue>>` when the container provides one.

Then inject `IKafkaProducerProvider<string, string>` and get the producer:

```csharp
public class MyService(IKafkaProducerProvider<string, string> producerProvider)
{
    public async Task PublishAsync(string key, string value, CancellationToken ct)
    {
        var producer = await producerProvider.GetProducerAsync();
        await producer.ProduceAsync("my-topic", new Message<string, string>
        {
            Key = key,
            Value = value
        }, ct);
    }
}
```

#### Using `KafkaProducerSingleton` directly

Without dependency injection, create the singleton yourself:

```csharp
using var producerSingleton = new KafkaProducerSingleton<string, string>(
    new ProducerConfig { BootstrapServers = "localhost:9092" },
    logger: null);

var producer = await producerSingleton.GetProducerAsync();
await producer.ProduceAsync("my-topic", new Message<string, string>
{
    Key = "key",
    Value = "hello"
});
```

The singleton:

- Builds the `IProducer` on the first call to `GetProducerAsync`. Concurrent callers share the same producer.
- Disposes the producer when Kafka reports a fatal error; the next call to `GetProducerAsync` builds a new one. Non-fatal errors are only logged.
- After a fatal error, waits before building the next producer, longer as fatal errors repeat: **5, 10, 20, then 40 seconds**. Once 5 minutes pass without a fatal error, the wait drops back to 5 seconds.
- On `Dispose`, cancels a pending build and disposes the producer. Calling `GetProducerAsync` after that throws `ObjectDisposedException`.

## API reference

### `KafkaConsumerExtensions`

| Method | Returns | Description |
|---|---|---|
| `ToChannelReader(capacity, ...)` | `ChannelReader<ConsumeResult<TKey, TValue>>` | Bounded channel reader that a background task fills from the consumer. |
| `ToBufferedAsyncEnumerable(bufferSize, ...)` | `IAsyncEnumerable<ConsumeResult<TKey, TValue>>` | Buffered async enumerable (not safe for async LINQ). `0` means unbuffered. |
| `AsAsyncEnumerable(logger, ...)` | `IAsyncEnumerable<ConsumeResult<TKey, TValue>>` | Unbuffered async enumerable (safe for async LINQ). |
| `ConsumeUntilCancelled(topics, ...)` | `IAsyncEnumerable<ConsumeResult<TKey, TValue>>` | Resilient loop that rebuilds the consumer after failures. |

### `KafkaConfigExtensions`

| Method | Description |
|---|---|
| `AddKafkaProducer<TKey, TValue>(configFactory)` | Registers a `KafkaProducerSingleton` built from a `ProducerConfig`. |
| `AddKafkaProducer<TKey, TValue>(builderFactory)` | Registers a `KafkaProducerSingleton` built from a `ProducerBuilder` factory. |

### `KafkaProducerSingleton<TKey, TValue>`

| Member | Description |
|---|---|
| `GetProducerAsync()` | Returns the managed `IProducer`, building it on the first call. |
| `Dispose()` | Cancels a pending build and disposes the producer. |

## Requirements

- .NET Standard 2.0 or 2.1, or .NET 8, 9, 10 or 11.
- [Confluent.Kafka](https://www.nuget.org/packages/Confluent.Kafka/) 2.16.0 or later.
- [Open.ChannelExtensions](https://www.nuget.org/packages/Open.ChannelExtensions/) 11.0.0 or later.

## License

[MIT](LICENSE)
