# Getting started

Open.ChannelExtensions.Kafka connects [Confluent.Kafka](https://github.com/confluentinc/confluent-kafka-dotnet) to `System.Threading.Channels`. A consumer becomes a `ChannelReader` that a background task fills, so the rest of your code can use [Open.ChannelExtensions](https://open-net-libraries.github.io/Open.ChannelExtensions/) to transform, batch and process the messages. For producing, it gives you one shared producer that rebuilds itself after a fatal error.

## Install

```shell
dotnet add package Open.ChannelExtensions.Kafka
```

The package targets .NET Standard 2.0 and 2.1, .NET 8, 9, 10 and 11. It depends on Confluent.Kafka and Open.ChannelExtensions. The types are in the `Open.ChannelExtensions.Kafka` namespace.

## Send some orders

Register a producer once:

[!code-csharp[](../samples/GettingStarted.cs#register_producer)]

Then inject `IKafkaProducerProvider<string, string>` (here `producers`) and send each order as JSON, keyed by its id:

[!code-csharp[](../samples/GettingStarted.cs#publish_orders)]

`GetProducerAsync` builds the producer on the first call and returns the same one after that. `Flush` waits until every message is delivered or the timeout passes, and returns how many are still waiting (0 here). See [Producing](producing.md).

## Consume them in batches

The consumer configuration:

[!code-csharp[](../samples/GettingStarted.cs#consumer_config)]

Read the orders into a channel, and save them 100 at a time until `stop` is cancelled:

[!code-csharp[](../samples/GettingStarted.cs#first_pipeline)]

Line by line:

1. `ToChannelReader` starts a task that consumes messages and writes them to a new channel that holds at most 1,000. When the channel is full, consuming pauses until there is room.
2. `Transform` deserializes each message as the next stage reads it. It creates no channel and starts no task.
3. `Batch(100)` gathers the orders into a `List<Order>` of 100.
4. `ReadAllAsync` saves each list in turn and returns how many lists it saved.

When `stop` is cancelled, the consumer stops and completes the channel. `Batch` then releases the last, shorter list, `ReadAllAsync` saves it and returns, and `consumer.Close()` leaves the consumer group. `Transform`, `Batch` and `ReadAllAsync` come from Open.ChannelExtensions; see its [guide](https://open-net-libraries.github.io/Open.ChannelExtensions/articles/getting-started.html) for the other steps you can chain.

`Orders(n)` returns `n` sample orders and `SaveAsync` stands for your own code. Every sample on this site is compiled, then run against a Kafka broker by the docs build, which checks that this one saves all 1,000 orders in 10 batches.

## Next

| I want to... | Read |
|---|---|
| See what it saves you, against plain Confluent.Kafka | [Before and after](before-and-after.md) |
| Choose between a channel, a buffered and an unbuffered enumerable | [Consuming](consuming.md) |
| Keep a consumer running through broker restarts and errors | [Resilient consuming](resilient-consuming.md) |
| Share one producer, with or without dependency injection | [Producing](producing.md) |
| Look up an overload | [API reference](../api/index.md) |
