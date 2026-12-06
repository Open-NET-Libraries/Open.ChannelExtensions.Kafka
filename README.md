# Open.ChannelExtensions.Kafka

[![Open.ChannelExtensions.Kafka: Kafka in. Channels out.](https://raw.githubusercontent.com/Open-NET-Libraries/Open.ChannelExtensions.Kafka/main/docsite/images/hero.svg)](https://open-net-libraries.github.io/Open.ChannelExtensions.Kafka/)

[![NuGet](https://img.shields.io/nuget/v/Open.ChannelExtensions.Kafka.svg?style=flat)](https://www.nuget.org/packages/Open.ChannelExtensions.Kafka/)
[![Docs](https://github.com/Open-NET-Libraries/Open.ChannelExtensions.Kafka/actions/workflows/docs.yml/badge.svg)](https://github.com/Open-NET-Libraries/Open.ChannelExtensions.Kafka/actions/workflows/docs.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/Open-NET-Libraries/Open.ChannelExtensions.Kafka/blob/main/LICENSE)

Consume a Kafka topic as a `ChannelReader` or an `IAsyncEnumerable`, with back-pressure, and process it with [Open.ChannelExtensions](https://open-net-libraries.github.io/Open.ChannelExtensions/). Keep a consumer running through failures, and share one producer that rebuilds itself after a fatal error. Built on [Confluent.Kafka](https://github.com/confluentinc/confluent-kafka-dotnet).

**[Documentation](https://open-net-libraries.github.io/Open.ChannelExtensions.Kafka/)** · [Getting started](https://open-net-libraries.github.io/Open.ChannelExtensions.Kafka/articles/getting-started.html) · [Before and after](https://open-net-libraries.github.io/Open.ChannelExtensions.Kafka/articles/before-and-after.html) · [API reference](https://open-net-libraries.github.io/Open.ChannelExtensions.Kafka/api/index.html) · [Release notes](https://open-net-libraries.github.io/Open.ChannelExtensions.Kafka/articles/release-notes.html)

[![The features of Open.ChannelExtensions.Kafka v2, one slide at a time.](https://raw.githubusercontent.com/Open-NET-Libraries/Open.ChannelExtensions.Kafka/main/docsite/images/feature-slideshow.svg)](https://open-net-libraries.github.io/Open.ChannelExtensions.Kafka/)

## Example

Consume orders into a channel that holds at most 1,000, deserialize them, and save them 100 at a time until `stop` is cancelled:

```cs
using var consumer = new ConsumerBuilder<string, string>(config).Build();
consumer.Subscribe(topic);

long batches = await consumer
    .ToChannelReader(capacity: 1000, cancellationToken: stop)
    .Transform(result => JsonSerializer.Deserialize<Order>(result.Message.Value)!)
    .Batch(100)
    .ReadAllAsync(SaveAsync);

consumer.Close();
```

`SaveAsync` is your own method. When the channel is full, consuming pauses until there is room. When `stop` is cancelled, the channel completes, the last, shorter batch is saved, and the `await` ends. Written with Confluent.Kafka and `System.Threading.Channels` alone, the same consumer takes 37 lines: see [Before and after](https://open-net-libraries.github.io/Open.ChannelExtensions.Kafka/articles/before-and-after.html).

Share one producer, registered once:

```cs
services.AddKafkaProducer<string, string>(_ =>
    new ProducerConfig { BootstrapServers = "localhost:9092" });
```

Then inject `IKafkaProducerProvider<string, string>` and call `GetProducerAsync()`. It builds the producer on the first call, returns the same one after that, and builds a new one after a fatal error, with a back-off.

## What's in it

| | |
|---|---|
| **Consume** | `ToChannelReader`, `ToBufferedAsyncEnumerable`, `AsAsyncEnumerable` |
| **Keep consuming** | `ConsumeUntilCancelled`: builds a new consumer after a failure |
| **Produce** | `KafkaProducerSingleton`, `IKafkaProducerProvider`, `AddKafkaProducer` |

Every example in the [documentation](https://open-net-libraries.github.io/Open.ChannelExtensions.Kafka/) is compiled, then run against a Kafka broker and checked, before the site is published.

## Install

```shell
dotnet add package Open.ChannelExtensions.Kafka
```

Targets .NET Standard 2.0 and 2.1, .NET 8, 9, 10 and 11. Depends on Confluent.Kafka 2.16.0 and Open.ChannelExtensions 11.0.0 or later.

## License

[MIT](https://github.com/Open-NET-Libraries/Open.ChannelExtensions.Kafka/blob/main/LICENSE)
