---
title: Open.ChannelExtensions.Kafka
---

<div class="banner">
<img class="themed-light" src="images/themed/hero-light.svg" alt="Open.ChannelExtensions.Kafka: Kafka in. Channels out." />
<img class="themed-dark" src="images/themed/hero-dark.svg" alt="Open.ChannelExtensions.Kafka: Kafka in. Channels out." />
</div>

Consume a Kafka topic as a `ChannelReader` or an `IAsyncEnumerable`, with back-pressure, and process it with [Open.ChannelExtensions](https://open-net-libraries.github.io/Open.ChannelExtensions/). Keep a consumer running through failures, and share one producer that rebuilds itself after a fatal error. Built on [Confluent.Kafka](https://github.com/confluentinc/confluent-kafka-dotnet).

<div class="banner">
<img class="themed-light" src="images/themed/feature-slideshow-light.svg" alt="The features of Open.ChannelExtensions.Kafka v2, one slide at a time." />
<img class="themed-dark" src="images/themed/feature-slideshow-dark.svg" alt="The features of Open.ChannelExtensions.Kafka v2, one slide at a time." />
</div>

[!code-csharp[](samples/GettingStarted.cs#first_pipeline)]

That is the whole consumer: the orders are read into a channel that holds at most 1,000, deserialized, saved 100 at a time, and the `await` ends when `stop` is cancelled and the last batch is saved. See [Getting started](articles/getting-started.md) for what each line does.

The same consumer written with Confluent.Kafka and `System.Threading.Channels` alone takes 37 lines: see [Before and after](articles/before-and-after.md).

## Start here

| I want to... | Read |
|---|---|
| Install it, send some messages and consume them | [Getting started](articles/getting-started.md) |
| See what it saves you, against plain Confluent.Kafka | [Before and after](articles/before-and-after.md) |
| Choose between a channel, a buffered and an unbuffered enumerable | [Consuming](articles/consuming.md) |
| Keep a consumer running through broker restarts and errors | [Resilient consuming](articles/resilient-consuming.md) |
| Share one producer, with or without dependency injection | [Producing](articles/producing.md) |
| Look up a method | [API reference](api/index.md) |

Every code sample on this site is compiled, then run against a Kafka broker and checked, by the build before the site is published.
