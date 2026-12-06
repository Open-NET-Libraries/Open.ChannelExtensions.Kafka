# Before and after

The consumer from [Getting started](getting-started.md), written twice: with Confluent.Kafka and `System.Threading.Channels` alone, and with the extensions. Both consume the orders on a background task into a channel that holds at most 1,000, deserialize them, save them 100 at a time, and end when `stop` is cancelled, after saving the last, shorter batch. The docs build runs both against a Kafka broker and checks that each saves the same 1,000 orders, in order, in 10 batches.

## With Confluent.Kafka and System.Threading.Channels alone: 37 lines

[!code-csharp[](../samples/BeforeAfter.cs#plain_pipeline)]

## With Open.ChannelExtensions.Kafka: 8 lines

[!code-csharp[](../samples/GettingStarted.cs#first_pipeline)]

The counts are the lines of each sample, without blank lines or comments, as `docsite/tools/count-region-lines.ps1` counts them. Both include the same three lines that build, subscribe and close the consumer.

## What the extensions do for you

Each line of the short version stands for a part of the long one:

| Extensions | What it replaces |
|---|---|
| `ToChannelReader(capacity: 1000, cancellationToken: stop)` | Creating the channel and a task that consumes into it, completes it when `stop` is cancelled, and completes it with the exception if consuming fails. |
| `Transform(...)` | Deserializing each message inside the read loop. |
| `Batch(100)` | Collecting orders into a list, starting a new list at 100, and saving the last, shorter list after the loop. |
| `ReadAllAsync(SaveAsync)` | The read loop and the count. |

## Going further

- **Logging.** `ToChannelReader` takes an optional `ILogger` and logs when it starts, stops and fails. The long version would need its own logging.
- **Concurrency.** To save four batches at a time, replace `ReadAllAsync(SaveAsync)` with `ReadAllConcurrentlyAsync(4, SaveAsync)`. The long version would need four read loops.
- **Recovery.** Neither version recovers when consuming fails. [Resilient consuming](resilient-consuming.md) shows `ConsumeUntilCancelled`, which builds a new consumer and carries on.
