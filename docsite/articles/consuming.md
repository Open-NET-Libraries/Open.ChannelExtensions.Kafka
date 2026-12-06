# Consuming

Three ways to read from a subscribed `IConsumer<TKey, TValue>`:

| Method | Returns | Reads ahead | Use it to |
|---|---|---|---|
| `ToChannelReader(capacity, ...)` | `ChannelReader<ConsumeResult<TKey, TValue>>` | Up to `capacity` | Process with Open.ChannelExtensions: transform, batch, run several at once. |
| `ToBufferedAsyncEnumerable(bufferSize, ...)` | `IAsyncEnumerable<ConsumeResult<TKey, TValue>>` | Up to `bufferSize` | Process one at a time with `await foreach`, while the next messages are fetched. |
| `AsAsyncEnumerable(logger, ...)` | `IAsyncEnumerable<ConsumeResult<TKey, TValue>>` | No | Compose with async LINQ, consuming only what you take. |

In the samples, `consumer` is built and subscribed as in [Getting started](getting-started.md), and `stop` is the token that ends consuming.

## As a channel

`ToChannelReader` starts a task that consumes messages and writes them to a new bounded channel, and returns the channel's reader. Anything Open.ChannelExtensions can do with a `ChannelReader`, you can do with it. Save the messages four at a time:

[!code-csharp[](../samples/Consuming.cs#read_concurrently)]

- **Back-pressure.** When the channel is full, consuming pauses until there is room. The docs build checks this: with a capacity of 10 and nothing reading, the consumer stops after 11 messages (10 in the channel, 1 waiting for room).
- **Stopping.** Cancelling the token completes the channel without an error. The messages already in the channel can still be read; the one that was waiting for room is not written. `ReadAllConcurrentlyAsync` above then returns the count.
- **Errors.** If `Consume` throws, the channel completes with that exception, and whoever reads the channel gets it, as below.
- **Readers.** Pass `singleReader: true` when only one reader reads at a time, so the channel can optimize for it. The overloads without `singleReader` use `false`.

A message that can't be deserialized fails the channel: here an `int` deserializer meets the JSON orders, and the reader gets the `ConsumeException`.

[!code-csharp[](../samples/Consuming.cs#consume_error)]

To keep consuming after an error like this, see [Resilient consuming](resilient-consuming.md).

## As a buffered async enumerable

`ToBufferedAsyncEnumerable` is `ToChannelReader` with a single reader, read with `await foreach`:

[!code-csharp[](../samples/Consuming.cs#buffered)]

The buffer keeps filling while you process, even after you stop iterating, until the token is cancelled. So don't compose it with async LINQ: after a `Take(10)`, the messages already read ahead are consumed but never processed. After cancellation, the messages already in the buffer are still yielded, then the loop ends without an error.

A `bufferSize` of `0` means no buffering: you get `AsAsyncEnumerable`, below.

## As an unbuffered async enumerable

`AsAsyncEnumerable` consumes one message each time you ask for the next one, so it composes with async LINQ. Take the first ten orders that are not test orders:

[!code-csharp[](../samples/Consuming.cs#unbuffered)]

The docs build checks that this consumes 11 messages and no more: orders 1 to 11, of which order 10 is a test order.

Each `Consume` call runs on the thread pool, so a blocking `Consume` does not block the caller. Cancelling the token ends the sequence without an error; any other exception from `Consume` is thrown to the caller.
