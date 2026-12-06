# Resilient consuming

A consumer that runs for the life of a service has to survive broker restarts, network failures and bad messages. `ConsumeUntilCancelled` takes a factory for `ConsumerBuilder`s instead of a consumer, so it can build a new consumer whenever the current one fails:

[!code-csharp[](../samples/Resilient.cs#consume_until_cancelled)]

`logger` is an `ILogger`, or `null`. There is an overload that takes several topics.

## What it does

- **Builds and subscribes a consumer.** If building or subscribing fails, it logs the error, waits **30 seconds** and tries again.
- **Consumes one message at a time,** as [`AsAsyncEnumerable`](consuming.md#as-an-unbuffered-async-enumerable) does: nothing is read ahead.
- **Starts again after a consume error.** It logs the error, disposes the consumer, waits **5 seconds**, then builds and subscribes a new one. The docs build checks this with a message that can't be deserialized.
- **Ends when the token is cancelled,** without an error, and disposes the consumer.

The new consumer joins the same consumer group, so it carries on from the group's committed offsets.

## Bad messages

A message that fails every time (one that can't be deserialized, for example) is consumed again by each new consumer, so the loop retries it every few seconds and never gets past it. The docs build checks this: each new consumer fails on the same offset. To skip such messages, consume the raw bytes (a `ConsumerBuilder<string, byte[]>`, for example) and deserialize them yourself, where you can catch the error and move on.
