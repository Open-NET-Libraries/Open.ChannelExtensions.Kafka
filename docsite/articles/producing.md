# Producing

A Confluent.Kafka producer is meant to be shared: one per application, used from every thread. `KafkaProducerSingleton<TKey, TValue>` holds that one producer for you. It builds it on first use, and replaces it after a fatal error.

## With dependency injection

Register it once:

[!code-csharp[](../samples/GettingStarted.cs#register_producer)]

This registers `IKafkaProducerProvider<TKey, TValue>` as a singleton, backed by a `KafkaProducerSingleton<TKey, TValue>`. If one is already registered for the same key and value types, the first registration wins. The singleton logs to `ILogger<KafkaProducerSingleton<TKey, TValue>>` when the container provides one. There is an overload that takes a `ProducerBuilder` factory instead of a `ProducerConfig`, to set serializers, for example. The singleton sets the builder's error handler (and, when debug logging is enabled, its log handler), so don't set those yourself.

Inject `IKafkaProducerProvider<TKey, TValue>` and ask it for the producer when you need it:

[!code-csharp[](../samples/GettingStarted.cs#publish_orders)]

Don't keep the producer in a field: after a fatal error the singleton disposes it and builds a new one, so ask `GetProducerAsync` each time. When the container is disposed, it disposes the singleton and its producer.

## Without dependency injection

[!code-csharp[](../samples/Producing.cs#singleton)]

## What the singleton does

- **Builds the producer on the first call** to `GetProducerAsync`. Concurrent callers share the same producer, and later calls return it too.
- **Replaces it after a fatal error.** When Kafka reports a fatal error, the singleton disposes the producer; the next call to `GetProducerAsync` builds a new one. Non-fatal errors are only logged.
- **Backs off.** After a fatal error it waits before building the next producer, longer as fatal errors repeat: **5, 10, 20, then 40 seconds**. Once 5 minutes pass without a fatal error, the wait drops back to 5 seconds.
- **Stops on `Dispose`.** It cancels a build in progress and disposes the producer. Calling `GetProducerAsync` after that throws `ObjectDisposedException`.

The docs build checks the first call, the shared producer, the delivery and the `ObjectDisposedException`. The fatal-error handling and the back-off are read from the source: a fatal error can't be caused on demand against a real broker.
