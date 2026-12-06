# API reference

The reference is generated from the code and its XML documentation on every build, using the `net10.0` target. The other targets expose the same public API.

- <xref:Open.ChannelExtensions.Kafka.KafkaConsumerExtensions>: `ToChannelReader`, `ToBufferedAsyncEnumerable`, `AsAsyncEnumerable` and `ConsumeUntilCancelled`.
- <xref:Open.ChannelExtensions.Kafka.KafkaProducerSingleton`2>: one shared producer, rebuilt after a fatal error.
- <xref:Open.ChannelExtensions.Kafka.IKafkaProducerProvider`2>: what to inject to get the producer.
- <xref:Open.ChannelExtensions.Kafka.KafkaConfigExtensions>: `AddKafkaProducer`, the dependency-injection registration.

Start from the [namespace](xref:Open.ChannelExtensions.Kafka) in the table of contents.
