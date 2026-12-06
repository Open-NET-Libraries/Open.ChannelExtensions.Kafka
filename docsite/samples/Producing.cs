namespace Samples;

public static class Producing
{
    /// <summary>Uses the singleton without dependency injection. Returns what Program.cs checks.</summary>
    public static async Task<(PersistenceStatus status, bool shared, Exception? afterDispose)> Singleton(string topic)
    {
        KafkaProducerSingleton<string, string> singleton;
        PersistenceStatus status;
        bool shared;
        {
            #region singleton
            using var producers = new KafkaProducerSingleton<string, string>(
                new ProducerConfig { BootstrapServers = "localhost:9092" },
                logger: null);

            IProducer<string, string> producer = await producers.GetProducerAsync();
            DeliveryResult<string, string> delivered = await producer.ProduceAsync(topic,
                new Message<string, string> { Key = "1", Value = "hello" });
            #endregion
            status = delivered.Status;
            shared = ReferenceEquals(producer, await producers.GetProducerAsync());
            singleton = producers;
        }

        Exception? afterDispose = null;
        try { await singleton.GetProducerAsync(); }
        catch (Exception ex) { afterDispose = ex; }
        return (status, shared, afterDispose);
    }
}
