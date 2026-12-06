using Microsoft.Extensions.DependencyInjection;
using static Samples.Steps;

namespace Samples;

public static class GettingStarted
{
    public static ConsumerConfig ConsumerConfig()
    {
        #region consumer_config
        var config = new ConsumerConfig
        {
            BootstrapServers = "localhost:9092",
            GroupId = "order-savers",
            AutoOffsetReset = AutoOffsetReset.Earliest
        };
        #endregion
        return config;
    }

    public static ServiceProvider RegisterProducer()
    {
        var services = new ServiceCollection();
        #region register_producer
        services.AddKafkaProducer<string, string>(_ =>
            new ProducerConfig { BootstrapServers = "localhost:9092" });
        #endregion
        return services.BuildServiceProvider();
    }

    /// <summary>Sends the orders as JSON, keyed by order id. Returns how many messages were still undelivered after the flush.</summary>
    public static async Task<int> PublishOrders(IKafkaProducerProvider<string, string> producers, string topic, int count)
    {
        #region publish_orders
        IProducer<string, string> producer = await producers.GetProducerAsync();

        foreach (Order order in Orders(count))
        {
            producer.Produce(topic, new Message<string, string>
            {
                Key = order.Id.ToString(),
                Value = JsonSerializer.Serialize(order)
            });
        }

        int undelivered = producer.Flush(TimeSpan.FromSeconds(30));
        #endregion
        return undelivered;
    }

    /// <summary>The first scene of the banner: consume the orders into a channel, and save them 100 at a time until stopped.</summary>
    public static async Task<long> FirstPipeline(ConsumerConfig config, string topic, CancellationToken stop)
    {
        #region first_pipeline
        using var consumer = new ConsumerBuilder<string, string>(config).Build();
        consumer.Subscribe(topic);

        long batches = await consumer
            .ToChannelReader(capacity: 1000, cancellationToken: stop)
            .Transform(result => JsonSerializer.Deserialize<Order>(result.Message.Value)!)
            .Batch(100)
            .ReadAllAsync(SaveAsync);

        consumer.Close();
        #endregion
        return batches;
    }
}
