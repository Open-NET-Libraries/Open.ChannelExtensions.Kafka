using static Samples.Steps;

namespace Samples;

public static class BeforeAfter
{
    /// <summary>The first pipeline written with Confluent.Kafka and System.Threading.Channels alone, for the "Before and after" page.</summary>
    public static async Task<long> Plain(ConsumerConfig config, string topic, CancellationToken stop)
    {
        #region plain_pipeline
        using var consumer = new ConsumerBuilder<string, string>(config).Build();
        consumer.Subscribe(topic);

        var channel = Channel.CreateBounded<ConsumeResult<string, string>>(1000);
        _ = Task.Run(async () =>
        {
            try
            {
                while (true)
                    await channel.Writer.WriteAsync(consumer.Consume(stop), stop);
            }
            catch (OperationCanceledException)
            {
                channel.Writer.Complete();
            }
            catch (Exception ex)
            {
                channel.Writer.Complete(ex);
            }
        });

        long batches = 0;
        var batch = new List<Order>(100);
        await foreach (ConsumeResult<string, string> result in channel.Reader.ReadAllAsync())
        {
            batch.Add(JsonSerializer.Deserialize<Order>(result.Message.Value)!);
            if (batch.Count == 100)
            {
                await SaveAsync(batch);
                batches++;
                batch = new List<Order>(100);
            }
        }

        if (batch.Count > 0)
        {
            await SaveAsync(batch);
            batches++;
        }

        consumer.Close();
        #endregion
        return batches;
    }
}
