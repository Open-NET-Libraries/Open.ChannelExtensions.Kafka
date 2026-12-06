using static Samples.Steps;

namespace Samples;

public static class Consuming
{
    public static async Task<long> ReadConcurrently(IConsumer<string, string> consumer, CancellationToken stop)
    {
        #region read_concurrently
        long saved = await consumer
            .ToChannelReader(capacity: 100, cancellationToken: stop)
            .ReadAllConcurrentlyAsync(maxConcurrency: 4, result => SaveAsync(result.Message.Value));
        #endregion
        return saved;
    }

    /// <summary>Not shown: checks the "Before and after" page's claim that saving four batches at a time is one call.</summary>
    public static async Task<long> BatchesConcurrently(IConsumer<string, string> consumer, CancellationToken stop)
        => await consumer
            .ToChannelReader(capacity: 1000, cancellationToken: stop)
            .Transform(result => JsonSerializer.Deserialize<Order>(result.Message.Value)!)
            .Batch(100)
            .ReadAllConcurrentlyAsync(4, SaveAsync);

    public static async Task<long> Buffered(IConsumer<string, string> consumer, CancellationToken stop)
    {
        #region buffered
        long count = 0;
        await foreach (ConsumeResult<string, string> result in consumer.ToBufferedAsyncEnumerable(bufferSize: 100, stop))
        {
            await SaveAsync(result.Message.Value);
            count++;
        }
        #endregion
        return count;
    }

    public static async Task<List<Order>> Unbuffered(IConsumer<string, string> consumer, CancellationToken stop)
    {
        #region unbuffered
        List<Order> firstTen = await consumer
            .AsAsyncEnumerable(logger: null, stop)
            .Select(result => JsonSerializer.Deserialize<Order>(result.Message.Value)!)
            .Where(order => !order.IsTest)
            .Take(10)
            .ToListAsync(stop);
        #endregion
        return firstTen;
    }

    /// <summary>Consumes JSON values with an Int32 deserializer, so the first message fails to deserialize.</summary>
    public static async Task<ConsumeException?> ConsumeError(IConsumer<string, int> consumer, CancellationToken stop)
    {
        ConsumeException? error = null;
        #region consume_error
        try
        {
            await consumer
                .ToChannelReader(capacity: 100, cancellationToken: stop)
                .ReadAll(result => Save(result.Message.Value));
        }
        catch (ConsumeException ex)
        {
            // The message could not be deserialized. ex.ConsumerRecord holds its raw bytes and offset.
            error = ex;
        }
        #endregion
        return error;
    }
}
