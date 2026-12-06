using Microsoft.Extensions.Logging;
using static Samples.Steps;

namespace Samples;

public static class Resilient
{
    public static async Task<long> ConsumeUntilCancelled(ConsumerConfig config, string topic, ILogger logger, CancellationToken stop)
    {
        long count = 0;
        #region consume_until_cancelled
        Func<ConsumerBuilder<string, string>> newConsumer =
            () => new ConsumerBuilder<string, string>(config);

        await foreach (ConsumeResult<string, string> result in newConsumer.ConsumeUntilCancelled(topic, logger, stop))
        {
            await SaveAsync(result.Message.Value);
            count++;
        }
        #endregion
        return count;
    }
}
