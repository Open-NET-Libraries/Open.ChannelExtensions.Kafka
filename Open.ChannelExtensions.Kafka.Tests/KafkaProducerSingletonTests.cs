using Confluent.Kafka;

namespace Open.ChannelExtensions.Kafka.Tests;

public class KafkaProducerSingletonTests
{
	private static readonly ProducerConfig TestConfig = new()
	{
		BootstrapServers = "localhost:9092"
	};

	[Fact]
	public void Constructor_NullBuilderFactory_Throws()
	{
		Assert.Throws<ArgumentNullException>(() =>
			new KafkaProducerSingleton<string, string>(
				(Func<ProducerBuilder<string, string>>)null!, null));
	}

	[Fact]
	public async Task GetProducerAsync_ReturnsProducer()
	{
		using var singleton = new KafkaProducerSingleton<string, string>(TestConfig, null);
		var producer = await singleton.GetProducerAsync();
		Assert.NotNull(producer);
	}

	[Fact]
	public async Task GetProducerAsync_CalledTwice_ReturnsSameInstance()
	{
		using var singleton = new KafkaProducerSingleton<string, string>(TestConfig, null);
		var producer1 = await singleton.GetProducerAsync();
		var producer2 = await singleton.GetProducerAsync();
		Assert.Same(producer1, producer2);
	}

	[Fact]
	public async Task GetProducerAsync_ConcurrentCalls_ReturnsSameInstance()
	{
		int factoryCalls = 0;
		Func<ProducerBuilder<string, string>> factory = () =>
		{
			Interlocked.Increment(ref factoryCalls);
			return new ProducerBuilder<string, string>(TestConfig);
		};

		using var singleton = new KafkaProducerSingleton<string, string>(factory, null);

		var tasks = Enumerable.Range(0, 10)
			.Select(_ => singleton.GetProducerAsync())
			.ToArray();

		var producers = await Task.WhenAll(tasks);

		Assert.Equal(1, factoryCalls);
		Assert.All(producers, p => Assert.Same(producers[0], p));
	}

	[Fact]
	public async Task GetProducerAsync_AfterDispose_ThrowsObjectDisposedException()
	{
		var singleton = new KafkaProducerSingleton<string, string>(TestConfig, null);
		singleton.Dispose();

		await Assert.ThrowsAsync<ObjectDisposedException>(() => singleton.GetProducerAsync());
	}

	[Fact]
	public void Dispose_CanBeCalledMultipleTimes()
	{
		var singleton = new KafkaProducerSingleton<string, string>(TestConfig, null);
		singleton.Dispose();
		singleton.Dispose(); // Should not throw
	}

	[Fact]
	public void Dispose_BeforeGetProducer_DoesNotThrow()
	{
		var singleton = new KafkaProducerSingleton<string, string>(TestConfig, null);
		singleton.Dispose();
	}

	[Fact]
	public async Task Dispose_AfterGetProducer_DoesNotThrow()
	{
		var singleton = new KafkaProducerSingleton<string, string>(TestConfig, null);
		_ = await singleton.GetProducerAsync();
		singleton.Dispose();
	}

	[Fact]
	public async Task GetProducerAsync_WithBuilderFactory_WorksCorrectly()
	{
		Func<ProducerBuilder<string, string>> factory =
			() => new ProducerBuilder<string, string>(TestConfig);

		using var singleton = new KafkaProducerSingleton<string, string>(factory, null);
		var producer = await singleton.GetProducerAsync();
		Assert.NotNull(producer);
	}
}
