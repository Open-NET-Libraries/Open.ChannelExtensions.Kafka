using Confluent.Kafka;
using Microsoft.Extensions.DependencyInjection;

namespace Open.ChannelExtensions.Kafka.Tests;

public class KafkaConfigExtensionsTests
{
	[Fact]
	public void AddKafkaProducer_WithConfig_RegistersProvider()
	{
		var services = new ServiceCollection();
		services.AddKafkaProducer<string, string>(
			sp => new ProducerConfig { BootstrapServers = "localhost:9092" });

		var provider = services.BuildServiceProvider();
		var instance = provider.GetService<IKafkaProducerProvider<string, string>>();
		Assert.NotNull(instance);
	}

	[Fact]
	public void AddKafkaProducer_WithBuilderFactory_RegistersProvider()
	{
		var services = new ServiceCollection();
		services.AddKafkaProducer<string, string>(
			sp => () => new ProducerBuilder<string, string>(
				new ProducerConfig { BootstrapServers = "localhost:9092" }));

		var provider = services.BuildServiceProvider();
		var instance = provider.GetService<IKafkaProducerProvider<string, string>>();
		Assert.NotNull(instance);
	}

	[Fact]
	public void AddKafkaProducer_CalledTwice_FirstRegistrationWins()
	{
		var services = new ServiceCollection();
		services.AddKafkaProducer<string, string>(
			sp => new ProducerConfig { BootstrapServers = "host1:9092" });
		services.AddKafkaProducer<string, string>(
			sp => new ProducerConfig { BootstrapServers = "host2:9092" });

		// TryAddSingleton means only the first registration is used.
		var descriptors = services.Where(
			d => d.ServiceType == typeof(IKafkaProducerProvider<string, string>));
		Assert.Single(descriptors);
	}

	[Fact]
	public void AddKafkaProducer_ReturnsSameServiceCollection()
	{
		var services = new ServiceCollection();
		var result = services.AddKafkaProducer<string, string>(
			sp => new ProducerConfig { BootstrapServers = "localhost:9092" });
		Assert.Same(services, result);
	}
}
