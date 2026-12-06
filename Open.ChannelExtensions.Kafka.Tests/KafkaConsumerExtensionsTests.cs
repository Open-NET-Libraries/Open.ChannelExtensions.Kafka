using Confluent.Kafka;
using NSubstitute;

namespace Open.ChannelExtensions.Kafka.Tests;

public class KafkaConsumerExtensionsTests
{
	private static ConsumeResult<string, string> MakeResult(string key, string value)
		=> new() { Message = new Message<string, string> { Key = key, Value = value } };

	#region ToChannelReader

	[Fact]
	public void ToChannelReader_NullConsumer_Throws()
	{
		IConsumer<string, string> consumer = null!;
		Assert.Throws<ArgumentNullException>(() =>
			consumer.ToChannelReader(10, TestContext.Current.CancellationToken));
	}

	[Theory]
	[InlineData(0)]
	[InlineData(-1)]
	[InlineData(-100)]
	public void ToChannelReader_InvalidCapacity_Throws(int capacity)
	{
		var consumer = Substitute.For<IConsumer<string, string>>();
		Assert.Throws<ArgumentOutOfRangeException>(() =>
			consumer.ToChannelReader(capacity, TestContext.Current.CancellationToken));
	}

	[Fact]
	public async Task ToChannelReader_MessagesFlowThrough()
	{
		var consumer = Substitute.For<IConsumer<string, string>>();
		using var cts = new CancellationTokenSource();
		var expected = MakeResult("k1", "v1");

		int callCount = 0;
		consumer.Consume(Arg.Any<CancellationToken>())
			.Returns(_ =>
			{
				if (Interlocked.Increment(ref callCount) == 1)
					return expected;
				cts.Cancel();
				throw new OperationCanceledException();
			});

		var reader = consumer.ToChannelReader(10, cts.Token);
		var result = await reader.ReadAsync(CancellationToken.None);

		Assert.Equal("k1", result.Message.Key);
		Assert.Equal("v1", result.Message.Value);
	}

	[Fact]
	public async Task ToChannelReader_MultipleMessages_AllReceived()
	{
		var consumer = Substitute.For<IConsumer<string, string>>();
		using var cts = new CancellationTokenSource();

		var messages = new[]
		{
			MakeResult("k1", "v1"),
			MakeResult("k2", "v2"),
			MakeResult("k3", "v3"),
		};

		int callCount = 0;
		consumer.Consume(Arg.Any<CancellationToken>())
			.Returns(_ =>
			{
				int i = Interlocked.Increment(ref callCount) - 1;
				if (i < messages.Length)
					return messages[i];
				cts.Cancel();
				throw new OperationCanceledException();
			});

		var reader = consumer.ToChannelReader(10, cts.Token);
		var received = new List<ConsumeResult<string, string>>();

		while (await reader.WaitToReadAsync(CancellationToken.None))
		{
			while (reader.TryRead(out var item))
				received.Add(item);
		}

		Assert.Equal(3, received.Count);
		Assert.Equal("k1", received[0].Message.Key);
		Assert.Equal("k2", received[1].Message.Key);
		Assert.Equal("k3", received[2].Message.Key);
	}

	[Fact]
	public async Task ToChannelReader_Cancellation_CompletesChannel()
	{
		var consumer = Substitute.For<IConsumer<string, string>>();

		consumer.Consume(Arg.Any<CancellationToken>())
			.Returns(_ => throw new OperationCanceledException());

		var reader = consumer.ToChannelReader(10, TestContext.Current.CancellationToken);

		var items = new List<ConsumeResult<string, string>>();
		while (await reader.WaitToReadAsync(CancellationToken.None))
		{
			while (reader.TryRead(out var item))
				items.Add(item);
		}

		Assert.Empty(items);
	}

	[Fact]
	public async Task ToChannelReader_ConsumerException_PropagatesViaChannel()
	{
		var consumer = Substitute.For<IConsumer<string, string>>();

		consumer.Consume(Arg.Any<CancellationToken>())
			.Returns(_ => throw new InvalidOperationException("Kafka error"));

		var reader = consumer.ToChannelReader(10, TestContext.Current.CancellationToken);

		await Assert.ThrowsAsync<InvalidOperationException>(() => reader.Completion);
	}

	// A token that is already cancelled must still complete the channel; otherwise readers wait forever.
	[Fact]
	public async Task ToChannelReader_PreCancelledToken_CompletesChannel()
	{
		var consumer = Substitute.For<IConsumer<string, string>>();
		using var cts = new CancellationTokenSource();
		cts.Cancel();

		var reader = consumer.ToChannelReader(10, cts.Token);

		await reader.Completion.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
		Assert.False(reader.TryRead(out _));
	}

	#endregion

	#region ToBufferedAsyncEnumerable

	[Theory]
	[InlineData(-1)]
	[InlineData(-10)]
	public void ToBufferedAsyncEnumerable_InvalidBufferSize_Throws(int bufferSize)
	{
		var consumer = Substitute.For<IConsumer<string, string>>();
		Assert.Throws<ArgumentOutOfRangeException>(() =>
			consumer.ToBufferedAsyncEnumerable(bufferSize, TestContext.Current.CancellationToken));
	}

	// A buffer size of 0 is valid: it means no buffering (the same as AsAsyncEnumerable).
	[Theory]
	[InlineData(0)]
	[InlineData(10)]
	public async Task ToBufferedAsyncEnumerable_MessagesFlowThrough(int bufferSize)
	{
		var consumer = Substitute.For<IConsumer<string, string>>();
		using var cts = new CancellationTokenSource();
		var expected = MakeResult("k1", "v1");

		int callCount = 0;
		consumer.Consume(Arg.Any<CancellationToken>())
			.Returns(_ =>
			{
				if (Interlocked.Increment(ref callCount) == 1)
					return expected;
				cts.Cancel();
				throw new OperationCanceledException();
			});

		var results = new List<ConsumeResult<string, string>>();
		await foreach (var r in consumer.ToBufferedAsyncEnumerable(bufferSize, cts.Token))
		{
			results.Add(r);
		}

		var item = Assert.Single(results);
		Assert.Equal("k1", item.Message.Key);
	}

	// The buffered path reads with CancellationToken.None, so it ends only when the channel completes.
	[Theory]
	[InlineData(0)]
	[InlineData(10)]
	public async Task ToBufferedAsyncEnumerable_PreCancelledToken_Ends(int bufferSize)
	{
		var consumer = Substitute.For<IConsumer<string, string>>();
		using var cts = new CancellationTokenSource();
		cts.Cancel();

		var e = consumer.ToBufferedAsyncEnumerable(bufferSize, cts.Token).GetAsyncEnumerator(TestContext.Current.CancellationToken);

		// Not disposed on timeout: disposing while MoveNextAsync is pending throws and would hide the TimeoutException.
		bool more = await e.MoveNextAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
		Assert.False(more);
		await e.DisposeAsync();
	}

	#endregion

	#region AsAsyncEnumerable

	[Fact]
	public async Task AsAsyncEnumerable_YieldsMessages()
	{
		var consumer = Substitute.For<IConsumer<string, string>>();

		int callCount = 0;
		consumer.Consume(Arg.Any<CancellationToken>())
			.Returns(_ =>
			{
				int n = Interlocked.Increment(ref callCount);
				if (n <= 2)
					return MakeResult($"k{n}", $"v{n}");
				throw new OperationCanceledException();
			});

		var results = new List<ConsumeResult<string, string>>();
		await foreach (var r in consumer.AsAsyncEnumerable(null, CancellationToken.None))
		{
			results.Add(r);
		}

		Assert.Equal(2, results.Count);
		Assert.Equal("k1", results[0].Message.Key);
		Assert.Equal("k2", results[1].Message.Key);
	}

	[Fact]
	public async Task AsAsyncEnumerable_PreCancelledToken_YieldsNothing()
	{
		var consumer = Substitute.For<IConsumer<string, string>>();
		using var cts = new CancellationTokenSource();
		cts.Cancel();

		var results = new List<ConsumeResult<string, string>>();
		await foreach (var r in consumer.AsAsyncEnumerable(null, cts.Token))
		{
			results.Add(r);
		}

		Assert.Empty(results);
	}

	#endregion

	#region ConsumeUntilCancelled

	[Fact]
	public async Task ConsumeUntilCancelled_PreCancelledToken_YieldsNothing()
	{
		using var cts = new CancellationTokenSource();
		cts.Cancel();

		Func<ConsumerBuilder<string, string>> factory =
			() => new ConsumerBuilder<string, string>(
				new ConsumerConfig { GroupId = "test", BootstrapServers = "localhost:9092" });

		var results = new List<ConsumeResult<string, string>>();
		await foreach (var r in factory.ConsumeUntilCancelled("topic", null, cts.Token))
		{
			results.Add(r);
		}

		Assert.Empty(results);
	}

	[Fact]
	public async Task ConsumeUntilCancelled_BuilderThrows_RetriesAndStopsOnCancel()
	{
		using var cts = new CancellationTokenSource();
		int buildAttempts = 0;

		Func<ConsumerBuilder<string, string>> factory = () =>
		{
			Interlocked.Increment(ref buildAttempts);
			cts.Cancel();
			throw new InvalidOperationException("Build failed");
		};

		var results = new List<ConsumeResult<string, string>>();
		await foreach (var r in factory.ConsumeUntilCancelled("topic", null, cts.Token))
		{
			results.Add(r);
		}

		Assert.Empty(results);
		Assert.True(buildAttempts >= 1);
	}

	[Fact]
	public async Task ConsumeUntilCancelled_MultipleTopics_PreCancelledToken_YieldsNothing()
	{
		using var cts = new CancellationTokenSource();
		cts.Cancel();

		Func<ConsumerBuilder<string, string>> factory =
			() => new ConsumerBuilder<string, string>(
				new ConsumerConfig { GroupId = "test", BootstrapServers = "localhost:9092" });

		var results = new List<ConsumeResult<string, string>>();
		await foreach (var r in factory.ConsumeUntilCancelled(["topic-a", "topic-b"], null, cts.Token))
		{
			results.Add(r);
		}

		Assert.Empty(results);
	}

	#endregion
}
