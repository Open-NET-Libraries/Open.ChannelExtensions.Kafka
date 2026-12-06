# Release notes

## 2.0.0

- **.NET 10 and .NET 11 targets.** The package now targets .NET Standard 2.0 and 2.1, .NET 8, 9, 10 and 11.
- **Current dependencies.** Every dependency is updated to its newest version: Open.ChannelExtensions 11.0.0, Confluent.Kafka 2.16.0 and Microsoft.Extensions.Logging.Abstractions 11.0.0. On .NET 8 and .NET 9, which the 11.0 Microsoft.Extensions packages do not support, it is 10.0.15. On .NET 11 it is not a package dependency at all, because .NET 11 includes it.
- **No public API change.** It is a major version because you now need Open.ChannelExtensions 11 and Confluent.Kafka 2.16.
- **A cancelled token no longer hangs the channel.** When the token passed to `ToChannelReader` or `ToBufferedAsyncEnumerable` was already cancelled, the channel never completed, so reading it waited forever. It now completes at once ([#2](https://github.com/Open-NET-Libraries/Open.ChannelExtensions.Kafka/pull/2)).

## Earlier versions

See the [version history on NuGet](https://www.nuget.org/packages/Open.ChannelExtensions.Kafka#versions-body-tab) and the [commits on GitHub](https://github.com/Open-NET-Libraries/Open.ChannelExtensions.Kafka/commits/main).
