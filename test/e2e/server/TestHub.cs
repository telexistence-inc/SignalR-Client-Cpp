// Copyright (c) Telexistence Inc.
// Licensed under the MIT license. See LICENSE.txt in the project root for more information.

using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
using Microsoft.AspNetCore.SignalR;

public class TestHub : Hub
{
    public string Echo(string message) => message;

    public Task EchoToCaller(string message) => Clients.Caller.SendAsync("Echoed", message);

    public string? GetHeader(string name) => Context.GetHttpContext()?.Request.Headers[name].ToString();

    // Kicks the caller: the server sends a close message that does not allow reconnecting.
    public void Abort() => Context.Abort();

    // Cuts the caller's connection without a close message, like a network failure.
    public void DropConnection() => Context.GetHttpContext()?.Abort();

    // Client-to-server streaming: joins what the client streamed, once the client completed the stream.
    public async Task<string> Concat(string separator, IAsyncEnumerable<string> parts)
    {
        var received = new List<string>();
        await foreach (var part in parts)
        {
            received.Add(part);
        }
        return string.Join(separator, received);
    }

    public async Task<string> ConcatTwo(ChannelReader<string> first, ChannelReader<string> second)
    {
        var received = new List<string>();
        await foreach (var part in first.ReadAllAsync())
        {
            received.Add(part);
        }
        await foreach (var part in second.ReadAllAsync())
        {
            received.Add(part);
        }
        return string.Join(",", received);
    }

    public async Task UploadToCaller(IAsyncEnumerable<string> parts)
    {
        await Clients.Caller.SendAsync("Uploaded", await Concat(",", parts));
    }

    // Sends every item back to the caller as it arrives, for a stream that stays open, such as camera frames.
    public async Task Relay(IAsyncEnumerable<string> parts)
    {
        await foreach (var part in parts)
        {
            await Clients.Caller.SendAsync("Relayed", part);
        }
    }

    // Server-to-client streaming: 0, 1, ... count - 1.
    public async IAsyncEnumerable<int> Counter(int count, int delayMs, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        for (var i = 0; i < count; i++)
        {
            yield return i;
            await Task.Delay(delayMs, cancellationToken);
        }
    }

    public ChannelReader<string> Letters(string letters)
    {
        var channel = Channel.CreateUnbounded<string>();
        foreach (var letter in letters)
        {
            channel.Writer.TryWrite(letter.ToString());
        }
        channel.Writer.Complete();
        return channel.Reader;
    }

    public async IAsyncEnumerable<string> FailAfter(string item)
    {
        yield return item;
        await Task.Yield();
        throw new HubException("stream failed");
    }

    // Streams until the client cancels; StreamWasCanceled() tells whether the cancellation reached the hub method.
    public async IAsyncEnumerable<int> Forever([EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var connectionId = Context.ConnectionId;
        using var registration = cancellationToken.Register(() => CanceledStreams[connectionId] = true);
        for (var i = 0; ; i++)
        {
            yield return i;
            await Task.Delay(50, cancellationToken);
        }
    }

    public bool StreamWasCanceled() => CanceledStreams.ContainsKey(Context.ConnectionId);

    private static readonly ConcurrentDictionary<string, bool> CanceledStreams = new();

    // Both directions: streams back what the client streams, in upper case.
    public async IAsyncEnumerable<string> Upper(IAsyncEnumerable<string> parts)
    {
        await foreach (var part in parts)
        {
            yield return part.ToUpperInvariant();
        }
    }
}
