// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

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
}
