// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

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
}
