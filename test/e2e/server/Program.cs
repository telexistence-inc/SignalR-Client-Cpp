// Copyright (c) Telexistence Inc.
// Licensed under the MIT license. See LICENSE.txt in the project root for more information.

// SignalR server for the C++ client's end-to-end tests (test/e2e). Listens on ASPNETCORE_URLS
// (default http://localhost:5000) with the hub at /testhub and a readiness probe at /health.

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSignalR().AddMessagePackProtocol();

var app = builder.Build();
app.MapGet("/health", () => "ok");
app.MapHub<TestHub>("/testhub");
app.Run();
