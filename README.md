> [!WARNING]
> This project is in alpha mode and not recommended for production use. Use at your own risk.

# ASP.NET Core SignalR C++ Client

A C++17 client for [ASP.NET Core SignalR](https://learn.microsoft.com/aspnet/core/signalr/introduction) hubs.
This is Telexistence's fork of [aspnet/SignalR-Client-Cpp](https://github.com/aspnet/SignalR-Client-Cpp). Unlike
upstream, it connects out of the box: it has built-in HTTP and WebSocket clients on
[Boost.Beast](https://www.boost.org/libs/beast) (TLS through OpenSSL), instead of cpprestsdk.

```cpp
auto connection = signalr::hub_connection_builder::create("https://example.com/hub").build();
```

That is all a consumer needs: JSON hub protocol over WebSockets, negotiation included. MessagePack is
available with `with_messagepack_hub_protocol()` when the library is built with `-DUSE_MSGPACK=ON`.

## Build

Linux is what this fork builds and tests (Ubuntu 22.04 and 26.04 in CI). Install the dependencies,
then build with CMake:

```bash
sudo apt-get install build-essential cmake ninja-build libboost-dev libssl-dev libjsoncpp-dev \
  libmsgpack-cxx-dev   # Ubuntu 22.04: libmsgpack-dev
git submodule update --init
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DUSE_MSGPACK=ON -DJSONCPP_LIB=jsoncpp_lib
cmake --build build
sudo cmake --install build
```

The library ends up as `libmicrosoft-signalr.so.1`. Boost and OpenSSL are private dependencies: a
consumer only needs the headers, the library and jsoncpp.

| Option | Description | Default |
| --- | --- | --- |
| `-DUSE_BEAST` | Built-in HTTP and WebSocket clients (needs Boost 1.74+ and OpenSSL). Without them, `build()` requires `with_http_client_factory()` and `with_websocket_factory()`. | `ON` |
| `-DUSE_MSGPACK` | MessagePack hub protocol (needs msgpack-cxx, or msgpack 3 on Ubuntu 22.04) | `OFF` |
| `-DJSONCPP_LIB` | jsoncpp's CMake target: `jsoncpp_lib` for the shared library (Ubuntu), `jsoncpp_static` for a static one | `jsoncpp_static` (`jsoncpp_lib` on Windows) |
| `-DBUILD_TESTING` | Unit tests and end-to-end tests | `ON` |
| `-DBUILD_SAMPLES` | The sample in `samples/HubConnectionSample` | `OFF` |
| `-DWERROR` / `-DWALL` | Warnings as errors / all warnings | `ON` |
| `-DINJECT_HEADER_AFTER_STDAFX=<header>` | Adds a header after `stdafx.h`, e.g. to replace `new` and `delete` | none |

Other platforms may work through [vcpkg](https://github.com/microsoft/vcpkg) (`vcpkg.json` lists the
dependencies), but are not tested.

## Use

```cmake
find_package(microsoft-signalr REQUIRED)
target_link_libraries(my_target PRIVATE microsoft-signalr::microsoft-signalr)
```

```cpp
#include <future>
#include <iostream>
#include "signalrclient/hub_connection_builder.h"

int main()
{
    auto connection = signalr::hub_connection_builder::create("http://localhost:5000/hub").build();

    connection.on("Echoed", [](const std::vector<signalr::value>& arguments)
    {
        std::cout << arguments[0].as_string() << std::endl;
    });

    std::promise<void> started;
    connection.start([&started](std::exception_ptr exception)
    {
        if (exception) { started.set_exception(exception); } else { started.set_value(); }
    });
    started.get_future().get();

    std::promise<signalr::value> result;
    connection.invoke("Echo", { "Hello world" }, [&result](const signalr::value& value, std::exception_ptr exception)
    {
        if (exception) { result.set_exception(exception); } else { result.set_value(value); }
    });
    std::cout << result.get_future().get().as_string() << std::endl;

    std::promise<void> stopped;
    connection.stop([&stopped](std::exception_ptr) { stopped.set_value(); });
    stopped.get_future().get();
}
```

### Configuration

`signalr_client_config` goes to `connection.set_client_config(config)` before `start()`:

- `get_http_headers()` / `set_http_headers()`: sent with the negotiate request and the WebSocket upgrade, e.g.
  `Authorization`.
- `set_tls_verify_peer(false)` turns off certificate verification (for development servers only).
  `set_tls_ca_file(path)` adds a PEM file of trusted CAs to the system store, e.g. an internal CA.
- `set_handshake_timeout()`, `set_server_timeout()`, `set_keepalive_interval()`: as in the other SignalR clients.
- `set_scheduler()`: where callbacks run, see below.

### Reconnecting

By default a lost connection ends in the disconnected callback. With automatic reconnect, the connection
retries instead, like the .NET and JavaScript clients' `withAutomaticReconnect()`:

```cpp
auto connection = signalr::hub_connection_builder::create(url)
    .with_automatic_reconnect()   // retries after 0, 2, 10 and 30 seconds, then gives up
    .build();

connection.set_reconnecting([](std::exception_ptr error) { /* connection lost, retrying */ });
connection.set_reconnected([](const std::string& connection_id) { /* connected again */ });
connection.set_disconnected([](std::exception_ptr error) { /* stopped, or gave up retrying */ });
```

- `with_automatic_reconnect({ 0s, 1s, 5s })` retries once per delay.
- `with_automatic_reconnect(std::make_shared<signalr::backoff_reconnect_policy>(1s, 30s))` retries right away,
  then after 1, 2, 4 … seconds, at most 30 seconds apart, and never gives up (pass a third argument to cap
  the attempts). That suits a client that must stay connected.
- Any other strategy: derive from `signalr::reconnect_policy` and implement `next_retry_delay()`.

While retrying, the state is `connection_state::reconnecting`. `invoke()` and `send()` fail fast then; handlers
registered with `on()` keep working after reconnecting. `stop()` ends the retrying, and `start()` is refused
until it has. The connection does not retry after `stop()`, after a failed `start()`, or when the server closes
it without allowing a reconnect (as `Context.Abort()` does in a hub).

### Streaming to the server

A `client_stream` feeds a hub method parameter of type `IAsyncEnumerable<T>` or `ChannelReader<T>`. Pass
streams after the regular arguments, then write items and complete the stream:

```cpp
// public async Task<string> Upload(string name, IAsyncEnumerable<string> lines)
auto lines = signalr::client_stream::create();
connection.invoke("Upload", { "log.txt" }, { lines }, [](const signalr::value& result, std::exception_ptr error) { });

lines->write("first line");
lines->write("second line");
lines->complete();              // or complete("reason"): the hub method's enumeration throws
```

`send()` takes streams the same way. Items written before the invocation goes out are queued and sent after it,
in order; `write()` and `complete()` take an optional callback that reports whether the item was sent. A stream
belongs to one invocation and ends with it: writes fail once the invocation completed, or once its connection
was lost (a stream does not survive reconnecting). Streaming from the server to the client is not supported.

### Threads

All I/O runs on one internal thread. Callbacks (`on` handlers, `invoke`/`send`/`start`/`stop` completions, the
disconnected, reconnecting and reconnected callbacks) never run on it: they run on the connection's scheduler, by default a pool of five worker
threads. Don't block a callback for long, though; while it blocks, it holds a worker thread, and messages of a
connection are processed one after the other.

## Test

`signalrclienttests` holds the unit tests, including tests of the Beast clients against an in-process server.
`signalrclient_e2e_tests` runs against the ASP.NET Core hub in `test/e2e/server` and skips unless
`SIGNALR_TEST_URL` points at it. `eng/ci/build-and-test.sh` builds and runs both, as CI does:

```bash
dotnet run --project test/e2e/server --urls http://127.0.0.1:5000 &
docker run --rm --network host -e SIGNALR_TEST_URL=http://127.0.0.1:5000/testhub \
  -v "$PWD":/src -w /src ubuntu:26.04 eng/ci/build-and-test.sh --install-deps
```
