// Copyright (c) Telexistence Inc.
// Licensed under the MIT license. See LICENSE.txt in the project root for more information.

#pragma once

#include "_exports.h"
#include <memory>

namespace signalr
{
    class server_stream_state;
    class hub_connection;
    class hub_connection_impl;

    // A stream of values from a hub method that returns IAsyncEnumerable<T> or ChannelReader<T>, started with
    // hub_connection::stream():
    //
    //   auto counter = connection.stream("Counter", { 10.0 },
    //       [](const signalr::value& item) { /* each item, in order */ },
    //       [](std::exception_ptr error) { /* once: nullptr when the hub method finished, else why the stream ended */ });
    //   counter->cancel();
    //
    // The stream runs until the hub method finishes, cancel() is called, or its connection is lost (a stream does
    // not survive reconnecting). Releasing the handle does not cancel the stream.
    class server_stream
    {
    public:
        SIGNALRCLIENT_API ~server_stream();

        server_stream(const server_stream&) = delete;
        server_stream& operator=(const server_stream&) = delete;

        // Asks the server to cancel the hub method, and ends the stream with an error unless it has already ended.
        // Once cancel() returns, the item callback no longer runs and the completion callback has run.
        SIGNALRCLIENT_API void cancel();

        // True once the stream has ended; its completion callback has run or is about to.
        SIGNALRCLIENT_API bool is_completed() const;

    private:
        friend class hub_connection;
        friend class hub_connection_impl;

        explicit server_stream(std::shared_ptr<server_stream_state> state);

        std::shared_ptr<server_stream_state> m_state;
    };
}
