// Copyright (c) Telexistence Inc.
// Licensed under the MIT license. See LICENSE.txt in the project root for more information.

#pragma once

#include "_exports.h"
#include "signalr_value.h"
#include <exception>
#include <functional>
#include <memory>
#include <string>

namespace signalr
{
    class client_stream_state;
    class hub_connection_impl;

    // What a lost connection does to the client streams of a hub_connection::send().
    enum class on_connection_lost
    {
        // The streams end: writes report an error.
        end_streams,
        // With automatic reconnect, the streams outlive the connection. While reconnecting, writes report an error
        // and the item is dropped. Once reconnected, the hub method is called again with the same arguments: it
        // starts over and receives what is written from then on. For streams where only the latest item counts,
        // such as camera frames. The streams end when the connection stops for good.
        restart_after_reconnect,
    };

    // A stream of values from the client to a hub method parameter of type IAsyncEnumerable<T> or
    // ChannelReader<T>. Pass it to hub_connection::send() or invoke(), then write() items and complete() it:
    //
    //   auto stream = signalr::client_stream::create();
    //   connection.invoke("Upload", { "camera" }, { stream }, on_result);
    //   stream->write("frame 1");
    //   stream->complete();
    //
    // Items written before the invocation is sent are queued and sent after it, in order. A stream belongs to
    // one invocation; once that invocation completed or its connection was lost, writes report an error.
    class client_stream
    {
    public:
        SIGNALRCLIENT_API static std::shared_ptr<client_stream> create();

        SIGNALRCLIENT_API ~client_stream();

        client_stream(const client_stream&) = delete;
        client_stream& operator=(const client_stream&) = delete;

        // The callback reports whether the item was handed to the connection.
        SIGNALRCLIENT_API void write(const signalr::value& item, std::function<void(std::exception_ptr)> callback = nullptr);

        // Ends the stream; the hub method's enumeration ends normally.
        SIGNALRCLIENT_API void complete(std::function<void(std::exception_ptr)> callback = nullptr);

        // Ends the stream with an error; the hub method's enumeration throws.
        SIGNALRCLIENT_API void complete(const std::string& error, std::function<void(std::exception_ptr)> callback = nullptr);

        // True after complete(), or once the stream failed.
        SIGNALRCLIENT_API bool is_completed() const;

    private:
        friend class hub_connection_impl;

        client_stream();

        std::shared_ptr<client_stream_state> m_state;
    };
}
