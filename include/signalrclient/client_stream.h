// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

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
