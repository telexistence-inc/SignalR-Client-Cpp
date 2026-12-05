// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#pragma once

#include "url_target.h"
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl/stream_base.hpp>
#include <boost/beast/core/stream_traits.hpp>
#include <boost/beast/core/tcp_stream.hpp>
#include <boost/beast/ssl/ssl_stream.hpp>
#include <chrono>
#include <string>
#include <type_traits>
#include <utility>

namespace signalr
{
    using plain_stream = boost::beast::tcp_stream;
    using tls_stream = boost::beast::ssl_stream<boost::beast::tcp_stream>;

    // Resolves the target, connects the stream's socket and, for a tls_stream, runs the TLS handshake. Calls
    // handler(error_code, stage) with the stage that failed ("resolve", "connect" or "TLS handshake"). The resolver
    // and the stream must outlive the operation, which the caller ensures by capturing its owner in the handler.
    template <class Stream, class Handler>
    void async_connect_stream(boost::asio::ip::tcp::resolver& resolver, Stream& stream, const url_target& target,
        std::chrono::steady_clock::time_point deadline, Handler handler)
    {
        static_assert(std::is_same<Stream, plain_stream>::value || std::is_same<Stream, tls_stream>::value,
            "async_connect_stream supports plain_stream and tls_stream");

        resolver.async_resolve(target.host, target.port,
            [&stream, deadline, handler](const boost::system::error_code& ec, boost::asio::ip::tcp::resolver::results_type results) mutable
            {
                if (ec)
                {
                    handler(ec, "resolve");
                    return;
                }

                auto& socket = boost::beast::get_lowest_layer(stream);
                socket.expires_at(deadline);
                socket.async_connect(results,
                    [&stream, deadline, handler](const boost::system::error_code& ec, const boost::asio::ip::tcp::endpoint&) mutable
                    {
                        if (ec)
                        {
                            handler(ec, "connect");
                            return;
                        }

                        if constexpr (std::is_same<Stream, tls_stream>::value)
                        {
                            boost::beast::get_lowest_layer(stream).expires_at(deadline);
                            stream.async_handshake(boost::asio::ssl::stream_base::client,
                                [handler](const boost::system::error_code& ec) mutable
                                {
                                    handler(ec, "TLS handshake");
                                });
                        }
                        else
                        {
                            handler(ec, "connect");
                        }
                    });
            });
    }

    inline std::string describe_error(const char* stage, const url_target& target, const boost::system::error_code& ec)
    {
        return std::string(stage) + " to " + target.host_header + " failed: " + ec.message();
    }
}
