// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#pragma once

#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <exception>
#include <functional>
#include <future>
#include <string>
#include <thread>

// Accepts one TCP connection on 127.0.0.1 and runs the session on a server thread with blocking Beast calls.
class loopback_server
{
public:
    using session = std::function<void(boost::asio::ip::tcp::socket)>;

    explicit loopback_server(session session);
    ~loopback_server();

    loopback_server(const loopback_server&) = delete;
    loopback_server& operator=(const loopback_server&) = delete;

    unsigned short port() const { return m_port; }
    std::string url(const std::string& scheme, const std::string& target = "/") const;

    // Waits for the session to return; rethrows what it threw (e.g. a failed expectation about the request).
    void wait();

private:
    boost::asio::io_context m_context;
    boost::asio::ip::tcp::acceptor m_acceptor;
    unsigned short m_port;
    std::promise<void> m_done;
    std::shared_future<void> m_done_future;
    std::thread m_thread;
};

// A port nothing listens on.
unsigned short unused_port();
