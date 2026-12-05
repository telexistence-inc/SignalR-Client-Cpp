// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#include "stdafx.h"
#include "loopback_server.h"
#include <chrono>

using boost::asio::ip::tcp;

loopback_server::loopback_server(session session)
    : m_acceptor(m_context, tcp::endpoint(boost::asio::ip::make_address("127.0.0.1"), 0)),
    m_port(m_acceptor.local_endpoint().port()), m_done_future(m_done.get_future().share())
{
    m_thread = std::thread([this, session]()
        {
            try
            {
                tcp::socket socket(m_context);
                m_acceptor.accept(socket);
                session(std::move(socket));
                m_done.set_value();
            }
            catch (...)
            {
                m_done.set_exception(std::current_exception());
            }
        });
}

loopback_server::~loopback_server()
{
    if (m_done_future.wait_for(std::chrono::seconds(0)) != std::future_status::ready)
    {
        // Closing the acceptor does not reliably wake a blocking accept(); a connection does.
        boost::asio::io_context context;
        tcp::socket unblock(context);
        boost::system::error_code ignored;
        unblock.connect(tcp::endpoint(boost::asio::ip::make_address("127.0.0.1"), m_port), ignored);
    }
    m_thread.join();
}

std::string loopback_server::url(const std::string& scheme, const std::string& target) const
{
    return scheme + "://127.0.0.1:" + std::to_string(m_port) + target;
}

void loopback_server::wait()
{
    if (m_done_future.wait_for(std::chrono::seconds(30)) != std::future_status::ready)
    {
        throw std::runtime_error("the loopback server session did not finish within 30 seconds");
    }
    m_done_future.get();
}

unsigned short unused_port()
{
    boost::asio::io_context context;
    tcp::acceptor acceptor(context, tcp::endpoint(boost::asio::ip::make_address("127.0.0.1"), 0));
    return acceptor.local_endpoint().port();
}
