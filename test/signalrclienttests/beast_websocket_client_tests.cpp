// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#include "stdafx.h"
#include "beast/beast_websocket_client.h"
#include "loopback_server.h"
#include "test_utils.h"
#include "signalrclient/signalr_exception.h"
#include "signalrclient/web_exception.h"
#include <boost/beast/core/buffers_to_string.hpp>
#include <boost/beast/core/flat_buffer.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/websocket.hpp>

using namespace signalr;
namespace beast = boost::beast;
namespace http = boost::beast::http;
namespace websocket = boost::beast::websocket;
using boost::asio::ip::tcp;

namespace
{
    std::exception_ptr start_and_wait(websocket_client& client, const std::string& url)
    {
        std::promise<std::exception_ptr> done;
        client.start(url, [&done](std::exception_ptr exception) { done.set_value(exception); });
        return done.get_future().get();
    }

    std::exception_ptr send_and_wait(websocket_client& client, const std::string& payload, transfer_format format)
    {
        std::promise<std::exception_ptr> done;
        client.send(payload, format, [&done](std::exception_ptr exception) { done.set_value(exception); });
        return done.get_future().get();
    }

    std::exception_ptr stop_and_wait(websocket_client& client)
    {
        std::promise<std::exception_ptr> done;
        client.stop([&done](std::exception_ptr exception) { done.set_value(exception); });
        return done.get_future().get();
    }

    std::future<std::pair<std::string, std::exception_ptr>> receive(websocket_client& client)
    {
        auto done = std::make_shared<std::promise<std::pair<std::string, std::exception_ptr>>>();
        client.receive([done](const std::string& message, std::exception_ptr exception) { done->set_value({ message, exception }); });
        return done->get_future();
    }

    std::string error_message(std::exception_ptr exception)
    {
        try
        {
            std::rethrow_exception(exception);
        }
        catch (const std::exception& e)
        {
            return e.what();
        }
    }

    // Accepts the upgrade and echoes every message with its frame type until the client closes.
    void echo_session(tcp::socket socket, http::request<http::string_body>* upgrade_request = nullptr)
    {
        websocket::stream<tcp::socket> ws(std::move(socket));
        beast::flat_buffer buffer;
        http::request<http::string_body> request;
        http::read(ws.next_layer(), buffer, request);
        ws.accept(request);
        if (upgrade_request)
        {
            *upgrade_request = request;
        }

        while (true)
        {
            beast::flat_buffer message;
            boost::system::error_code ec;
            ws.read(message, ec);
            if (ec == websocket::error::closed)
            {
                return;
            }
            if (ec)
            {
                throw boost::system::system_error(ec);
            }
            ws.text(ws.got_text());
            ws.write(message.data());
        }
    }
}

TEST(beast_websocket_client, sends_headers_and_echoes_text_messages)
{
    http::request<http::string_body> upgrade_request;
    loopback_server server([&upgrade_request](tcp::socket socket) { echo_session(std::move(socket), &upgrade_request); });

    signalr_client_config config;
    config.get_http_headers()["Authorization"] = "Bearer token";
    auto client = create_beast_websocket_client(config);

    ASSERT_EQ(nullptr, start_and_wait(*client, server.url("ws", "/hub?id=abc")));
    auto received = receive(*client);
    ASSERT_EQ(nullptr, send_and_wait(*client, "{\"protocol\":\"json\",\"version\":1}\x1e", transfer_format::text));

    auto message = received.get();
    ASSERT_EQ(nullptr, message.second);
    ASSERT_EQ("{\"protocol\":\"json\",\"version\":1}\x1e", message.first);

    // The pending receive completes with an error once the connection is closed.
    auto pending = receive(*client);
    ASSERT_EQ(nullptr, stop_and_wait(*client));
    ASSERT_NE(nullptr, pending.get().second);
    server.wait();

    ASSERT_EQ("/hub?id=abc", std::string(upgrade_request.target()));
    ASSERT_EQ("Bearer token", std::string(upgrade_request[http::field::authorization]));
    ASSERT_NE(std::string::npos, std::string(upgrade_request[http::field::user_agent]).find("SignalR"));
}

TEST(beast_websocket_client, echoes_binary_messages)
{
    loopback_server server([](tcp::socket socket) { echo_session(std::move(socket)); });
    auto client = create_beast_websocket_client(signalr_client_config());

    ASSERT_EQ(nullptr, start_and_wait(*client, server.url("ws")));
    const std::string payload("\x00\x01\x02\xff", 4);
    auto received = receive(*client);
    ASSERT_EQ(nullptr, send_and_wait(*client, payload, transfer_format::binary));
    ASSERT_EQ(payload, received.get().first);

    ASSERT_EQ(nullptr, stop_and_wait(*client));
    server.wait();
}

TEST(beast_websocket_client, keeps_the_order_of_concurrent_sends)
{
    std::vector<std::string> received;
    loopback_server server([&received](tcp::socket socket)
        {
            websocket::stream<tcp::socket> ws(std::move(socket));
            ws.accept();
            while (true)
            {
                beast::flat_buffer message;
                boost::system::error_code ec;
                ws.read(message, ec);
                if (ec)
                {
                    return;
                }
                received.push_back(beast::buffers_to_string(message.data()));
            }
        });
    auto client = create_beast_websocket_client(signalr_client_config());
    ASSERT_EQ(nullptr, start_and_wait(*client, server.url("ws")));

    std::vector<std::shared_ptr<std::promise<std::exception_ptr>>> sends;
    for (int i = 0; i < 200; ++i)
    {
        auto done = std::make_shared<std::promise<std::exception_ptr>>();
        sends.push_back(done);
        client->send(std::to_string(i), transfer_format::text, [done](std::exception_ptr exception) { done->set_value(exception); });
    }
    for (auto& send : sends)
    {
        ASSERT_EQ(nullptr, send->get_future().get());
    }
    ASSERT_EQ(nullptr, stop_and_wait(*client));
    server.wait();

    ASSERT_EQ(200u, received.size());
    for (int i = 0; i < 200; ++i)
    {
        ASSERT_EQ(std::to_string(i), received[static_cast<size_t>(i)]);
    }
}

TEST(beast_websocket_client, server_close_fails_receive_and_stop_completes_inline)
{
    loopback_server server([](tcp::socket socket)
        {
            websocket::stream<tcp::socket> ws(std::move(socket));
            ws.accept();
            ws.close(websocket::close_reason(websocket::close_code::going_away, "shutting down"));
            beast::flat_buffer drain;
            boost::system::error_code ec;
            ws.read(drain, ec);
        });
    auto client = create_beast_websocket_client(signalr_client_config());
    ASSERT_EQ(nullptr, start_and_wait(*client, server.url("ws")));

    auto message = receive(*client).get();
    ASSERT_NE(nullptr, message.second);
    ASSERT_NE(std::string::npos, error_message(message.second).find("code 1001: shutting down"));

    // websocket_transport blocks on stop() inside its receive callback, so it must not need the I/O thread.
    bool stopped = false;
    client->stop([&stopped](std::exception_ptr exception)
        {
            ASSERT_EQ(nullptr, exception);
            stopped = true;
        });
    ASSERT_TRUE(stopped);

    ASSERT_NE(nullptr, send_and_wait(*client, "late", transfer_format::text));
    server.wait();
}

TEST(beast_websocket_client, declined_upgrade_reports_status_code)
{
    loopback_server server([](tcp::socket socket)
        {
            beast::flat_buffer buffer;
            http::request<http::string_body> request;
            http::read(socket, buffer, request);
            http::response<http::string_body> response(http::status::unauthorized, 11);
            response.prepare_payload();
            http::write(socket, response);
        });
    auto client = create_beast_websocket_client(signalr_client_config());

    auto exception = start_and_wait(*client, server.url("ws"));
    server.wait();

    ASSERT_NE(nullptr, exception);
    try
    {
        std::rethrow_exception(exception);
    }
    catch (const web_exception& e)
    {
        ASSERT_EQ(401, e.status_code());
    }
}

TEST(beast_websocket_client, reports_refused_connection)
{
    auto client = create_beast_websocket_client(signalr_client_config());

    auto exception = start_and_wait(*client, "ws://127.0.0.1:" + std::to_string(unused_port()) + "/hub");

    ASSERT_NE(nullptr, exception);
    ASSERT_NE(std::string::npos, error_message(exception).find("connect to 127.0.0.1"));
    ASSERT_EQ(nullptr, stop_and_wait(*client));
}

TEST(beast_websocket_client, send_before_start_fails)
{
    auto client = create_beast_websocket_client(signalr_client_config());

    ASSERT_NE(nullptr, send_and_wait(*client, "hello", transfer_format::text));
    ASSERT_NE(nullptr, receive(*client).get().second);
    ASSERT_EQ(nullptr, stop_and_wait(*client));
}

TEST(beast_websocket_client, tls_connection_to_plain_server_fails)
{
    loopback_server server([](tcp::socket socket)
        {
            beast::flat_buffer buffer;
            boost::system::error_code ec;
            http::request<http::string_body> request;
            http::read(socket, buffer, request, ec);
        });
    auto client = create_beast_websocket_client(signalr_client_config());

    auto exception = start_and_wait(*client, server.url("wss"));
    server.wait();

    ASSERT_NE(nullptr, exception);
    ASSERT_NE(std::string::npos, error_message(exception).find("TLS handshake"));
}

TEST(beast_websocket_client, destroying_a_connected_client_drops_the_connection)
{
    loopback_server server([](tcp::socket socket)
        {
            websocket::stream<tcp::socket> ws(std::move(socket));
            ws.accept();
            beast::flat_buffer message;
            boost::system::error_code ec;
            ws.read(message, ec);
            if (!ec)
            {
                throw std::runtime_error("expected the connection to drop");
            }
        });

    {
        auto client = create_beast_websocket_client(signalr_client_config());
        ASSERT_EQ(nullptr, start_and_wait(*client, server.url("ws")));
    }
    server.wait();
}
