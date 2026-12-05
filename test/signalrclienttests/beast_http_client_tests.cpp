// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#include "stdafx.h"
#include "beast/beast_http_client.h"
#include "cancellation_token_source.h"
#include "loopback_server.h"
#include "test_utils.h"
#include "signalrclient/signalr_exception.h"
#include <boost/beast/core/flat_buffer.hpp>
#include <boost/beast/http.hpp>

using namespace signalr;
namespace http = boost::beast::http;
using boost::asio::ip::tcp;

namespace
{
    struct send_result
    {
        http_response response;
        std::exception_ptr exception;
    };

    send_result send_and_wait(const std::string& url, http_request request,
        std::shared_ptr<cancellation_token_source> cts = std::make_shared<cancellation_token_source>())
    {
        // A token whose source is gone counts as canceled.
        auto token = get_cancellation_token(cts);
        auto client = create_beast_http_client(signalr_client_config());
        std::promise<send_result> done;
        client->send(url, request, [&done](const http_response& response, std::exception_ptr exception)
            {
                done.set_value(send_result{ response, exception });
            }, token);
        return done.get_future().get();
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
}

TEST(beast_http_client, sends_request_and_returns_status_and_body)
{
    http::request<http::string_body> received;
    loopback_server server([&received](tcp::socket socket)
        {
            boost::beast::flat_buffer buffer;
            http::read(socket, buffer, received);

            http::response<http::string_body> response(http::status::ok, 11);
            response.body() = "{\"connectionId\":\"abc\"}";
            response.prepare_payload();
            http::write(socket, response);
        });

    http_request request;
    request.method = http_method::POST;
    request.headers["Authorization"] = "Bearer token";
    request.content = "payload";
    auto result = send_and_wait(server.url("http", "/hub/negotiate?negotiateVersion=1"), request);
    server.wait();

    ASSERT_EQ(nullptr, result.exception);
    ASSERT_EQ(200, result.response.status_code);
    ASSERT_EQ("{\"connectionId\":\"abc\"}", result.response.content);

    ASSERT_EQ(http::verb::post, received.method());
    ASSERT_EQ("/hub/negotiate?negotiateVersion=1", std::string(received.target()));
    ASSERT_EQ("127.0.0.1:" + std::to_string(server.port()), std::string(received[http::field::host]));
    ASSERT_EQ("Bearer token", std::string(received[http::field::authorization]));
    ASSERT_EQ("payload", received.body());
    ASSERT_NE(std::string::npos, std::string(received[http::field::user_agent]).find("SignalR"));
}

TEST(beast_http_client, returns_error_status_codes_without_exception)
{
    loopback_server server([](tcp::socket socket)
        {
            boost::beast::flat_buffer buffer;
            http::request<http::string_body> request;
            http::read(socket, buffer, request);

            http::response<http::string_body> response(http::status::not_found, 11);
            response.prepare_payload();
            http::write(socket, response);
        });

    auto result = send_and_wait(server.url("http"), http_request());
    server.wait();

    ASSERT_EQ(nullptr, result.exception);
    ASSERT_EQ(404, result.response.status_code);
}

TEST(beast_http_client, reports_refused_connection)
{
    auto result = send_and_wait("http://127.0.0.1:" + std::to_string(unused_port()) + "/negotiate", http_request());

    ASSERT_NE(nullptr, result.exception);
    ASSERT_NE(std::string::npos, error_message(result.exception).find("connect to 127.0.0.1"));
}

TEST(beast_http_client, times_out_when_server_does_not_respond)
{
    loopback_server server([](tcp::socket socket)
        {
            boost::beast::flat_buffer buffer;
            http::request<http::string_body> request;
            http::read(socket, buffer, request);
            // Wait for the client to give up and close the connection.
            boost::system::error_code ec;
            http::read(socket, buffer, request, ec);
        });

    http_request request;
    request.timeout = std::chrono::seconds(1);
    auto result = send_and_wait(server.url("http"), request);
    server.wait();

    ASSERT_NE(nullptr, result.exception);
    ASSERT_NE(std::string::npos, error_message(result.exception).find("timed out"));
}

TEST(beast_http_client, cancellation_aborts_request)
{
    auto cts = std::make_shared<cancellation_token_source>();
    loopback_server server([cts](tcp::socket socket)
        {
            boost::beast::flat_buffer buffer;
            http::request<http::string_body> request;
            http::read(socket, buffer, request);
            cts->cancel();
            boost::system::error_code ec;
            http::read(socket, buffer, request, ec);
        });

    auto result = send_and_wait(server.url("http"), http_request(), cts);
    server.wait();

    ASSERT_NE(nullptr, result.exception);
    ASSERT_THROW(std::rethrow_exception(result.exception), canceled_exception);
}

TEST(beast_http_client, rejects_unsupported_scheme)
{
    auto result = send_and_wait("ftp://127.0.0.1/negotiate", http_request());

    ASSERT_NE(nullptr, result.exception);
    ASSERT_THROW(std::rethrow_exception(result.exception), signalr_exception);
}
