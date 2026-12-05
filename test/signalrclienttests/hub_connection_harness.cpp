// Copyright (c) Telexistence Inc.
// Licensed under the MIT license. See LICENSE.txt in the project root for more information.

#include "stdafx.h"
#include "hub_connection_harness.h"
#include "memory_log_writer.h"
#include "signalrclient/hub_connection_builder.h"
#include "gtest/gtest.h"

using namespace signalr;
using namespace std::chrono;

std::string message_of(std::exception_ptr exception)
{
    if (!exception)
    {
        return "";
    }
    try
    {
        std::rethrow_exception(exception);
    }
    catch (const std::exception& e)
    {
        return e.what();
    }
}

std::function<void(const std::string&, std::function<void(std::exception_ptr)>)> wire::send_function()
{
    return [this](const std::string& message, std::function<void(std::exception_ptr)> callback)
    {
        {
            std::lock_guard<std::mutex> lock(m_lock);
            if (message.find("\"protocol\"") == std::string::npos && message != "{\"type\":6}\x1e")
            {
                m_messages.push_back(message);
                m_changed.notify_all();
            }
        }
        callback(nullptr);
    };
}

std::vector<std::string> wire::wait_for(size_t count)
{
    std::unique_lock<std::mutex> lock(m_lock);
    if (!m_changed.wait_for(lock, seconds(10), [&]() { return m_messages.size() >= count; }))
    {
        ADD_FAILURE() << "timed out waiting for " << count << " messages, got: " << dump_vector(m_messages);
    }
    return m_messages;
}

hub_connection create_connection(std::shared_ptr<test_websocket_client> websocket_client, std::shared_ptr<reconnect_policy> reconnect_policy)
{
    websocket_client->ordered_sends = true;
    auto builder = hub_connection_builder::create(create_uri())
        .with_logging(std::make_shared<memory_log_writer>(), trace_level::verbose)
        .with_http_client_factory(create_test_http_client())
        .with_websocket_factory([websocket_client](const signalr_client_config& config)
            {
                websocket_client->set_config(config);
                return websocket_client;
            });
    if (reconnect_policy)
    {
        builder.with_automatic_reconnect(std::move(reconnect_policy));
    }
    return builder.build();
}

void answer_handshake(test_websocket_client& websocket_client)
{
    ASSERT_FALSE(websocket_client.receive_loop_started.wait(5000));
    ASSERT_FALSE(websocket_client.handshake_sent.wait(5000));
    websocket_client.receive_message("{ }\x1e");
}

void start(hub_connection& connection, const std::shared_ptr<test_websocket_client>& websocket_client)
{
    auto started = manual_reset_event<void>();
    connection.start([&started](std::exception_ptr exception) { started.set(exception); });
    answer_handshake(*websocket_client);
    started.get();
}

void stop(hub_connection& connection)
{
    auto stopped = manual_reset_event<void>();
    connection.stop([&stopped](std::exception_ptr exception) { stopped.set(exception); });
    stopped.get();
}
