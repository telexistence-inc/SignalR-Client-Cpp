// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#include "e2e_utils.h"
#include <atomic>

using namespace signalr;

namespace
{
    void send(hub_connection& connection, const std::string& method)
    {
        std::promise<std::exception_ptr> done;
        auto future = done.get_future();
        connection.send(method, std::vector<value>(), [&done](std::exception_ptr exception) { done.set_value(exception); });
        rethrow_if(wait_for(future, method.c_str()));
    }

    void reconnects_after_the_server_drops_the_connection(hub_connection_builder builder)
    {
        auto connection = builder.with_automatic_reconnect().build();
        std::promise<void> reconnecting;
        std::promise<std::string> reconnected;
        auto reconnecting_future = reconnecting.get_future();
        auto reconnected_future = reconnected.get_future();
        connection.set_reconnecting([&reconnecting](std::exception_ptr) { reconnecting.set_value(); });
        connection.set_reconnected([&reconnected](const std::string& id) { reconnected.set_value(id); });

        start(connection);
        auto first_id = connection.get_connection_id();

        send(connection, "DropConnection");

        wait_for(reconnecting_future, "reconnecting");
        auto new_id = wait_for(reconnected_future, "reconnected");
        ASSERT_EQ(connection_state::connected, connection.get_connection_state());
        ASSERT_FALSE(new_id.empty());
        ASSERT_NE(first_id, new_id);
        ASSERT_EQ("still here", invoke(connection, "Echo", { "still here" }).as_string());

        stop(connection);
        ASSERT_EQ(connection_state::disconnected, connection.get_connection_state());
    }
}

TEST(e2e_reconnect, reconnects_over_json_after_the_server_drops_the_connection)
{
    SKIP_WITHOUT_TEST_SERVER();
    reconnects_after_the_server_drops_the_connection(hub_connection_builder::create(test_hub_url()));
}

#ifdef USE_MSGPACK
TEST(e2e_reconnect, reconnects_over_messagepack_after_the_server_drops_the_connection)
{
    SKIP_WITHOUT_TEST_SERVER();
    reconnects_after_the_server_drops_the_connection(hub_connection_builder::create(test_hub_url()).with_messagepack_hub_protocol());
}
#endif

TEST(e2e_reconnect, without_automatic_reconnect_a_dropped_connection_disconnects)
{
    SKIP_WITHOUT_TEST_SERVER();
    auto connection = hub_connection_builder::create(test_hub_url()).build();
    std::promise<std::exception_ptr> disconnected;
    auto future = disconnected.get_future();
    connection.set_disconnected([&disconnected](std::exception_ptr exception) { disconnected.set_value(exception); });

    start(connection);
    send(connection, "DropConnection");

    ASSERT_NE(nullptr, wait_for(future, "disconnected"));
    ASSERT_EQ(connection_state::disconnected, connection.get_connection_state());
}

TEST(e2e_reconnect, does_not_reconnect_when_the_server_aborts_the_connection)
{
    SKIP_WITHOUT_TEST_SERVER();
    auto connection = hub_connection_builder::create(test_hub_url()).with_automatic_reconnect().build();
    std::atomic<bool> reconnecting{ false };
    std::promise<std::exception_ptr> disconnected;
    auto future = disconnected.get_future();
    connection.set_reconnecting([&reconnecting](std::exception_ptr) { reconnecting = true; });
    connection.set_disconnected([&disconnected](std::exception_ptr exception) { disconnected.set_value(exception); });

    start(connection);
    // Context.Abort() sends a close message without allowReconnect
    send(connection, "Abort");

    ASSERT_EQ(nullptr, wait_for(future, "disconnected"));
    ASSERT_FALSE(reconnecting);
    ASSERT_EQ(connection_state::disconnected, connection.get_connection_state());
}
