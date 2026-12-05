// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#include "e2e_utils.h"

using namespace signalr;

TEST(e2e_connection, invokes_hub_method_over_json_without_any_factory)
{
    SKIP_WITHOUT_TEST_SERVER();
    auto connection = hub_connection_builder::create(test_hub_url()).build();

    start(connection);
    ASSERT_EQ(connection_state::connected, connection.get_connection_state());
    ASSERT_FALSE(connection.get_connection_id().empty());
    ASSERT_EQ("hello", invoke(connection, "Echo", { "hello" }).as_string());
    stop(connection);
    ASSERT_EQ(connection_state::disconnected, connection.get_connection_state());
}

TEST(e2e_connection, receives_server_invocations)
{
    SKIP_WITHOUT_TEST_SERVER();
    auto connection = hub_connection_builder::create(test_hub_url()).build();
    std::promise<std::string> received;
    auto future = received.get_future();
    connection.on("Echoed", [&received](const std::vector<value>& arguments) { received.set_value(arguments[0].as_string()); });

    start(connection);
    invoke(connection, "EchoToCaller", { "ping" });
    ASSERT_EQ("ping", wait_for(future, "Echoed"));
    stop(connection);
}

TEST(e2e_connection, sends_configured_headers_with_the_websocket_upgrade)
{
    SKIP_WITHOUT_TEST_SERVER();
    auto connection = hub_connection_builder::create(test_hub_url()).build();
    signalr_client_config config;
    config.get_http_headers()["X-Test-Header"] = "42";
    connection.set_client_config(config);

    start(connection);
    ASSERT_EQ("42", invoke(connection, "GetHeader", { "X-Test-Header" }).as_string());
    stop(connection);
}

TEST(e2e_connection, user_stop_reports_disconnect_without_error)
{
    SKIP_WITHOUT_TEST_SERVER();
    auto connection = hub_connection_builder::create(test_hub_url()).build();
    std::promise<std::exception_ptr> disconnected;
    auto future = disconnected.get_future();
    connection.set_disconnected([&disconnected](std::exception_ptr exception) { disconnected.set_value(exception); });

    start(connection);
    stop(connection);
    ASSERT_EQ(nullptr, wait_for(future, "disconnected"));
}

TEST(e2e_connection, start_fails_for_an_unknown_hub)
{
    SKIP_WITHOUT_TEST_SERVER();
    auto url = test_hub_url();
    auto connection = hub_connection_builder::create(url.substr(0, url.rfind('/')) + "/nohub").build();

    ASSERT_THROW(start(connection), std::exception);
    ASSERT_EQ(connection_state::disconnected, connection.get_connection_state());
}

#ifdef USE_MSGPACK
TEST(e2e_connection, invokes_hub_method_over_messagepack)
{
    SKIP_WITHOUT_TEST_SERVER();
    auto connection = hub_connection_builder::create(test_hub_url())
        .with_messagepack_hub_protocol()
        .build();

    start(connection);
    ASSERT_EQ("binary frames", invoke(connection, "Echo", { "binary frames" }).as_string());
    stop(connection);
}
#endif
