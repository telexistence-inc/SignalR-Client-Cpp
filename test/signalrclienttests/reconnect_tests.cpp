// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#include "stdafx.h"
#include "test_utils.h"
#include "test_websocket_client.h"
#include "memory_log_writer.h"
#include "signalrclient/hub_connection.h"
#include "signalrclient/hub_connection_builder.h"
#include "signalrclient/signalr_exception.h"
#include <atomic>
#include <condition_variable>

using namespace signalr;
using namespace std::chrono;

namespace
{
    const char* const handshake_response = "{ }\x1e";
    const char* const negotiated_connection_id = "f7707523-307d-4cba-9abf-3eef701241e8";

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

    // Records the hub's lifecycle callbacks so a test can wait for them without hanging forever.
    class events
    {
    public:
        void add(const std::string& name, std::exception_ptr exception = nullptr, const std::string& detail = "")
        {
            std::lock_guard<std::mutex> lock(m_lock);
            m_names.push_back(name);
            m_errors.push_back(message_of(exception));
            m_details.push_back(detail);
            m_changed.notify_all();
        }

        // Waits until `name` was recorded `count` times; returns the error of that occurrence.
        std::string wait_for(const std::string& name, size_t count = 1)
        {
            std::unique_lock<std::mutex> lock(m_lock);
            std::string error;
            bool found = m_changed.wait_for(lock, seconds(10), [&]()
                {
                    size_t seen = 0;
                    for (size_t i = 0; i < m_names.size(); ++i)
                    {
                        if (m_names[i] == name && ++seen == count)
                        {
                            error = m_errors[i];
                            return true;
                        }
                    }
                    return false;
                });
            if (!found)
            {
                ADD_FAILURE() << "timed out waiting for " << name << " #" << count << ", seen: " << dump_vector(m_names)
                    << "\nlog:\n" << dump_vector(log_writer->get_log_entries());
            }
            return error;
        }

        std::vector<std::string> names()
        {
            std::lock_guard<std::mutex> lock(m_lock);
            return m_names;
        }

        std::string detail_of(const std::string& name)
        {
            std::lock_guard<std::mutex> lock(m_lock);
            for (size_t i = 0; i < m_names.size(); ++i)
            {
                if (m_names[i] == name)
                {
                    return m_details[i];
                }
            }
            return "";
        }

        std::string log()
        {
            std::lock_guard<std::mutex> lock(m_lock);
            std::string history = "events:\n";
            for (size_t i = 0; i < m_names.size(); ++i)
            {
                history.append("  ").append(m_names[i]).append(": ").append(m_errors[i]).append("\n");
            }
            return history + dump_vector(log_writer->get_log_entries());
        }

        std::shared_ptr<memory_log_writer> log_writer = std::make_shared<memory_log_writer>();

    private:
        std::mutex m_lock;
        std::condition_variable m_changed;
        std::vector<std::string> m_names;
        std::vector<std::string> m_errors;
        std::vector<std::string> m_details;
    };

    class recording_policy : public reconnect_policy
    {
    public:
        explicit recording_policy(std::vector<milliseconds> delays) : m_delays(std::move(delays)) {}

        bool next_retry_delay(const retry_context& context, milliseconds& delay) override
        {
            std::lock_guard<std::mutex> lock(m_lock);
            contexts.push_back(context);
            if (context.previous_retry_count >= m_delays.size())
            {
                return false;
            }
            delay = m_delays[context.previous_retry_count];
            return true;
        }

        std::vector<retry_context> recorded()
        {
            std::lock_guard<std::mutex> lock(m_lock);
            return contexts;
        }

    private:
        std::mutex m_lock;
        std::vector<milliseconds> m_delays;
        std::vector<retry_context> contexts;
    };

    hub_connection create_reconnecting_connection(std::shared_ptr<test_websocket_client> websocket_client,
        std::shared_ptr<reconnect_policy> policy, events& recorded)
    {
        auto connection = hub_connection_builder::create(create_uri())
            .with_logging(recorded.log_writer, trace_level::verbose)
            .with_http_client_factory(create_test_http_client())
            .with_websocket_factory([websocket_client](const signalr_client_config& config)
                {
                    websocket_client->set_config(config);
                    return websocket_client;
                })
            .with_automatic_reconnect(std::move(policy))
            .build();

        connection.set_reconnecting([&recorded](std::exception_ptr e) { recorded.add("reconnecting", e); });
        connection.set_reconnected([&recorded](const std::string& id) { recorded.add("reconnected", nullptr, id); });
        connection.set_disconnected([&recorded](std::exception_ptr e) { recorded.add("disconnected", e); });
        return connection;
    }

    void wait_for_handshake_and_respond(test_websocket_client& websocket_client)
    {
        ASSERT_FALSE(websocket_client.receive_loop_started.wait(5000));
        ASSERT_FALSE(websocket_client.handshake_sent.wait(5000));
        websocket_client.receive_message(handshake_response);
    }

    void start_and_wait(hub_connection& connection, test_websocket_client& websocket_client)
    {
        std::promise<void> started;
        connection.start([&started](std::exception_ptr exception)
            {
                if (exception) { started.set_exception(exception); } else { started.set_value(); }
            });
        wait_for_handshake_and_respond(websocket_client);
        auto future = started.get_future();
        ASSERT_EQ(std::future_status::ready, future.wait_for(seconds(10)));
        future.get();
    }

    void stop_and_wait(hub_connection& connection)
    {
        std::promise<void> stopped;
        connection.stop([&stopped](std::exception_ptr) { stopped.set_value(); });
        ASSERT_EQ(std::future_status::ready, stopped.get_future().wait_for(seconds(10)));
    }

    // stop() completes only after the disconnected callback ran
    void stop_and_expect_disconnected(hub_connection& connection, events& recorded)
    {
        stop_and_wait(connection);
        auto names = recorded.names();
        ASSERT_FALSE(names.empty());
        ASSERT_EQ("disconnected", names.back()) << recorded.log();
    }

    std::shared_ptr<reconnect_policy> immediate_retries(size_t count)
    {
        return std::make_shared<fixed_delays_reconnect_policy>(std::vector<milliseconds>(count, milliseconds(0)));
    }

    std::shared_ptr<reconnect_policy> one_retry_in_an_hour()
    {
        return std::make_shared<fixed_delays_reconnect_policy>(std::vector<milliseconds>{ hours(1) });
    }
}

TEST(automatic_reconnect, reconnects_after_the_connection_is_lost)
{
    events recorded;
    auto websocket_client = create_test_websocket_client();
    auto connection = create_reconnecting_connection(websocket_client, immediate_retries(1), recorded);

    std::atomic<int> messages{ 0 };
    connection.on("message", [&messages](const std::vector<value>&) { ++messages; });

    start_and_wait(connection, *websocket_client);

    websocket_client->receive_message(std::make_exception_ptr(signalr_exception("network down")));
    ASSERT_EQ("network down", recorded.wait_for("reconnecting"));

    wait_for_handshake_and_respond(*websocket_client);
    recorded.wait_for("reconnected");

    ASSERT_EQ(connection_state::connected, connection.get_connection_state());
    ASSERT_EQ(negotiated_connection_id, recorded.detail_of("reconnected"));
    ASSERT_EQ((std::vector<std::string>{ "reconnecting", "reconnected" }), recorded.names()) << recorded.log();

    // handlers registered before start keep working on the new connection
    websocket_client->receive_message("{ \"type\": 1, \"target\": \"message\", \"arguments\": [] }\x1e");
    for (int i = 0; i < 100 && messages == 0; ++i)
    {
        std::this_thread::sleep_for(milliseconds(10));
    }
    ASSERT_EQ(1, messages);

    stop_and_expect_disconnected(connection, recorded);
    recorded.wait_for("disconnected");
    ASSERT_EQ(connection_state::disconnected, connection.get_connection_state());
}

TEST(automatic_reconnect, reconnects_again_after_a_second_loss)
{
    events recorded;
    auto websocket_client = create_test_websocket_client();
    auto connection = create_reconnecting_connection(websocket_client, immediate_retries(1), recorded);
    start_and_wait(connection, *websocket_client);

    for (size_t round = 1; round <= 2; ++round)
    {
        websocket_client->receive_message(std::make_exception_ptr(signalr_exception("network down")));
        recorded.wait_for("reconnecting", round);
        wait_for_handshake_and_respond(*websocket_client);
        recorded.wait_for("reconnected", round);
    }

    ASSERT_EQ(connection_state::connected, connection.get_connection_state());
    stop_and_expect_disconnected(connection, recorded);
}

TEST(automatic_reconnect, retries_failed_attempts_with_the_policy)
{
    events recorded;
    std::atomic<int> connects{ 0 };
    auto websocket_client = create_test_websocket_client(
        /* send_function */ [](const std::string&, std::function<void(std::exception_ptr)> callback) { callback(nullptr); },
        /* connect_function */ [&connects](const std::string&, std::function<void(std::exception_ptr)> callback)
        {
            callback(++connects == 2 ? std::make_exception_ptr(signalr_exception("server unreachable")) : nullptr);
        });
    auto policy = std::make_shared<recording_policy>(std::vector<milliseconds>{ milliseconds(0), milliseconds(0) });
    auto connection = create_reconnecting_connection(websocket_client, policy, recorded);
    start_and_wait(connection, *websocket_client);

    websocket_client->receive_message(std::make_exception_ptr(signalr_exception("network down")));
    recorded.wait_for("reconnecting");
    wait_for_handshake_and_respond(*websocket_client);
    recorded.wait_for("reconnected");

    ASSERT_EQ(3, connects);
    auto contexts = policy->recorded();
    ASSERT_EQ(2u, contexts.size());
    ASSERT_EQ(0u, contexts[0].previous_retry_count);
    ASSERT_EQ("network down", message_of(contexts[0].retry_reason));
    ASSERT_EQ(1u, contexts[1].previous_retry_count);
    ASSERT_EQ("server unreachable", message_of(contexts[1].retry_reason));

    stop_and_expect_disconnected(connection, recorded);
}

TEST(automatic_reconnect, gives_up_when_the_policy_says_so)
{
    events recorded;
    std::atomic<int> connects{ 0 };
    auto websocket_client = create_test_websocket_client(
        /* send_function */ [](const std::string&, std::function<void(std::exception_ptr)> callback) { callback(nullptr); },
        /* connect_function */ [&connects](const std::string&, std::function<void(std::exception_ptr)> callback)
        {
            callback(++connects > 1 ? std::make_exception_ptr(signalr_exception("server unreachable")) : nullptr);
        });
    auto connection = create_reconnecting_connection(websocket_client, immediate_retries(2), recorded);
    start_and_wait(connection, *websocket_client);

    websocket_client->receive_message(std::make_exception_ptr(signalr_exception("network down")));
    ASSERT_EQ("server unreachable", recorded.wait_for("disconnected"));

    ASSERT_EQ(3, connects);
    ASSERT_EQ((std::vector<std::string>{ "reconnecting", "disconnected" }), recorded.names()) << recorded.log();
    ASSERT_EQ(connection_state::disconnected, connection.get_connection_state());

    // a stopped connection can be started again by hand
    websocket_client->set_connect_function([](const std::string&, std::function<void(std::exception_ptr)> callback) { callback(nullptr); });
    start_and_wait(connection, *websocket_client);
    ASSERT_EQ(connection_state::connected, connection.get_connection_state());
    stop_and_expect_disconnected(connection, recorded);
}

TEST(automatic_reconnect, stop_while_waiting_for_the_next_attempt_cancels_reconnecting)
{
    events recorded;
    std::atomic<int> connects{ 0 };
    auto websocket_client = create_test_websocket_client(
        /* send_function */ [](const std::string&, std::function<void(std::exception_ptr)> callback) { callback(nullptr); },
        /* connect_function */ [&connects](const std::string&, std::function<void(std::exception_ptr)> callback)
        {
            ++connects;
            callback(nullptr);
        });
    auto connection = create_reconnecting_connection(websocket_client, one_retry_in_an_hour(), recorded);
    start_and_wait(connection, *websocket_client);

    websocket_client->receive_message(std::make_exception_ptr(signalr_exception("network down")));
    recorded.wait_for("reconnecting");
    ASSERT_EQ(connection_state::reconnecting, connection.get_connection_state());

    stop_and_expect_disconnected(connection, recorded);

    ASSERT_EQ("", recorded.wait_for("disconnected"));
    ASSERT_EQ(connection_state::disconnected, connection.get_connection_state());
    ASSERT_EQ(1, connects);
}

TEST(automatic_reconnect, stop_during_an_attempt_cancels_reconnecting)
{
    events recorded;
    std::atomic<int> connects{ 0 };
    auto websocket_client = create_test_websocket_client(
        /* send_function */ [](const std::string&, std::function<void(std::exception_ptr)> callback) { callback(nullptr); },
        /* connect_function */ [&connects](const std::string&, std::function<void(std::exception_ptr)> callback)
        {
            ++connects;
            callback(nullptr);
        });
    auto connection = create_reconnecting_connection(websocket_client, immediate_retries(1), recorded);
    start_and_wait(connection, *websocket_client);

    websocket_client->receive_message(std::make_exception_ptr(signalr_exception("network down")));
    recorded.wait_for("reconnecting");
    // the attempt connects, then waits for the handshake response, which never comes
    for (int i = 0; i < 1000 && connects < 2; ++i)
    {
        std::this_thread::sleep_for(milliseconds(5));
    }
    ASSERT_EQ(2, connects);

    stop_and_expect_disconnected(connection, recorded);

    ASSERT_EQ("", recorded.wait_for("disconnected"));
    ASSERT_EQ(connection_state::disconnected, connection.get_connection_state());
    ASSERT_EQ((std::vector<std::string>{ "reconnecting", "disconnected" }), recorded.names()) << recorded.log();
    ASSERT_EQ(2, connects);
}

TEST(automatic_reconnect, start_is_refused_while_reconnecting)
{
    events recorded;
    auto websocket_client = create_test_websocket_client();
    auto connection = create_reconnecting_connection(websocket_client, one_retry_in_an_hour(), recorded);
    start_and_wait(connection, *websocket_client);

    websocket_client->receive_message(std::make_exception_ptr(signalr_exception("network down")));
    recorded.wait_for("reconnecting");

    std::promise<std::exception_ptr> started;
    connection.start([&started](std::exception_ptr exception) { started.set_value(exception); });
    auto future = started.get_future();
    ASSERT_EQ(std::future_status::ready, future.wait_for(seconds(10)));
    ASSERT_EQ("the connection can only be started if it is in the disconnected state", message_of(future.get()));

    stop_and_expect_disconnected(connection, recorded);
}

TEST(automatic_reconnect, destroying_the_connection_while_reconnecting_does_not_hang)
{
    events recorded;
    auto websocket_client = create_test_websocket_client();
    {
        auto connection = create_reconnecting_connection(websocket_client, one_retry_in_an_hour(), recorded);
        start_and_wait(connection, *websocket_client);

        websocket_client->receive_message(std::make_exception_ptr(signalr_exception("network down")));
        recorded.wait_for("reconnecting");
    }
    recorded.wait_for("disconnected");
}

TEST(automatic_reconnect, does_not_reconnect_after_stop)
{
    events recorded;
    auto websocket_client = create_test_websocket_client();
    auto connection = create_reconnecting_connection(websocket_client, immediate_retries(1), recorded);
    start_and_wait(connection, *websocket_client);

    stop_and_expect_disconnected(connection, recorded);

    recorded.wait_for("disconnected");
    ASSERT_EQ((std::vector<std::string>{ "disconnected" }), recorded.names()) << recorded.log();
}

TEST(automatic_reconnect, does_not_reconnect_when_start_fails)
{
    events recorded;
    auto websocket_client = create_test_websocket_client(
        /* send_function */ [](const std::string&, std::function<void(std::exception_ptr)> callback) { callback(nullptr); },
        /* connect_function */ [](const std::string&, std::function<void(std::exception_ptr)> callback)
        {
            callback(std::make_exception_ptr(signalr_exception("server unreachable")));
        });
    auto connection = create_reconnecting_connection(websocket_client, immediate_retries(1), recorded);

    std::promise<std::exception_ptr> started;
    connection.start([&started](std::exception_ptr exception) { started.set_value(exception); });
    auto future = started.get_future();
    ASSERT_EQ(std::future_status::ready, future.wait_for(seconds(10)));
    ASSERT_EQ("server unreachable", message_of(future.get()));

    ASSERT_EQ(connection_state::disconnected, connection.get_connection_state());
    ASSERT_TRUE(recorded.names().empty());
}

TEST(automatic_reconnect, close_message_that_allows_reconnect_reconnects)
{
    events recorded;
    auto websocket_client = create_test_websocket_client();
    auto connection = create_reconnecting_connection(websocket_client, immediate_retries(1), recorded);
    start_and_wait(connection, *websocket_client);

    websocket_client->receive_message("{ \"type\": 7, \"error\": \"server restarting\", \"allowReconnect\": true }\x1e");
    ASSERT_EQ("the server closed the connection with an error: server restarting", recorded.wait_for("reconnecting"));

    wait_for_handshake_and_respond(*websocket_client);
    recorded.wait_for("reconnected");
    stop_and_expect_disconnected(connection, recorded);
}

TEST(automatic_reconnect, close_message_without_allow_reconnect_disconnects)
{
    events recorded;
    auto websocket_client = create_test_websocket_client();
    auto connection = create_reconnecting_connection(websocket_client, immediate_retries(1), recorded);
    start_and_wait(connection, *websocket_client);

    websocket_client->receive_message("{ \"type\": 7, \"error\": \"go away\" }\x1e");

    ASSERT_EQ("the server closed the connection with an error: go away", recorded.wait_for("disconnected"));
    ASSERT_EQ((std::vector<std::string>{ "disconnected" }), recorded.names()) << recorded.log();
    ASSERT_EQ(connection_state::disconnected, connection.get_connection_state());
}

TEST(automatic_reconnect, close_message_without_error_disconnects_cleanly)
{
    events recorded;
    auto websocket_client = create_test_websocket_client();
    auto connection = create_reconnecting_connection(websocket_client, immediate_retries(1), recorded);
    start_and_wait(connection, *websocket_client);

    websocket_client->receive_message("{ \"type\": 7 }\x1e");

    ASSERT_EQ("", recorded.wait_for("disconnected"));
    ASSERT_EQ((std::vector<std::string>{ "disconnected" }), recorded.names()) << recorded.log();
}

TEST(automatic_reconnect, without_a_policy_a_lost_connection_disconnects)
{
    auto websocket_client = create_test_websocket_client();
    auto connection = hub_connection_builder::create(create_uri())
        .with_logging(std::make_shared<memory_log_writer>(), trace_level::verbose)
        .with_http_client_factory(create_test_http_client())
        .with_websocket_factory([websocket_client](const signalr_client_config& config)
            {
                websocket_client->set_config(config);
                return websocket_client;
            })
        .build();
    events recorded;
    connection.set_disconnected([&recorded](std::exception_ptr e) { recorded.add("disconnected", e); });
    start_and_wait(connection, *websocket_client);

    websocket_client->receive_message(std::make_exception_ptr(signalr_exception("network down")));

    ASSERT_EQ("network down", recorded.wait_for("disconnected"));
}

TEST(automatic_reconnect, builder_rejects_a_null_policy)
{
    ASSERT_THROW(hub_connection_builder::create("http://localhost").with_automatic_reconnect(std::shared_ptr<reconnect_policy>()),
        std::invalid_argument);
}

TEST(automatic_reconnect, builder_accepts_a_list_of_delays)
{
    using namespace std::chrono_literals;
    auto connection = hub_connection_builder::create("http://localhost")
        .with_websocket_factory([](const signalr_client_config&) { return create_test_websocket_client(); })
        .with_http_client_factory(create_test_http_client())
        .with_automatic_reconnect({ 0s, 1s, 5s })
        .build();
    ASSERT_EQ(connection_state::disconnected, connection.get_connection_state());
}

TEST(automatic_reconnect, invoke_while_reconnecting_fails_fast)
{
    events recorded;
    auto websocket_client = create_test_websocket_client();
    auto connection = create_reconnecting_connection(websocket_client, one_retry_in_an_hour(), recorded);
    start_and_wait(connection, *websocket_client);

    websocket_client->receive_message(std::make_exception_ptr(signalr_exception("network down")));
    recorded.wait_for("reconnecting");

    std::promise<std::exception_ptr> invoked;
    connection.invoke("method", std::vector<value>(), [&invoked](const value&, std::exception_ptr exception) { invoked.set_value(exception); });
    auto future = invoked.get_future();
    ASSERT_EQ(std::future_status::ready, future.wait_for(seconds(10)));
    ASSERT_EQ("cannot send data while the connection is reconnecting", message_of(future.get()));

    stop_and_expect_disconnected(connection, recorded);
}

TEST(automatic_reconnect, builder_copies_keep_the_factories_and_policy)
{
    events recorded;
    auto websocket_client = create_test_websocket_client();
    auto builder = hub_connection_builder::create(create_uri())
        .with_logging(std::make_shared<memory_log_writer>(), trace_level::verbose)
        .with_http_client_factory(create_test_http_client())
        .with_websocket_factory([websocket_client](const signalr_client_config& config)
            {
                websocket_client->set_config(config);
                return websocket_client;
            })
        .with_automatic_reconnect(immediate_retries(1));
    auto copy = builder;
    auto connection = copy.build();
    connection.set_reconnecting([&recorded](std::exception_ptr e) { recorded.add("reconnecting", e); });
    connection.set_reconnected([&recorded](const std::string& id) { recorded.add("reconnected", nullptr, id); });

    start_and_wait(connection, *websocket_client);
    websocket_client->receive_message(std::make_exception_ptr(signalr_exception("network down")));
    recorded.wait_for("reconnecting");
    wait_for_handshake_and_respond(*websocket_client);
    recorded.wait_for("reconnected");
    stop_and_wait(connection);
}
