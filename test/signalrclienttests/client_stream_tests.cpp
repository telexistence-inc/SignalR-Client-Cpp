// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#include "stdafx.h"
#include "test_utils.h"
#include "test_http_client.h"
#include "test_websocket_client.h"
#include "memory_log_writer.h"
#include "client_stream_state.h"
#include "signalrclient/client_stream.h"
#include "signalrclient/hub_connection_builder.h"
#include "signalrclient/signalr_exception.h"
#include <condition_variable>

using namespace signalr;
using namespace std::chrono;

namespace
{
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

    // Collects the outcome of write()/complete() callbacks; "" means success.
    class outcomes
    {
    public:
        std::function<void(std::exception_ptr)> next()
        {
            return [this](std::exception_ptr error)
            {
                std::lock_guard<std::mutex> lock(m_lock);
                m_results.push_back(message_of(error));
                m_changed.notify_all();
            };
        }

        // Waits until `count` callbacks ran, so none outlives the test.
        std::vector<std::string> wait_for(size_t count)
        {
            std::unique_lock<std::mutex> lock(m_lock);
            if (!m_changed.wait_for(lock, seconds(10), [&]() { return m_results.size() >= count; }))
            {
                ADD_FAILURE() << "timed out waiting for " << count << " callbacks, got: " << dump_vector(m_results);
            }
            return m_results;
        }

    private:
        std::mutex m_lock;
        std::condition_variable m_changed;
        std::vector<std::string> m_results;
    };

    // A sender that records what the stream hands to the connection.
    struct recording_sender
    {
        client_stream_state::sender get()
        {
            return [this](const hub_message& message, std::function<void(std::exception_ptr)> callback)
            {
                {
                    std::lock_guard<std::mutex> lock(m_lock);
                    if (message.message_type == message_type::stream_item)
                    {
                        auto& item = static_cast<const stream_item_message&>(message);
                        sent.push_back(item.invocation_id + ":item:" + item.item.as_string());
                    }
                    else
                    {
                        auto& completion = static_cast<const completion_message&>(message);
                        sent.push_back(completion.invocation_id + ":complete:" + completion.error);
                    }
                }
                callback(nullptr);
            };
        }

        std::vector<std::string> get_sent()
        {
            std::lock_guard<std::mutex> lock(m_lock);
            return sent;
        }

        std::vector<std::string> sent;

    private:
        std::mutex m_lock;
    };

    // Records hub messages the client sent after the handshake, ignoring pings.
    class wire
    {
    public:
        std::function<void(const std::string&, std::function<void(std::exception_ptr)>)> send_function()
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

        std::vector<std::string> wait_for(size_t count)
        {
            std::unique_lock<std::mutex> lock(m_lock);
            if (!m_changed.wait_for(lock, seconds(10), [&]() { return m_messages.size() >= count; }))
            {
                ADD_FAILURE() << "timed out waiting for " << count << " messages, got: " << dump_vector(m_messages);
            }
            return m_messages;
        }

    private:
        std::mutex m_lock;
        std::condition_variable m_changed;
        std::vector<std::string> m_messages;
    };

    hub_connection create_connection(std::shared_ptr<test_websocket_client> websocket_client)
    {
        websocket_client->ordered_sends = true;
        return hub_connection_builder::create(create_uri())
            .with_logging(std::make_shared<memory_log_writer>(), trace_level::verbose)
            .with_http_client_factory(create_test_http_client())
            .with_websocket_factory([websocket_client](const signalr_client_config& config)
                {
                    websocket_client->set_config(config);
                    return websocket_client;
                })
            .build();
    }

    void start(hub_connection& connection, const std::shared_ptr<test_websocket_client>& websocket_client)
    {
        auto started = manual_reset_event<void>();
        connection.start([&started](std::exception_ptr exception) { started.set(exception); });
        ASSERT_FALSE(websocket_client->receive_loop_started.wait(5000));
        ASSERT_FALSE(websocket_client->handshake_sent.wait(5000));
        websocket_client->receive_message("{ }\x1e");
        started.get();
    }

    void stop(hub_connection& connection)
    {
        auto stopped = manual_reset_event<void>();
        connection.stop([&stopped](std::exception_ptr exception) { stopped.set(exception); });
        stopped.get();
    }

    std::string send_and_wait(hub_connection& connection, const std::string& method, const std::vector<std::shared_ptr<client_stream>>& streams)
    {
        auto sent = manual_reset_event<void>();
        connection.send(method, std::vector<signalr::value>(), streams, [&sent](std::exception_ptr exception) { sent.set(exception); });
        try
        {
            sent.get();
            return "";
        }
        catch (const std::exception& e)
        {
            return e.what();
        }
    }
}

TEST(client_stream_state, queues_writes_until_attached_and_sends_them_in_order)
{
    client_stream_state state;
    outcomes results;
    recording_sender sender;

    ASSERT_TRUE(state.bind("7"));
    state.write(value("a"), results.next());
    state.write(value("b"), results.next());
    ASSERT_TRUE(sender.get_sent().empty());

    state.attach(sender.get());
    state.write(value("c"), results.next());
    state.complete("", results.next());

    ASSERT_EQ((std::vector<std::string>{ "7:item:a", "7:item:b", "7:item:c", "7:complete:" }), sender.get_sent());
    ASSERT_EQ((std::vector<std::string>{ "", "", "", "" }), results.wait_for(4));
    ASSERT_TRUE(state.is_completed());
}

TEST(client_stream_state, can_only_be_bound_once)
{
    client_stream_state state;
    ASSERT_TRUE(state.bind("1"));
    ASSERT_FALSE(state.bind("2"));
}

TEST(client_stream_state, rejects_writes_after_complete)
{
    client_stream_state state;
    outcomes results;
    recording_sender sender;
    state.bind("1");
    state.attach(sender.get());

    state.complete("boom", results.next());
    state.write(value("late"), results.next());
    state.complete("", results.next());

    ASSERT_EQ((std::vector<std::string>{ "1:complete:boom" }), sender.get_sent());
    ASSERT_EQ((std::vector<std::string>{ "", "the stream has already been completed", "the stream has already been completed" }), results.wait_for(3));
}

TEST(client_stream_state, fail_reports_queued_and_later_writes)
{
    client_stream_state state;
    outcomes results;
    recording_sender sender;
    state.bind("1");

    state.write(value("queued"), results.next());
    state.fail(std::make_exception_ptr(signalr_exception("lost")));
    state.write(value("later"), results.next());
    state.attach(sender.get());

    ASSERT_TRUE(sender.get_sent().empty());
    ASSERT_EQ((std::vector<std::string>{ "lost", "lost" }), results.wait_for(2));
    ASSERT_TRUE(state.is_completed());
}

TEST(client_stream_state, write_from_a_send_callback_keeps_order)
{
    client_stream_state state;
    recording_sender sender;
    state.bind("1");
    state.attach(sender.get());

    state.write(value("first"), [&state](std::exception_ptr)
        {
            state.write(value("third"), nullptr);
        });
    state.write(value("second"), nullptr);

    ASSERT_EQ((std::vector<std::string>{ "1:item:first", "1:item:third", "1:item:second" }), sender.get_sent());
}

TEST(client_stream, send_writes_invocation_items_and_completion)
{
    wire messages;
    auto websocket_client = create_test_websocket_client(messages.send_function());
    auto connection = create_connection(websocket_client);
    start(connection, websocket_client);

    auto stream = client_stream::create();
    stream->write(value("queued before send"));
    ASSERT_EQ("", send_and_wait(connection, "Upload", { stream }));

    outcomes results;
    stream->write(value(42.0), results.next());
    stream->complete(results.next());

    auto sent = messages.wait_for(4);
    ASSERT_EQ((std::vector<std::string>{
        "{\"arguments\":[],\"streamIds\":[\"1\"],\"target\":\"Upload\",\"type\":1}\x1e",
        "{\"invocationId\":\"1\",\"item\":\"queued before send\",\"type\":2}\x1e",
        "{\"invocationId\":\"1\",\"item\":42,\"type\":2}\x1e",
        "{\"invocationId\":\"1\",\"type\":3}\x1e" }), sent);
    ASSERT_EQ((std::vector<std::string>{ "", "" }), results.wait_for(2));
    ASSERT_TRUE(stream->is_completed());

    stop(connection);
}

TEST(client_stream, complete_with_error_sends_completion_error)
{
    wire messages;
    auto websocket_client = create_test_websocket_client(messages.send_function());
    auto connection = create_connection(websocket_client);
    start(connection, websocket_client);

    auto stream = client_stream::create();
    ASSERT_EQ("", send_and_wait(connection, "Upload", { stream }));
    stream->complete("camera failed");

    auto sent = messages.wait_for(2);
    ASSERT_EQ("{\"error\":\"camera failed\",\"invocationId\":\"1\",\"type\":3}\x1e", sent[1]);

    stop(connection);
}

TEST(client_stream, every_stream_gets_its_own_id)
{
    wire messages;
    auto websocket_client = create_test_websocket_client(messages.send_function());
    auto connection = create_connection(websocket_client);
    start(connection, websocket_client);

    ASSERT_EQ("", send_and_wait(connection, "Upload", { client_stream::create(), client_stream::create() }));
    ASSERT_EQ("", send_and_wait(connection, "Upload", { client_stream::create() }));

    auto sent = messages.wait_for(2);
    ASSERT_EQ("{\"arguments\":[],\"streamIds\":[\"1\",\"2\"],\"target\":\"Upload\",\"type\":1}\x1e", sent[0]);
    ASSERT_EQ("{\"arguments\":[],\"streamIds\":[\"3\"],\"target\":\"Upload\",\"type\":1}\x1e", sent[1]);

    stop(connection);
}

TEST(client_stream, a_stream_belongs_to_one_invocation)
{
    wire messages;
    auto websocket_client = create_test_websocket_client(messages.send_function());
    auto connection = create_connection(websocket_client);
    start(connection, websocket_client);

    auto stream = client_stream::create();
    ASSERT_EQ("", send_and_wait(connection, "Upload", { stream }));
    auto unsent = client_stream::create();
    ASSERT_EQ("a client_stream can only be passed to one invocation, and must not be null",
        send_and_wait(connection, "Upload", { unsent, stream }));
    ASSERT_EQ("a client_stream can only be passed to one invocation, and must not be null",
        send_and_wait(connection, "Upload", { nullptr }));

    // the rejected invocation leaves the stream to its first invocation
    outcomes kept;
    outcomes rejected;
    stream->write(value("still mine"), kept.next());
    unsent->write(value("never sent"), rejected.next());
    ASSERT_EQ((std::vector<std::string>{ "" }), kept.wait_for(1));
    ASSERT_EQ((std::vector<std::string>{ "the invocation of this stream was not sent" }), rejected.wait_for(1));
    auto sent = messages.wait_for(2);
    ASSERT_EQ(2u, sent.size());
    ASSERT_EQ("{\"invocationId\":\"1\",\"item\":\"still mine\",\"type\":2}\x1e", sent[1]);

    stop(connection);
}

TEST(client_stream, send_on_a_stopped_connection_fails_the_stream)
{
    auto websocket_client = create_test_websocket_client();
    auto connection = create_connection(websocket_client);

    auto stream = client_stream::create();
    ASSERT_EQ("cannot send data when the connection is not in the connected state. current connection state: disconnected",
        send_and_wait(connection, "Upload", { stream }));

    outcomes results;
    stream->write(value("x"), results.next());
    ASSERT_EQ((std::vector<std::string>{ "cannot send data when the connection is not in the connected state. current connection state: disconnected" }), results.wait_for(1));
    ASSERT_TRUE(stream->is_completed());
}

TEST(client_stream, invocation_completion_ends_the_stream)
{
    wire messages;
    auto websocket_client = create_test_websocket_client(messages.send_function());
    auto connection = create_connection(websocket_client);
    start(connection, websocket_client);

    auto stream = client_stream::create();
    auto invoked = manual_reset_event<std::string>();
    connection.invoke("Upload", std::vector<signalr::value>{ value("camera") }, { stream },
        [&invoked](const signalr::value& result, std::exception_ptr exception)
        {
            if (exception)
            {
                invoked.set(exception);
                return;
            }
            invoked.set(result.as_string());
        });

    auto sent = messages.wait_for(1);
    ASSERT_EQ("{\"arguments\":[\"camera\"],\"invocationId\":\"0\",\"streamIds\":[\"1\"],\"target\":\"Upload\",\"type\":1}\x1e", sent[0]);

    websocket_client->receive_message("{\"type\":3,\"invocationId\":\"0\",\"result\":\"done early\"}\x1e");
    ASSERT_EQ("done early", invoked.get());

    outcomes results;
    stream->write(value("late"), results.next());
    ASSERT_EQ((std::vector<std::string>{ "the invocation of this stream has completed" }), results.wait_for(1));

    stop(connection);
}

TEST(client_stream, writes_after_the_connection_was_lost_fail)
{
    wire messages;
    auto websocket_client = create_test_websocket_client(messages.send_function());
    auto connection = create_connection(websocket_client);
    start(connection, websocket_client);

    auto stream = client_stream::create();
    ASSERT_EQ("", send_and_wait(connection, "Upload", { stream }));
    stop(connection);

    outcomes results;
    stream->write(value("x"), results.next());
    ASSERT_EQ((std::vector<std::string>{ "the connection of this stream was lost" }), results.wait_for(1));

    start(connection, websocket_client);
    stream->write(value("y"), results.next());
    ASSERT_EQ((std::vector<std::string>{ "the connection of this stream was lost", "the connection of this stream was lost" }), results.wait_for(2));
    ASSERT_EQ(1u, messages.wait_for(1).size());

    stop(connection);
}
