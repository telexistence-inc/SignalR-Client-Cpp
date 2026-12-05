// Copyright (c) Telexistence Inc.
// Licensed under the MIT license. See LICENSE.txt in the project root for more information.

#include "stdafx.h"
#include "test_utils.h"
#include "hub_connection_harness.h"
#include "client_stream_state.h"
#include "signalrclient/client_stream.h"
#include "signalrclient/signalr_exception.h"
#include <condition_variable>

using namespace signalr;
using namespace std::chrono;

namespace
{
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

    // Runs a send() and returns the error it reported, "" on success.
    std::string wait_for_send(const std::function<void(std::function<void(std::exception_ptr)>)>& send)
    {
        auto sent = manual_reset_event<void>();
        send([&sent](std::exception_ptr exception) { sent.set(exception); });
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

    std::string send_and_wait(hub_connection& connection, const std::string& method, const std::vector<std::shared_ptr<client_stream>>& streams)
    {
        return wait_for_send([&](std::function<void(std::exception_ptr)> callback)
            {
                connection.send(method, std::vector<signalr::value>(), streams, callback);
            });
    }

    std::string send_restartable_and_wait(hub_connection& connection, const std::vector<signalr::value>& arguments,
        const std::vector<std::shared_ptr<client_stream>>& streams)
    {
        return wait_for_send([&](std::function<void(std::exception_ptr)> callback)
            {
                connection.send("Upload", arguments, streams, on_connection_lost::restart_after_reconnect, callback);
            });
    }

    std::shared_ptr<reconnect_policy> one_immediate_retry()
    {
        return std::make_shared<fixed_delays_reconnect_policy>(std::vector<milliseconds>{ milliseconds(0) });
    }

    // Drops the connection of a test, and waits for each step of the automatic reconnect.
    class network
    {
    public:
        network(hub_connection& connection, std::shared_ptr<test_websocket_client> websocket_client)
            : m_websocket_client(std::move(websocket_client))
        {
            connection.set_reconnecting([this](std::exception_ptr) { m_reconnecting.set(); });
            connection.set_reconnected([this](const std::string&) { m_reconnected.set(); });
        }

        void lose()
        {
            m_websocket_client->receive_message(std::make_exception_ptr(signalr_exception("network down")));
            m_reconnecting.get();
        }

        // Restarted invocations are sent by the time this returns.
        void reconnect()
        {
            answer_handshake(*m_websocket_client);
            m_reconnected.get();
        }

    private:
        std::shared_ptr<test_websocket_client> m_websocket_client;
        manual_reset_event<void> m_reconnecting;
        manual_reset_event<void> m_reconnected;
    };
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

TEST(client_stream, a_restartable_send_is_sent_again_after_reconnecting)
{
    wire messages;
    auto websocket_client = create_test_websocket_client(messages.send_function());
    auto connection = create_connection(websocket_client, one_immediate_retry());
    network link(connection, websocket_client);
    start(connection, websocket_client);

    auto frames = client_stream::create();
    ASSERT_EQ("", send_restartable_and_wait(connection, std::vector<signalr::value>{ value("camera") }, { frames }));
    frames->write(value("before"));
    messages.wait_for(2);

    link.lose();
    outcomes during;
    frames->write(value("during"), during.next());
    ASSERT_EQ((std::vector<std::string>{ "the connection of this stream was lost" }), during.wait_for(1));

    link.reconnect();
    outcomes after;
    frames->write(value("after"), after.next());
    ASSERT_EQ((std::vector<std::string>{ "" }), after.wait_for(1));
    ASSERT_EQ((std::vector<std::string>{
        "{\"arguments\":[\"camera\"],\"streamIds\":[\"1\"],\"target\":\"Upload\",\"type\":1}\x1e",
        "{\"invocationId\":\"1\",\"item\":\"before\",\"type\":2}\x1e",
        "{\"arguments\":[\"camera\"],\"streamIds\":[\"2\"],\"target\":\"Upload\",\"type\":1}\x1e",
        "{\"invocationId\":\"2\",\"item\":\"after\",\"type\":2}\x1e" }), messages.wait_for(4));
    ASSERT_FALSE(frames->is_completed());

    stop(connection);
    outcomes stopped;
    frames->write(value("stopped"), stopped.next());
    ASSERT_EQ((std::vector<std::string>{ "the connection of this stream was stopped" }), stopped.wait_for(1));
    ASSERT_TRUE(frames->is_completed());
}

TEST(client_stream, a_completed_stream_completes_again_after_reconnecting)
{
    wire messages;
    auto websocket_client = create_test_websocket_client(messages.send_function());
    auto connection = create_connection(websocket_client, one_immediate_retry());
    network link(connection, websocket_client);
    start(connection, websocket_client);

    auto done = client_stream::create();
    auto open = client_stream::create();
    ASSERT_EQ("", send_restartable_and_wait(connection, std::vector<signalr::value>(), { done, open }));
    done->complete("camera failed");
    messages.wait_for(2);

    link.lose();
    link.reconnect();
    auto sent = messages.wait_for(4);
    ASSERT_EQ((std::vector<std::string>{
        "{\"arguments\":[],\"streamIds\":[\"3\",\"4\"],\"target\":\"Upload\",\"type\":1}\x1e",
        "{\"error\":\"camera failed\",\"invocationId\":\"3\",\"type\":3}\x1e" }),
        std::vector<std::string>(sent.begin() + 2, sent.end()));

    stop(connection);
}

TEST(client_stream, an_invocation_whose_streams_all_completed_is_not_restarted)
{
    wire messages;
    auto websocket_client = create_test_websocket_client(messages.send_function());
    auto connection = create_connection(websocket_client, one_immediate_retry());
    network link(connection, websocket_client);
    start(connection, websocket_client);

    auto stream = client_stream::create();
    ASSERT_EQ("", send_restartable_and_wait(connection, std::vector<signalr::value>(), { stream }));
    stream->complete();

    link.lose();
    link.reconnect();
    ASSERT_EQ("", send_and_wait(connection, "Marker", {}));
    auto sent = messages.wait_for(3);
    ASSERT_EQ(3u, sent.size());
    ASSERT_EQ("{\"arguments\":[],\"target\":\"Marker\",\"type\":1}\x1e", sent[2]);

    stop(connection);
}

TEST(client_stream, a_plain_send_is_not_restarted)
{
    wire messages;
    auto websocket_client = create_test_websocket_client(messages.send_function());
    auto connection = create_connection(websocket_client, one_immediate_retry());
    network link(connection, websocket_client);
    start(connection, websocket_client);

    auto stream = client_stream::create();
    ASSERT_EQ("", send_and_wait(connection, "Upload", { stream }));

    link.lose();
    link.reconnect();
    outcomes results;
    stream->write(value("after"), results.next());
    ASSERT_EQ((std::vector<std::string>{ "the connection of this stream was lost" }), results.wait_for(1));
    ASSERT_EQ("", send_and_wait(connection, "Marker", {}));
    auto sent = messages.wait_for(2);
    ASSERT_EQ(2u, sent.size());
    ASSERT_EQ("{\"arguments\":[],\"target\":\"Marker\",\"type\":1}\x1e", sent[1]);

    stop(connection);
}

TEST(client_stream, without_automatic_reconnect_a_lost_connection_ends_restartable_streams)
{
    auto websocket_client = create_test_websocket_client();
    auto connection = create_connection(websocket_client);
    auto disconnected = manual_reset_event<void>();
    connection.set_disconnected([&disconnected](std::exception_ptr) { disconnected.set(); });
    start(connection, websocket_client);

    auto stream = client_stream::create();
    ASSERT_EQ("", send_restartable_and_wait(connection, std::vector<signalr::value>(), { stream }));

    websocket_client->receive_message(std::make_exception_ptr(signalr_exception("network down")));
    disconnected.get();
    ASSERT_TRUE(stream->is_completed());
    outcomes results;
    stream->write(value("after"), results.next());
    ASSERT_EQ((std::vector<std::string>{ "the connection of this stream was stopped" }), results.wait_for(1));
}
