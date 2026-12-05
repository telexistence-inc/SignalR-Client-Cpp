// Copyright (c) Telexistence Inc.
// Licensed under the MIT license. See LICENSE.txt in the project root for more information.

#include "stdafx.h"
#include "test_utils.h"
#include "hub_connection_harness.h"
#include "server_stream_state.h"
#include "signalrclient/client_stream.h"
#include "signalrclient/server_stream.h"
#include "signalrclient/signalr_exception.h"
#include <condition_variable>
#include <thread>

using namespace signalr;
using namespace std::chrono;

namespace
{
    // Records what a stream hands to its callbacks: "item:<string item>" and "complete:<error message>".
    class stream_recorder
    {
    public:
        std::function<void(const signalr::value&)> on_item()
        {
            return [this](const signalr::value& item) { record("item:" + item.as_string()); };
        }

        std::function<void(std::exception_ptr)> on_complete()
        {
            return [this](std::exception_ptr error) { record("complete:" + message_of(error)); };
        }

        // Waits until `count` callbacks ran, and returns all recorded so far.
        std::vector<std::string> wait_for(size_t count)
        {
            std::unique_lock<std::mutex> lock(m_lock);
            if (!m_changed.wait_for(lock, seconds(10), [&]() { return m_events.size() >= count; }))
            {
                ADD_FAILURE() << "timed out waiting for " << count << " callbacks, got: " << dump_vector(m_events);
            }
            return m_events;
        }

        std::vector<std::string> get()
        {
            std::lock_guard<std::mutex> lock(m_lock);
            return m_events;
        }

    private:
        void record(const std::string& event)
        {
            std::lock_guard<std::mutex> lock(m_lock);
            m_events.push_back(event);
            m_changed.notify_all();
        }

        std::mutex m_lock;
        std::condition_variable m_changed;
        std::vector<std::string> m_events;
    };

    std::string stream_item(const std::string& invocation_id, const std::string& item)
    {
        return "{\"type\":2,\"invocationId\":\"" + invocation_id + "\",\"item\":\"" + item + "\"}\x1e";
    }

    std::string completion(const std::string& invocation_id)
    {
        return "{\"type\":3,\"invocationId\":\"" + invocation_id + "\"}\x1e";
    }
}

TEST(server_stream_state, delivers_items_until_the_stream_ends_once)
{
    stream_recorder events;
    server_stream_state state(events.on_item(), events.on_complete());

    state.deliver(value("a"));
    state.deliver(value("b"));
    state.finish(nullptr);
    state.deliver(value("late"));
    state.finish(std::make_exception_ptr(signalr_exception("late error")));
    state.cancel();

    ASSERT_EQ((std::vector<std::string>{ "item:a", "item:b", "complete:" }), events.get());
    ASSERT_TRUE(state.is_completed());
}

TEST(server_stream_state, cancel_runs_the_canceler_and_reports_the_cancellation)
{
    stream_recorder events;
    server_stream_state state(events.on_item(), events.on_complete());
    int canceled = 0;
    state.attach([&canceled]() { ++canceled; });

    state.cancel();
    state.cancel();
    state.deliver(value("late"));

    ASSERT_EQ(1, canceled);
    ASSERT_EQ((std::vector<std::string>{ "complete:the stream was canceled" }), events.get());
}

TEST(server_stream_state, cancel_before_attach_runs_the_canceler_on_attach)
{
    stream_recorder events;
    server_stream_state state(events.on_item(), events.on_complete());
    int canceled = 0;

    state.cancel();
    state.attach([&canceled]() { ++canceled; });

    ASSERT_EQ(1, canceled);
    ASSERT_EQ((std::vector<std::string>{ "complete:the stream was canceled" }), events.get());
}

TEST(server_stream_state, no_canceler_runs_after_the_stream_finished)
{
    server_stream_state state(nullptr, nullptr);
    int canceled = 0;
    state.attach([&canceled]() { ++canceled; });

    state.finish(nullptr);
    state.cancel();

    ASSERT_EQ(0, canceled);
}

TEST(server_stream_state, the_item_callback_can_cancel)
{
    std::vector<std::string> events;
    std::shared_ptr<server_stream_state> state;
    state = std::make_shared<server_stream_state>(
        [&events, &state](const signalr::value& item)
        {
            events.push_back("item:" + item.as_string());
            state->cancel();
        },
        [&events](std::exception_ptr error) { events.push_back("complete:" + message_of(error)); });

    state->deliver(value("a"));
    state->deliver(value("b"));

    ASSERT_EQ((std::vector<std::string>{ "item:a", "complete:the stream was canceled" }), events);
}

TEST(server_stream_state, cancel_waits_for_a_running_item_callback)
{
    std::mutex lock;
    std::condition_variable changed;
    bool in_item = false;
    bool release_item = false;
    std::vector<std::string> events;

    server_stream_state state(
        [&](const signalr::value&)
        {
            std::unique_lock<std::mutex> guard(lock);
            in_item = true;
            changed.notify_all();
            changed.wait(guard, [&]() { return release_item; });
            events.push_back("item done");
        },
        [&](std::exception_ptr)
        {
            std::lock_guard<std::mutex> guard(lock);
            events.push_back("complete");
        });

    std::thread delivering([&state]() { state.deliver(value("a")); });
    {
        std::unique_lock<std::mutex> guard(lock);
        ASSERT_TRUE(changed.wait_for(guard, seconds(10), [&]() { return in_item; }));
    }

    std::atomic<bool> cancel_returned{ false };
    std::thread canceling([&]() { state.cancel(); cancel_returned = true; });
    std::this_thread::sleep_for(milliseconds(100));
    EXPECT_FALSE(cancel_returned);

    {
        std::lock_guard<std::mutex> guard(lock);
        release_item = true;
        changed.notify_all();
    }
    delivering.join();
    canceling.join();

    ASSERT_EQ((std::vector<std::string>{ "item done", "complete" }), events);
}

TEST(server_stream_state, ending_releases_the_callbacks)
{
    auto captured = std::make_shared<int>(0);
    server_stream_state state([captured](const signalr::value&) {}, [captured](std::exception_ptr) {});
    ASSERT_EQ(3, captured.use_count());

    state.finish(nullptr);

    ASSERT_EQ(1, captured.use_count());
}

TEST(server_stream, sends_a_stream_invocation_and_delivers_items_until_completion)
{
    wire messages;
    auto websocket_client = create_test_websocket_client(messages.send_function());
    auto connection = create_connection(websocket_client);
    start(connection, websocket_client);

    stream_recorder events;
    auto stream = connection.stream("Counter", { value(3.0), value("tick") }, events.on_item(), events.on_complete());

    ASSERT_EQ("{\"arguments\":[3,\"tick\"],\"invocationId\":\"0\",\"target\":\"Counter\",\"type\":4}\x1e", messages.wait_for(1)[0]);
    websocket_client->receive_message(stream_item("0", "a"));
    websocket_client->receive_message(stream_item("0", "b") + stream_item("0", "c"));
    websocket_client->receive_message(completion("0"));

    ASSERT_EQ((std::vector<std::string>{ "item:a", "item:b", "item:c", "complete:" }), events.wait_for(4));
    ASSERT_TRUE(stream->is_completed());

    stop(connection);
}

TEST(server_stream, a_hub_error_ends_the_stream_with_it)
{
    wire messages;
    auto websocket_client = create_test_websocket_client(messages.send_function());
    auto connection = create_connection(websocket_client);
    start(connection, websocket_client);

    stream_recorder events;
    auto stream = connection.stream("Counter", {}, events.on_item(), events.on_complete());
    messages.wait_for(1);
    websocket_client->receive_message(stream_item("0", "a"));
    websocket_client->receive_message("{\"type\":3,\"invocationId\":\"0\",\"error\":\"camera failed\"}\x1e");

    ASSERT_EQ((std::vector<std::string>{ "item:a", "complete:camera failed" }), events.wait_for(2));

    stop(connection);
}

TEST(server_stream, cancel_sends_a_cancel_invocation_and_ignores_what_follows)
{
    wire messages;
    auto websocket_client = create_test_websocket_client(messages.send_function());
    auto connection = create_connection(websocket_client);
    start(connection, websocket_client);

    stream_recorder events;
    auto stream = connection.stream("Counter", {}, events.on_item(), events.on_complete());
    messages.wait_for(1);
    websocket_client->receive_message(stream_item("0", "a"));
    events.wait_for(1);

    stream->cancel();
    ASSERT_EQ((std::vector<std::string>{ "item:a", "complete:the stream was canceled" }), events.get());
    ASSERT_TRUE(stream->is_completed());
    ASSERT_EQ("{\"invocationId\":\"0\",\"type\":5}\x1e", messages.wait_for(2)[1]);

    // already on their way when the server got the cancellation
    websocket_client->receive_message(stream_item("0", "b"));
    websocket_client->receive_message(completion("0"));

    // messages are processed in order, so once this result is in, the ones above have been handled
    auto echoed = manual_reset_event<std::string>();
    connection.invoke("Echo", { value("x") }, [&echoed](const signalr::value& result, std::exception_ptr) { echoed.set(result.as_string()); });
    messages.wait_for(3);
    websocket_client->receive_message("{\"type\":3,\"invocationId\":\"1\",\"result\":\"x\"}\x1e");
    ASSERT_EQ("x", echoed.get());
    ASSERT_EQ(2u, events.get().size());

    stream->cancel();
    ASSERT_EQ(3u, messages.wait_for(3).size());

    stop(connection);
}

TEST(server_stream, invocations_and_streams_get_distinct_ids)
{
    wire messages;
    auto websocket_client = create_test_websocket_client(messages.send_function());
    auto connection = create_connection(websocket_client);
    start(connection, websocket_client);

    auto invoked = manual_reset_event<std::string>();
    connection.invoke("Echo", { value("x") }, [&invoked](const signalr::value& result, std::exception_ptr) { invoked.set(result.as_string()); });
    stream_recorder events;
    auto stream = connection.stream("Counter", {}, events.on_item(), events.on_complete());

    auto sent = messages.wait_for(2);
    ASSERT_EQ("{\"arguments\":[\"x\"],\"invocationId\":\"0\",\"target\":\"Echo\",\"type\":1}\x1e", sent[0]);
    ASSERT_EQ("{\"arguments\":[],\"invocationId\":\"1\",\"target\":\"Counter\",\"type\":4}\x1e", sent[1]);

    websocket_client->receive_message("{\"type\":3,\"invocationId\":\"0\",\"result\":\"x\"}\x1e");
    ASSERT_EQ("x", invoked.get());
    websocket_client->receive_message(stream_item("1", "still streaming"));
    ASSERT_EQ((std::vector<std::string>{ "item:still streaming" }), events.wait_for(1));
    ASSERT_FALSE(stream->is_completed());

    stop(connection);
}

TEST(server_stream, a_lost_connection_ends_the_stream)
{
    wire messages;
    auto websocket_client = create_test_websocket_client(messages.send_function());
    auto connection = create_connection(websocket_client);
    start(connection, websocket_client);

    stream_recorder events;
    auto stream = connection.stream("Counter", {}, events.on_item(), events.on_complete());
    messages.wait_for(1);
    stop(connection);

    ASSERT_EQ((std::vector<std::string>{ "complete:connection was stopped before invocation result was received" }), events.wait_for(1));

    start(connection, websocket_client);
    stream->cancel();
    websocket_client->receive_message(stream_item("0", "from the old connection"));
    stop(connection);
    ASSERT_EQ(1u, messages.wait_for(1).size());
    ASSERT_EQ(1u, events.get().size());
}

TEST(server_stream, streaming_on_a_stopped_connection_fails)
{
    auto websocket_client = create_test_websocket_client();
    auto connection = create_connection(websocket_client);

    stream_recorder events;
    auto stream = connection.stream("Counter", {}, events.on_item(), events.on_complete());

    ASSERT_EQ((std::vector<std::string>{ "complete:cannot send data when the connection is not in the connected state. current connection state: disconnected" }),
        events.wait_for(1));
    ASSERT_TRUE(stream->is_completed());
}

TEST(server_stream, the_completion_callback_can_start_another_stream)
{
    wire messages;
    auto websocket_client = create_test_websocket_client(messages.send_function());
    auto connection = create_connection(websocket_client);
    start(connection, websocket_client);

    stream_recorder retried;
    auto retry_started = manual_reset_event<void>();
    std::shared_ptr<server_stream> retry;
    auto stream = connection.stream("Counter", {}, nullptr, [&](std::exception_ptr)
        {
            retry = connection.stream("Counter", {}, retried.on_item(), retried.on_complete());
            retry_started.set();
        });
    messages.wait_for(1);
    stop(connection);

    retry_started.get();
    ASSERT_EQ((std::vector<std::string>{ "complete:cannot send data when the connection is not in the connected state. current connection state: disconnected" }),
        retried.get());
}

TEST(server_stream, an_item_callback_that_throws_does_not_end_the_stream)
{
    wire messages;
    auto websocket_client = create_test_websocket_client(messages.send_function());
    auto connection = create_connection(websocket_client);
    start(connection, websocket_client);

    stream_recorder events;
    auto record = events.on_item();
    auto stream = connection.stream("Counter", {}, [record](const signalr::value& item)
        {
            record(item);
            throw std::runtime_error("consumer failed");
        }, events.on_complete());
    messages.wait_for(1);
    websocket_client->receive_message(stream_item("0", "a"));
    websocket_client->receive_message(stream_item("0", "b"));
    websocket_client->receive_message(completion("0"));

    ASSERT_EQ((std::vector<std::string>{ "item:a", "item:b", "complete:" }), events.wait_for(3));
    ASSERT_EQ(connection_state::connected, connection.get_connection_state());

    stop(connection);
}

TEST(server_stream, client_streams_end_with_the_server_stream)
{
    wire messages;
    auto websocket_client = create_test_websocket_client(messages.send_function());
    auto connection = create_connection(websocket_client);
    start(connection, websocket_client);

    auto upload = client_stream::create();
    stream_recorder events;
    auto stream = connection.stream("Transform", { value("upper") }, { upload }, events.on_item(), events.on_complete());
    upload->write(value("a"));

    auto sent = messages.wait_for(2);
    ASSERT_EQ("{\"arguments\":[\"upper\"],\"invocationId\":\"0\",\"streamIds\":[\"1\"],\"target\":\"Transform\",\"type\":4}\x1e", sent[0]);
    ASSERT_EQ("{\"invocationId\":\"1\",\"item\":\"a\",\"type\":2}\x1e", sent[1]);

    websocket_client->receive_message(stream_item("0", "A"));
    websocket_client->receive_message(completion("0"));
    ASSERT_EQ((std::vector<std::string>{ "item:A", "complete:" }), events.wait_for(2));

    auto written = manual_reset_event<void>();
    upload->write(value("late"), [&written](std::exception_ptr error) { written.set(error); });
    ASSERT_THROW(written.get(), signalr_exception);

    stop(connection);
}

TEST(server_stream, cancel_ends_its_client_streams)
{
    wire messages;
    auto websocket_client = create_test_websocket_client(messages.send_function());
    auto connection = create_connection(websocket_client);
    start(connection, websocket_client);

    auto upload = client_stream::create();
    auto stream = connection.stream("Transform", {}, { upload }, nullptr);
    messages.wait_for(1);
    stream->cancel();

    ASSERT_TRUE(upload->is_completed());
    ASSERT_EQ("{\"invocationId\":\"0\",\"type\":5}\x1e", messages.wait_for(2)[1]);

    stop(connection);
}
