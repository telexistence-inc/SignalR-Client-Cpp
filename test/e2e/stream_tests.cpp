// Copyright (c) Telexistence Inc.
// Licensed under the MIT license. See LICENSE.txt in the project root for more information.

#include "e2e_utils.h"
#include "signalrclient/client_stream.h"
#include <algorithm>
#include <condition_variable>
#include <mutex>

using namespace signalr;

namespace
{
    std::future<value> invoke_async(hub_connection& connection, const std::string& method, const std::vector<value>& arguments,
        const std::vector<std::shared_ptr<client_stream>>& streams)
    {
        auto done = std::make_shared<std::promise<value>>();
        connection.invoke(method, arguments, streams, [done](const value& result, std::exception_ptr exception)
            {
                if (exception)
                {
                    done->set_exception(exception);
                }
                else
                {
                    done->set_value(result);
                }
            });
        return done->get_future();
    }

    void streams_items_to_the_server(hub_connection_builder builder)
    {
        auto connection = builder.build();
        start(connection);

        auto stream = client_stream::create();
        stream->write("queued");
        auto result = invoke_async(connection, "Concat", { "-" }, { stream });
        stream->write("written");
        stream->write("after");
        stream->complete();

        ASSERT_EQ("queued-written-after", wait_for(result, "Concat").as_string());
        stop(connection);
    }
}

TEST(e2e_stream, invoke_streams_items_over_json)
{
    SKIP_WITHOUT_TEST_SERVER();
    streams_items_to_the_server(hub_connection_builder::create(test_hub_url()));
}

#ifdef USE_MSGPACK
TEST(e2e_stream, invoke_streams_items_over_messagepack)
{
    SKIP_WITHOUT_TEST_SERVER();
    streams_items_to_the_server(hub_connection_builder::create(test_hub_url()).with_messagepack_hub_protocol());
}
#endif

TEST(e2e_stream, invoke_fills_several_stream_parameters)
{
    SKIP_WITHOUT_TEST_SERVER();
    auto connection = hub_connection_builder::create(test_hub_url()).build();
    start(connection);

    auto first = client_stream::create();
    auto second = client_stream::create();
    auto result = invoke_async(connection, "ConcatTwo", {}, { first, second });
    second->write("c");
    first->write("a");
    first->write("b");
    second->complete();
    first->complete();

    ASSERT_EQ("a,b,c", wait_for(result, "ConcatTwo").as_string());
    stop(connection);
}

TEST(e2e_stream, send_streams_items_to_the_server)
{
    SKIP_WITHOUT_TEST_SERVER();
    auto connection = hub_connection_builder::create(test_hub_url()).build();
    std::promise<std::string> uploaded;
    auto future = uploaded.get_future();
    connection.on("Uploaded", [&uploaded](const std::vector<value>& arguments) { uploaded.set_value(arguments[0].as_string()); });
    start(connection);

    auto stream = client_stream::create();
    std::promise<std::exception_ptr> sent;
    auto sent_future = sent.get_future();
    connection.send("UploadToCaller", {}, { stream }, [&sent](std::exception_ptr exception) { sent.set_value(exception); });
    rethrow_if(wait_for(sent_future, "send"));
    stream->write("x");
    stream->write("y");
    stream->complete();

    ASSERT_EQ("x,y", wait_for(future, "Uploaded"));
    stop(connection);
}

TEST(e2e_stream, completing_with_an_error_fails_the_invocation)
{
    SKIP_WITHOUT_TEST_SERVER();
    auto connection = hub_connection_builder::create(test_hub_url()).build();
    start(connection);

    auto stream = client_stream::create();
    auto result = invoke_async(connection, "Concat", { "," }, { stream });
    stream->write("partial");
    stream->complete("camera failed");

    ASSERT_THROW(wait_for(result, "Concat"), std::exception);
    ASSERT_EQ("still connected", invoke(connection, "Echo", { "still connected" }).as_string());
    stop(connection);
}

TEST(e2e_stream, a_restartable_send_carries_on_after_reconnecting)
{
    SKIP_WITHOUT_TEST_SERVER();
    std::mutex lock;
    std::condition_variable changed;
    std::vector<std::string> relayed;
    std::promise<void> reconnected;
    auto reconnected_future = reconnected.get_future();
    auto connection = hub_connection_builder::create(test_hub_url()).with_automatic_reconnect().build();
    connection.on("Relayed", [&](const std::vector<value>& arguments)
        {
            std::lock_guard<std::mutex> guard(lock);
            relayed.push_back(arguments[0].as_string());
            changed.notify_all();
        });
    auto was_relayed = [&](const std::string& item)
    {
        std::unique_lock<std::mutex> guard(lock);
        return changed.wait_for(guard, e2e_timeout, [&]() { return std::find(relayed.begin(), relayed.end(), item) != relayed.end(); });
    };
    connection.set_reconnected([&reconnected](const std::string&) { reconnected.set_value(); });
    start(connection);

    auto frames = client_stream::create();
    std::promise<std::exception_ptr> sent;
    auto sent_future = sent.get_future();
    connection.send("Relay", {}, { frames }, on_connection_lost::restart_after_reconnect,
        [&sent](std::exception_ptr exception) { sent.set_value(exception); });
    rethrow_if(wait_for(sent_future, "send"));
    frames->write("before");
    ASSERT_TRUE(was_relayed("before"));

    send(connection, "DropConnection");
    wait_for(reconnected_future, "reconnected");
    frames->write("after");
    ASSERT_TRUE(was_relayed("after"));

    stop(connection);
    ASSERT_TRUE(frames->is_completed());
}
