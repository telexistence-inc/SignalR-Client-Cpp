// Copyright (c) Telexistence Inc.
// Licensed under the MIT license. See LICENSE.txt in the project root for more information.

#include "e2e_utils.h"
#include "signalrclient/client_stream.h"
#include "signalrclient/server_stream.h"
#include <thread>

using namespace signalr;

namespace
{
    struct stream_result
    {
        std::vector<value> items;
        std::exception_ptr error;
    };

    // Starts a stream and collects its items until it ends.
    std::future<stream_result> collect(hub_connection& connection, const std::string& method, const std::vector<value>& arguments,
        const std::vector<std::shared_ptr<client_stream>>& streams = {}, std::shared_ptr<server_stream>* handle = nullptr)
    {
        auto result = std::make_shared<stream_result>();
        auto done = std::make_shared<std::promise<stream_result>>();
        auto stream = connection.stream(method, arguments, streams,
            [result](const value& item) { result->items.push_back(item); },
            [result, done](std::exception_ptr error)
            {
                result->error = error;
                done->set_value(*result);
            });
        if (handle)
        {
            *handle = stream;
        }
        return done->get_future();
    }

    std::string message_of(std::exception_ptr exception)
    {
        try
        {
            rethrow_if(exception);
            return "";
        }
        catch (const std::exception& e)
        {
            return e.what();
        }
    }

    void streams_items_from_the_server(hub_connection_builder builder)
    {
        auto connection = builder.build();
        start(connection);

        auto future = collect(connection, "Counter", { 5.0, 0.0 });
        auto result = wait_for(future, "Counter");

        rethrow_if(result.error);
        ASSERT_EQ(5u, result.items.size());
        for (size_t i = 0; i < result.items.size(); ++i)
        {
            ASSERT_EQ(static_cast<double>(i), result.items[i].as_double());
        }
        stop(connection);
    }

    void cancel_reaches_the_hub_method(hub_connection_builder builder)
    {
        auto connection = builder.build();
        start(connection);

        std::promise<void> first_item;
        auto first_item_future = first_item.get_future();
        std::promise<std::exception_ptr> completed;
        auto completed_future = completed.get_future();
        auto stream = connection.stream("Forever", {},
            [&first_item](const value& item) { if (item.as_double() == 0) { first_item.set_value(); } },
            [&completed](std::exception_ptr error) { completed.set_value(error); });
        wait_for(first_item_future, "first item");

        stream->cancel();
        ASSERT_EQ("the stream was canceled", message_of(wait_for(completed_future, "cancel")));

        auto deadline = std::chrono::steady_clock::now() + e2e_timeout;
        while (!invoke(connection, "StreamWasCanceled").as_bool())
        {
            ASSERT_LT(std::chrono::steady_clock::now(), deadline) << "the hub method was not canceled";
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        stop(connection);
    }
}

TEST(e2e_server_stream, receives_items_over_json)
{
    SKIP_WITHOUT_TEST_SERVER();
    streams_items_from_the_server(hub_connection_builder::create(test_hub_url()));
}

#ifdef USE_MSGPACK
TEST(e2e_server_stream, receives_items_over_messagepack)
{
    SKIP_WITHOUT_TEST_SERVER();
    streams_items_from_the_server(hub_connection_builder::create(test_hub_url()).with_messagepack_hub_protocol());
}
#endif

TEST(e2e_server_stream, receives_items_from_a_channel_reader)
{
    SKIP_WITHOUT_TEST_SERVER();
    auto connection = hub_connection_builder::create(test_hub_url()).build();
    start(connection);

    auto future = collect(connection, "Letters", { "abc" });
    auto result = wait_for(future, "Letters");

    rethrow_if(result.error);
    ASSERT_EQ(3u, result.items.size());
    ASSERT_EQ("a", result.items[0].as_string());
    ASSERT_EQ("b", result.items[1].as_string());
    ASSERT_EQ("c", result.items[2].as_string());
    stop(connection);
}

TEST(e2e_server_stream, a_hub_error_ends_the_stream)
{
    SKIP_WITHOUT_TEST_SERVER();
    auto connection = hub_connection_builder::create(test_hub_url()).build();
    start(connection);

    auto future = collect(connection, "FailAfter", { "first" });
    auto result = wait_for(future, "FailAfter");

    ASSERT_EQ(1u, result.items.size());
    ASSERT_EQ("first", result.items[0].as_string());
    ASSERT_NE(std::string::npos, message_of(result.error).find("stream failed")) << message_of(result.error);
    ASSERT_EQ("still connected", invoke(connection, "Echo", { "still connected" }).as_string());
    stop(connection);
}

TEST(e2e_server_stream, cancel_reaches_the_hub_method_over_json)
{
    SKIP_WITHOUT_TEST_SERVER();
    cancel_reaches_the_hub_method(hub_connection_builder::create(test_hub_url()));
}

#ifdef USE_MSGPACK
TEST(e2e_server_stream, cancel_reaches_the_hub_method_over_messagepack)
{
    SKIP_WITHOUT_TEST_SERVER();
    cancel_reaches_the_hub_method(hub_connection_builder::create(test_hub_url()).with_messagepack_hub_protocol());
}
#endif

TEST(e2e_server_stream, streams_in_both_directions)
{
    SKIP_WITHOUT_TEST_SERVER();
    auto connection = hub_connection_builder::create(test_hub_url()).build();
    start(connection);

    auto upload = client_stream::create();
    auto future = collect(connection, "Upper", {}, { upload });
    upload->write("a");
    upload->write("b");
    upload->complete();
    auto result = wait_for(future, "Upper");

    rethrow_if(result.error);
    ASSERT_EQ(2u, result.items.size());
    ASSERT_EQ("A", result.items[0].as_string());
    ASSERT_EQ("B", result.items[1].as_string());
    stop(connection);
}
