// Copyright (c) Telexistence Inc.
// Licensed under the MIT license. See LICENSE.txt in the project root for more information.

#pragma once

#include "gtest/gtest.h"
#include "signalrclient/hub_connection.h"
#include "signalrclient/hub_connection_builder.h"
#include "signalrclient/signalr_value.h"
#include <chrono>
#include <cstdlib>
#include <future>
#include <stdexcept>
#include <string>
#include <vector>

// The hub of test/e2e/server, e.g. http://localhost:5000/testhub. The tests skip without it.
inline std::string test_hub_url()
{
    const char* url = std::getenv("SIGNALR_TEST_URL");
    return url ? url : "";
}

#define SKIP_WITHOUT_TEST_SERVER() \
    if (test_hub_url().empty()) { GTEST_SKIP() << "SIGNALR_TEST_URL is not set"; }

constexpr auto e2e_timeout = std::chrono::seconds(15);

template <class T>
T wait_for(std::future<T>& future, const char* what)
{
    if (future.wait_for(e2e_timeout) != std::future_status::ready)
    {
        throw std::runtime_error(std::string(what) + " did not complete in time");
    }
    return future.get();
}

inline void rethrow_if(std::exception_ptr exception)
{
    if (exception)
    {
        std::rethrow_exception(exception);
    }
}

inline void start(signalr::hub_connection& connection)
{
    std::promise<std::exception_ptr> done;
    auto future = done.get_future();
    connection.start([&done](std::exception_ptr exception) { done.set_value(exception); });
    rethrow_if(wait_for(future, "start"));
}

inline void stop(signalr::hub_connection& connection)
{
    std::promise<std::exception_ptr> done;
    auto future = done.get_future();
    connection.stop([&done](std::exception_ptr exception) { done.set_value(exception); });
    rethrow_if(wait_for(future, "stop"));
}

inline void send(signalr::hub_connection& connection, const std::string& method)
{
    std::promise<std::exception_ptr> done;
    auto future = done.get_future();
    connection.send(method, std::vector<signalr::value>(), [&done](std::exception_ptr exception) { done.set_value(exception); });
    rethrow_if(wait_for(future, method.c_str()));
}

inline signalr::value invoke(signalr::hub_connection& connection, const std::string& method, const std::vector<signalr::value>& arguments = {})
{
    auto done = std::make_shared<std::promise<signalr::value>>();
    auto future = done->get_future();
    connection.invoke(method, arguments, [done](const signalr::value& result, std::exception_ptr exception)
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
    return wait_for(future, method.c_str());
}
