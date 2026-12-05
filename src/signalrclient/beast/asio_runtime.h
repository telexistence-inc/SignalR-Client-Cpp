// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#pragma once

#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <memory>
#include <thread>

namespace signalr
{
    // The io_context and I/O thread shared by all built-in HTTP and WebSocket clients. It exists as long as
    // one of them holds it. Handlers must not block: they run on this single thread, which is why the
    // clients hand their completion callbacks to the connection's scheduler instead of calling them here.
    class asio_runtime
    {
    public:
        static std::shared_ptr<asio_runtime> acquire();

        asio_runtime(const asio_runtime&) = delete;
        asio_runtime& operator=(const asio_runtime&) = delete;
        ~asio_runtime();

        boost::asio::io_context& context() noexcept { return *m_context; }

    private:
        asio_runtime();

        // Shared with the thread, so that the last client may also be released on the I/O thread itself.
        std::shared_ptr<boost::asio::io_context> m_context;
        boost::asio::executor_work_guard<boost::asio::io_context::executor_type> m_work;
        std::thread m_thread;
    };
}
