// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#include "stdafx.h"
#include "asio_runtime.h"
#include <mutex>

namespace signalr
{
    std::shared_ptr<asio_runtime> asio_runtime::acquire()
    {
        static std::mutex lock;
        static std::weak_ptr<asio_runtime> instance;

        std::lock_guard<std::mutex> guard(lock);
        auto runtime = instance.lock();
        if (!runtime)
        {
            runtime = std::shared_ptr<asio_runtime>(new asio_runtime());
            instance = runtime;
        }
        return runtime;
    }

    asio_runtime::asio_runtime()
        : m_context(std::make_shared<boost::asio::io_context>(1)),
        m_work(boost::asio::make_work_guard(*m_context))
    {
        auto context = m_context;
        m_thread = std::thread([context]()
            {
                while (true)
                {
                    try
                    {
                        context->run();
                        return;
                    }
                    catch (...)
                    {
                        // A handler threw; the clients report their errors through callbacks, so keep serving the others.
                    }
                }
            });
    }

    asio_runtime::~asio_runtime()
    {
        m_work.reset();
        if (m_thread.get_id() == std::this_thread::get_id())
        {
            m_thread.detach();
        }
        else
        {
            m_thread.join();
        }
    }
}
