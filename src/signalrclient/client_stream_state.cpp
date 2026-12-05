// Copyright (c) Telexistence Inc.
// Licensed under the MIT license. See LICENSE.txt in the project root for more information.

#include "stdafx.h"
#include "client_stream_state.h"
#include "signalrclient/client_stream.h"
#include "signalrclient/signalr_exception.h"

namespace signalr
{
    bool client_stream_state::bind(const std::string& stream_id)
    {
        std::lock_guard<std::mutex> lock(m_lock);
        if (m_bound)
        {
            return false;
        }
        m_bound = true;
        m_stream_id = stream_id;
        return true;
    }

    void client_stream_state::attach(sender send)
    {
        {
            std::lock_guard<std::mutex> lock(m_lock);
            if (m_failure)
            {
                return;
            }
            m_send = std::move(send);
            if (m_draining || m_queue.empty())
            {
                return;
            }
            m_draining = true;
        }
        drain();
    }

    bool client_stream_state::rebind(const std::string& stream_id)
    {
        std::lock_guard<std::mutex> lock(m_lock);
        if (m_failure)
        {
            return false;
        }
        m_stream_id = stream_id;
        // writes queue until attach(), instead of failing on the lost connection
        m_send = nullptr;
        if (m_completed && (m_queue.empty() || !m_queue.back().is_completion))
        {
            m_queue.push_back(operation{ true, signalr::value(), m_completion_error, nullptr });
        }
        return true;
    }

    void client_stream_state::fail(std::exception_ptr error)
    {
        std::deque<operation> pending;
        {
            std::lock_guard<std::mutex> lock(m_lock);
            if (m_failure)
            {
                return;
            }
            m_failure = error;
            m_send = nullptr;
            pending.swap(m_queue);
        }

        for (auto& op : pending)
        {
            report(op.done, error);
        }
    }

    void client_stream_state::write(const signalr::value& item, callback done)
    {
        enqueue(operation{ false, item, std::string(), std::move(done) }, false);
    }

    void client_stream_state::complete(const std::string& error, callback done)
    {
        enqueue(operation{ true, signalr::value(), error, std::move(done) }, true);
    }

    bool client_stream_state::is_completed() const
    {
        std::lock_guard<std::mutex> lock(m_lock);
        return m_completed || m_failure;
    }

    bool client_stream_state::has_failed() const
    {
        std::lock_guard<std::mutex> lock(m_lock);
        return m_failure != nullptr;
    }

    void client_stream_state::enqueue(operation op, bool completes)
    {
        std::exception_ptr rejected;
        bool start_draining = false;
        {
            std::lock_guard<std::mutex> lock(m_lock);
            if (m_completed)
            {
                rejected = std::make_exception_ptr(signalr_exception("the stream has already been completed"));
            }
            else if (m_failure)
            {
                rejected = m_failure;
            }
            else
            {
                if (completes)
                {
                    m_completed = true;
                    m_completion_error = op.error;
                }
                m_queue.push_back(std::move(op));
                if (m_send && !m_draining)
                {
                    m_draining = true;
                    start_draining = true;
                }
            }
        }

        if (rejected)
        {
            report(op.done, rejected);
        }
        else if (start_draining)
        {
            drain();
        }
    }

    void client_stream_state::drain()
    {
        while (true)
        {
            operation op;
            sender send;
            std::string stream_id;
            {
                std::lock_guard<std::mutex> lock(m_lock);
                if (m_queue.empty() || !m_send)
                {
                    m_draining = false;
                    return;
                }
                op = std::move(m_queue.front());
                m_queue.pop_front();
                send = m_send;
                stream_id = m_stream_id;
            }

            // Sends outside the lock: a callback that runs inline may write again, which queues behind this.
            auto done = op.done;
            auto on_sent = [done](std::exception_ptr error) { report(done, error); };
            if (op.is_completion)
            {
                send(completion_message(stream_id, op.error, signalr::value(), false), on_sent);
            }
            else
            {
                send(stream_item_message(stream_id, op.item), on_sent);
            }
        }
    }

    void client_stream_state::report(const callback& done, std::exception_ptr error)
    {
        if (done)
        {
            done(error);
        }
    }

    std::shared_ptr<client_stream> client_stream::create()
    {
        return std::shared_ptr<client_stream>(new client_stream());
    }

    client_stream::client_stream()
        : m_state(std::make_shared<client_stream_state>())
    { }

    client_stream::~client_stream() = default;

    void client_stream::write(const signalr::value& item, std::function<void(std::exception_ptr)> callback)
    {
        m_state->write(item, std::move(callback));
    }

    void client_stream::complete(std::function<void(std::exception_ptr)> callback)
    {
        m_state->complete(std::string(), std::move(callback));
    }

    void client_stream::complete(const std::string& error, std::function<void(std::exception_ptr)> callback)
    {
        m_state->complete(error, std::move(callback));
    }

    bool client_stream::is_completed() const
    {
        return m_state->is_completed();
    }
}
