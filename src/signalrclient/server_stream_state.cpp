// Copyright (c) Telexistence Inc.
// Licensed under the MIT license. See LICENSE.txt in the project root for more information.

#include "stdafx.h"
#include "server_stream_state.h"
#include "signalrclient/server_stream.h"
#include "signalrclient/signalr_exception.h"

namespace signalr
{
    server_stream_state::server_stream_state(item_callback on_item, completion_callback on_complete)
        : m_on_item(std::move(on_item)), m_on_complete(std::move(on_complete))
    { }

    void server_stream_state::attach(canceler cancel)
    {
        {
            std::lock_guard<std::recursive_mutex> lock(m_lock);
            if (!m_cancel_requested)
            {
                if (!m_ended)
                {
                    m_cancel = std::move(cancel);
                }
                return;
            }
        }
        cancel();
    }

    void server_stream_state::deliver(const signalr::value& item)
    {
        std::lock_guard<std::recursive_mutex> lock(m_lock);
        if (m_ended || !m_on_item)
        {
            return;
        }
        // a copy, because the callback may end the stream, which releases m_on_item
        auto on_item = m_on_item;
        on_item(item);
    }

    void server_stream_state::finish(std::exception_ptr error)
    {
        completion_callback on_complete;
        if (end(on_complete) && on_complete)
        {
            on_complete(error);
        }
    }

    void server_stream_state::cancel()
    {
        canceler cancel;
        completion_callback on_complete;
        {
            std::lock_guard<std::recursive_mutex> lock(m_lock);
            if (m_ended)
            {
                return;
            }
            m_cancel_requested = true;
            cancel = m_cancel;
            end(on_complete);
        }

        if (cancel)
        {
            cancel();
        }
        if (on_complete)
        {
            on_complete(std::make_exception_ptr(signalr_exception("the stream was canceled")));
        }
    }

    bool server_stream_state::is_completed() const
    {
        return m_ended;
    }

    bool server_stream_state::end(completion_callback& on_complete)
    {
        std::lock_guard<std::recursive_mutex> lock(m_lock);
        if (m_ended)
        {
            return false;
        }
        m_ended = true;
        on_complete = std::move(m_on_complete);
        // releases what the callbacks captured, which may include this stream's own handle
        m_on_complete = nullptr;
        m_on_item = nullptr;
        m_cancel = nullptr;
        return true;
    }

    server_stream::server_stream(std::shared_ptr<server_stream_state> state)
        : m_state(std::move(state))
    { }

    server_stream::~server_stream() = default;

    void server_stream::cancel()
    {
        m_state->cancel();
    }

    bool server_stream::is_completed() const
    {
        return m_state->is_completed();
    }
}
