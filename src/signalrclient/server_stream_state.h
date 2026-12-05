// Copyright (c) Telexistence Inc.
// Licensed under the MIT license. See LICENSE.txt in the project root for more information.

#pragma once

#include "signalrclient/signalr_value.h"
#include <atomic>
#include <exception>
#include <functional>
#include <mutex>

namespace signalr
{
    // The receiving side of a server_stream: hands items to the item callback one at a time and ends the stream
    // exactly once, with the server's completion, a failure, or cancel().
    class server_stream_state
    {
    public:
        using item_callback = std::function<void(const signalr::value&)>;
        using completion_callback = std::function<void(std::exception_ptr)>;
        using canceler = std::function<void()>;

        server_stream_state(item_callback on_item, completion_callback on_complete);

        // How cancel() reaches the connection; runs right away if cancel() was called before.
        void attach(canceler cancel);

        // An item from the server; ignored once the stream has ended.
        void deliver(const signalr::value& item);

        // The server completed the stream, or the invocation failed or lost its connection. Only the first end counts.
        void finish(std::exception_ptr error);

        void cancel();
        bool is_completed() const;

    private:
        // Ends the stream and hands out the completion callback to run; false if it had already ended.
        bool end(completion_callback& on_complete);

        // Recursive: the item callback may call cancel(). Held while it runs, so that an end on another thread
        // waits for it and no item follows the completion.
        std::recursive_mutex m_lock;
        item_callback m_on_item;
        completion_callback m_on_complete;
        canceler m_cancel;
        std::atomic<bool> m_ended{ false };
        bool m_cancel_requested = false;
    };
}
