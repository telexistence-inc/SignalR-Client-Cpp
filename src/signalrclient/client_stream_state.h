// Copyright (c) Telexistence Inc.
// Licensed under the MIT license. See LICENSE.txt in the project root for more information.

#pragma once

#include "hub_protocol.h"
#include "signalrclient/signalr_value.h"
#include <deque>
#include <exception>
#include <functional>
#include <mutex>
#include <string>

namespace signalr
{
    // The upload side of a client_stream: queues writes until the stream is attached to a sent invocation,
    // then hands stream items and the final completion to the sender, one at a time and in order.
    class client_stream_state
    {
    public:
        using callback = std::function<void(std::exception_ptr)>;
        using sender = std::function<void(const hub_message&, callback)>;

        // Reserves the stream for one invocation. Returns false if it already belongs to one.
        bool bind(const std::string& stream_id);

        // The invocation was handed to the connection: sends what was queued and everything written later.
        void attach(sender send);

        // The invocation is sent again on a new connection, with the stream under a new id; attach() follows.
        // A completed stream sends its completion again. Returns false if the stream has failed.
        bool rebind(const std::string& stream_id);

        // The invocation failed, completed or lost its connection: pending and later writes report the error.
        void fail(std::exception_ptr error);

        void write(const signalr::value& item, callback done);
        void complete(const std::string& error, callback done);
        bool is_completed() const;
        bool has_failed() const;

    private:
        struct operation
        {
            bool is_completion;
            signalr::value item;
            std::string error;
            callback done;
        };

        void enqueue(operation op, bool completes);
        void drain();
        static void report(const callback& done, std::exception_ptr error);

        mutable std::mutex m_lock;
        bool m_bound = false;
        std::string m_stream_id;
        sender m_send;
        std::deque<operation> m_queue;
        bool m_draining = false;
        bool m_completed = false;
        std::string m_completion_error;
        std::exception_ptr m_failure;
    };
}
