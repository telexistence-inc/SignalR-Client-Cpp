// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#pragma once

#include "logger.h"
#include "signalrclient/reconnect_policy.h"
#include "signalrclient/scheduler.h"
#include <chrono>
#include <functional>
#include <memory>
#include <mutex>

namespace signalr
{
    // The retry loop after one connection loss: asks the policy for a delay, waits on the scheduler, runs an
    // attempt, and repeats until an attempt succeeds, the policy gives up, or cancel() is called. Calls the
    // finished callback exactly once.
    class reconnector : public std::enable_shared_from_this<reconnector>
    {
    public:
        enum class outcome { reconnected, gave_up, canceled };

        // An attempt calls its argument once with nullptr on success or the error it failed with.
        using attempt_function = std::function<void(std::function<void(std::exception_ptr)>)>;
        // The error is the one the last attempt failed with, or the reason the connection was lost.
        using finished_function = std::function<void(outcome, std::exception_ptr)>;

        static std::shared_ptr<reconnector> create(std::shared_ptr<reconnect_policy> policy, std::shared_ptr<scheduler> scheduler,
            const logger& logger, attempt_function attempt, finished_function finished);

        reconnector(const reconnector&) = delete;
        reconnector& operator=(const reconnector&) = delete;

        void start(std::exception_ptr reason);

        // No further attempts. Finishes with outcome::canceled right away, or once a running attempt returns.
        // Returns false if the reconnector had already finished, so it will not report the cancellation.
        bool cancel();

    private:
        reconnector(std::shared_ptr<reconnect_policy> policy, std::shared_ptr<scheduler> scheduler, const logger& logger,
            attempt_function attempt, finished_function finished);

        void schedule_next(std::exception_ptr reason);
        void wait_then_attempt(std::chrono::steady_clock::time_point due);
        void run_attempt();
        void on_attempt_done(std::exception_ptr exception);
        void finish(outcome result, std::exception_ptr exception);

        std::shared_ptr<reconnect_policy> m_policy;
        std::shared_ptr<scheduler> m_scheduler;
        logger m_logger;
        attempt_function m_attempt;
        finished_function m_finished;

        std::mutex m_lock;
        std::chrono::steady_clock::time_point m_started;
        std::size_t m_retry_count = 0;
        bool m_attempt_running = false;
        bool m_canceled = false;
        bool m_done = false;
    };
}
