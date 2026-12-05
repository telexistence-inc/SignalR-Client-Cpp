// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#include "stdafx.h"
#include "reconnector.h"
#include <algorithm>

namespace signalr
{
    namespace
    {
        std::string describe(std::exception_ptr exception)
        {
            if (!exception)
            {
                return "no error";
            }
            try
            {
                std::rethrow_exception(exception);
            }
            catch (const std::exception& e)
            {
                return e.what();
            }
            catch (...)
            {
                return "unknown error";
            }
        }
    }

    std::shared_ptr<reconnector> reconnector::create(std::shared_ptr<reconnect_policy> policy, std::shared_ptr<scheduler> scheduler,
        const logger& logger, attempt_function attempt, finished_function finished)
    {
        return std::shared_ptr<reconnector>(new reconnector(std::move(policy), std::move(scheduler), logger, std::move(attempt), std::move(finished)));
    }

    reconnector::reconnector(std::shared_ptr<reconnect_policy> policy, std::shared_ptr<scheduler> scheduler, const logger& logger,
        attempt_function attempt, finished_function finished)
        : m_policy(std::move(policy)), m_scheduler(std::move(scheduler)), m_logger(logger),
        m_attempt(std::move(attempt)), m_finished(std::move(finished))
    { }

    void reconnector::start(std::exception_ptr reason)
    {
        {
            std::lock_guard<std::mutex> lock(m_lock);
            m_started = std::chrono::steady_clock::now();
            m_retry_count = 0;
        }
        schedule_next(reason);
    }

    bool reconnector::cancel()
    {
        bool attempt_running;
        {
            std::lock_guard<std::mutex> lock(m_lock);
            if (m_done)
            {
                return false;
            }
            m_canceled = true;
            attempt_running = m_attempt_running;
        }

        if (!attempt_running)
        {
            finish(outcome::canceled, nullptr);
        }
        return true;
    }

    void reconnector::schedule_next(std::exception_ptr reason)
    {
        retry_context context;
        {
            std::lock_guard<std::mutex> lock(m_lock);
            context.previous_retry_count = m_retry_count;
            context.elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - m_started);
            context.retry_reason = reason;
        }

        std::chrono::milliseconds delay{ 0 };
        bool retry;
        try
        {
            retry = m_policy->next_retry_delay(context, delay);
        }
        catch (const std::exception& e)
        {
            m_logger.log(trace_level::error, std::string("the reconnect policy threw, giving up: ").append(e.what()));
            retry = false;
        }

        if (!retry)
        {
            if (m_logger.is_enabled(trace_level::warning))
            {
                m_logger.log(trace_level::warning, "giving up reconnecting after " + std::to_string(context.previous_retry_count)
                    + " attempts. last error: " + describe(reason));
            }
            finish(outcome::gave_up, reason);
            return;
        }

        if (m_logger.is_enabled(trace_level::info))
        {
            m_logger.log(trace_level::info, "reconnect attempt " + std::to_string(context.previous_retry_count + 1) + " in "
                + std::to_string(delay.count()) + " ms. reason: " + describe(reason));
        }

        wait_then_attempt(std::chrono::steady_clock::now() + (delay < std::chrono::milliseconds::zero() ? std::chrono::milliseconds::zero() : delay));
    }

    void reconnector::wait_then_attempt(std::chrono::steady_clock::time_point due)
    {
        // The default scheduler runs every queued callback before it shuts down, so a long delay is waited
        // for in short steps that end soon after a cancel or after the connection is gone.
        constexpr auto max_step = std::chrono::milliseconds(1000);
        auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(due - std::chrono::steady_clock::now());
        auto step = remaining < std::chrono::milliseconds::zero() ? std::chrono::milliseconds::zero() : std::min(remaining, max_step);

        std::weak_ptr<reconnector> weak_self = shared_from_this();
        m_scheduler->schedule([weak_self, due]()
            {
                auto self = weak_self.lock();
                if (!self)
                {
                    return;
                }
                {
                    std::lock_guard<std::mutex> lock(self->m_lock);
                    if (self->m_canceled || self->m_done)
                    {
                        return;
                    }
                }
                if (std::chrono::steady_clock::now() < due)
                {
                    self->wait_then_attempt(due);
                }
                else
                {
                    self->run_attempt();
                }
            }, step);
    }

    void reconnector::run_attempt()
    {
        {
            std::lock_guard<std::mutex> lock(m_lock);
            if (m_canceled || m_done)
            {
                return;
            }
            m_attempt_running = true;
        }

        std::weak_ptr<reconnector> weak_self = shared_from_this();
        m_attempt([weak_self](std::exception_ptr exception)
            {
                if (auto self = weak_self.lock())
                {
                    self->on_attempt_done(exception);
                }
            });
    }

    void reconnector::on_attempt_done(std::exception_ptr exception)
    {
        bool canceled;
        {
            std::lock_guard<std::mutex> lock(m_lock);
            m_attempt_running = false;
            canceled = m_canceled;
            if (exception)
            {
                ++m_retry_count;
            }
        }

        if (canceled)
        {
            finish(outcome::canceled, exception);
        }
        else if (!exception)
        {
            finish(outcome::reconnected, nullptr);
        }
        else
        {
            schedule_next(exception);
        }
    }

    void reconnector::finish(outcome result, std::exception_ptr exception)
    {
        {
            std::lock_guard<std::mutex> lock(m_lock);
            if (m_done)
            {
                return;
            }
            m_done = true;
            // cancel() returned true, so its caller waits for outcome::canceled
            if (m_canceled)
            {
                result = outcome::canceled;
            }
        }

        m_finished(result, exception);
    }
}
