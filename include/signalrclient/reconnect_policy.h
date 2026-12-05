// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#pragma once

#include "_exports.h"
#include <chrono>
#include <cstddef>
#include <exception>
#include <vector>

namespace signalr
{
    struct retry_context
    {
        // Failed reconnect attempts since the connection was lost; 0 before the first attempt.
        std::size_t previous_retry_count;
        // Time since the connection was lost.
        std::chrono::milliseconds elapsed;
        // Why the connection was lost, or why the previous attempt failed.
        std::exception_ptr retry_reason;
    };

    // Decides whether and when a hub_connection retries after losing its connection.
    class reconnect_policy
    {
    public:
        virtual ~reconnect_policy() = default;

        // Returns false to give up, which ends in the disconnected callback. Otherwise sets the delay
        // before the next attempt. Called from the connection's scheduler threads; must not block.
        virtual bool next_retry_delay(const retry_context& context, std::chrono::milliseconds& delay) = 0;
    };

    // Retries once per delay, then gives up. The default delays (0, 2, 10 and 30 seconds) match the
    // .NET and JavaScript clients' withAutomaticReconnect().
    class fixed_delays_reconnect_policy : public reconnect_policy
    {
    public:
        SIGNALRCLIENT_API fixed_delays_reconnect_policy();
        SIGNALRCLIENT_API explicit fixed_delays_reconnect_policy(std::vector<std::chrono::milliseconds> delays);

        SIGNALRCLIENT_API bool next_retry_delay(const retry_context& context, std::chrono::milliseconds& delay) override;

    private:
        std::vector<std::chrono::milliseconds> m_delays;
    };

    // Retries right away, then after initial_delay, doubling the delay up to max_delay. Retries forever
    // unless max_attempts is non-zero, which suits clients that must stay connected, like the
    // Python clients' (signalrcore, pysignalr) defaults.
    class backoff_reconnect_policy : public reconnect_policy
    {
    public:
        SIGNALRCLIENT_API explicit backoff_reconnect_policy(
            std::chrono::milliseconds initial_delay = std::chrono::seconds(1),
            std::chrono::milliseconds max_delay = std::chrono::seconds(30),
            std::size_t max_attempts = 0);

        SIGNALRCLIENT_API bool next_retry_delay(const retry_context& context, std::chrono::milliseconds& delay) override;

    private:
        std::chrono::milliseconds m_initial_delay;
        std::chrono::milliseconds m_max_delay;
        std::size_t m_max_attempts;
    };
}
