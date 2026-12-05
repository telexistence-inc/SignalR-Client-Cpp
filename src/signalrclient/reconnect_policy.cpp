// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#include "stdafx.h"
#include "signalrclient/reconnect_policy.h"
#include <stdexcept>

namespace signalr
{
    fixed_delays_reconnect_policy::fixed_delays_reconnect_policy()
        : fixed_delays_reconnect_policy({ std::chrono::seconds(0), std::chrono::seconds(2), std::chrono::seconds(10), std::chrono::seconds(30) })
    { }

    fixed_delays_reconnect_policy::fixed_delays_reconnect_policy(std::vector<std::chrono::milliseconds> delays)
        : m_delays(std::move(delays))
    {
        for (const auto& delay : m_delays)
        {
            if (delay < std::chrono::milliseconds::zero())
            {
                throw std::invalid_argument("reconnect delays must not be negative");
            }
        }
    }

    bool fixed_delays_reconnect_policy::next_retry_delay(const retry_context& context, std::chrono::milliseconds& delay)
    {
        if (context.previous_retry_count >= m_delays.size())
        {
            return false;
        }

        delay = m_delays[context.previous_retry_count];
        return true;
    }

    backoff_reconnect_policy::backoff_reconnect_policy(std::chrono::milliseconds initial_delay, std::chrono::milliseconds max_delay, std::size_t max_attempts)
        : m_initial_delay(initial_delay), m_max_delay(max_delay), m_max_attempts(max_attempts)
    {
        if (initial_delay <= std::chrono::milliseconds::zero() || max_delay < initial_delay)
        {
            throw std::invalid_argument("backoff_reconnect_policy needs 0 < initial_delay <= max_delay");
        }
    }

    bool backoff_reconnect_policy::next_retry_delay(const retry_context& context, std::chrono::milliseconds& delay)
    {
        if (m_max_attempts != 0 && context.previous_retry_count >= m_max_attempts)
        {
            return false;
        }

        if (context.previous_retry_count == 0)
        {
            delay = std::chrono::milliseconds::zero();
            return true;
        }

        delay = m_initial_delay;
        for (std::size_t i = 1; i < context.previous_retry_count && delay < m_max_delay; ++i)
        {
            delay *= 2;
        }
        if (delay > m_max_delay)
        {
            delay = m_max_delay;
        }
        return true;
    }
}
