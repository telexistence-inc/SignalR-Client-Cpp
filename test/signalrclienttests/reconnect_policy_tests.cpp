// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#include "stdafx.h"
#include "signalrclient/reconnect_policy.h"
#include <stdexcept>

using namespace signalr;
using namespace std::chrono;

namespace
{
    retry_context context_after(size_t failed_attempts)
    {
        return retry_context{ failed_attempts, milliseconds(0), nullptr };
    }

    std::vector<milliseconds> delays_until_give_up(reconnect_policy& policy, size_t limit)
    {
        std::vector<milliseconds> delays;
        milliseconds delay{ -1 };
        while (delays.size() < limit && policy.next_retry_delay(context_after(delays.size()), delay))
        {
            delays.push_back(delay);
        }
        return delays;
    }
}

TEST(fixed_delays_reconnect_policy, default_delays_match_the_other_signalr_clients)
{
    fixed_delays_reconnect_policy policy;
    auto expected = std::vector<milliseconds>{ seconds(0), seconds(2), seconds(10), seconds(30) };
    ASSERT_EQ(expected, delays_until_give_up(policy, 10));
}

TEST(fixed_delays_reconnect_policy, uses_the_given_delays_then_gives_up)
{
    fixed_delays_reconnect_policy policy({ milliseconds(5), milliseconds(7) });
    auto expected = std::vector<milliseconds>{ milliseconds(5), milliseconds(7) };
    ASSERT_EQ(expected, delays_until_give_up(policy, 10));
}

TEST(fixed_delays_reconnect_policy, no_delays_never_retries)
{
    fixed_delays_reconnect_policy policy(std::vector<milliseconds>{});
    ASSERT_TRUE(delays_until_give_up(policy, 10).empty());
}

TEST(fixed_delays_reconnect_policy, rejects_negative_delays)
{
    ASSERT_THROW(fixed_delays_reconnect_policy({ milliseconds(-1) }), std::invalid_argument);
}

TEST(backoff_reconnect_policy, retries_immediately_then_doubles_up_to_the_maximum)
{
    backoff_reconnect_policy policy(milliseconds(100), milliseconds(500));
    auto expected = std::vector<milliseconds>{ milliseconds(0), milliseconds(100), milliseconds(200), milliseconds(400),
        milliseconds(500), milliseconds(500) };
    ASSERT_EQ(expected, delays_until_give_up(policy, 6));
}

TEST(backoff_reconnect_policy, retries_forever_by_default)
{
    backoff_reconnect_policy policy;
    milliseconds delay{ 0 };
    ASSERT_TRUE(policy.next_retry_delay(context_after(1000000), delay));
    ASSERT_EQ(seconds(30), delay);
}

TEST(backoff_reconnect_policy, gives_up_after_max_attempts)
{
    backoff_reconnect_policy policy(milliseconds(10), milliseconds(10), 3);
    ASSERT_EQ(3u, delays_until_give_up(policy, 10).size());
}

TEST(backoff_reconnect_policy, rejects_invalid_delays)
{
    ASSERT_THROW(backoff_reconnect_policy(milliseconds(0), seconds(1)), std::invalid_argument);
    ASSERT_THROW(backoff_reconnect_policy(seconds(2), seconds(1)), std::invalid_argument);
}
