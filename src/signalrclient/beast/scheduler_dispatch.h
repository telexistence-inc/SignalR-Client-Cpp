// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#pragma once

#include "signalrclient/scheduler.h"
#include <functional>
#include <memory>

namespace signalr
{
    // Runs a completion callback on the connection's scheduler. The callers of the HTTP and WebSocket clients
    // block inside some callbacks (e.g. waiting for the handshake response), which must not stall the I/O thread.
    inline void dispatch_to_scheduler(const std::shared_ptr<scheduler>& scheduler, std::function<void()> callback)
    {
        if (scheduler)
        {
            scheduler->schedule(callback);
        }
        else
        {
            callback();
        }
    }
}
