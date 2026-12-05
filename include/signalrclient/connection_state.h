// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#pragma once

namespace signalr
{
    enum class connection_state
    {
        connecting,
        connected,
        disconnecting,
        disconnected,
        // Lost the connection and retrying, see hub_connection_builder::with_automatic_reconnect().
        reconnecting
    };
}
