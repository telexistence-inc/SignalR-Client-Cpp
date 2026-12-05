// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#pragma once

#include "signalrclient/signalr_client_config.h"
#include "signalrclient/websocket_client.h"
#include <memory>

namespace signalr
{
    // The default websocket_client: RFC 6455 over Boost.Beast, with TLS through OpenSSL. Sends the config's HTTP
    // headers with the upgrade request and runs all callbacks on the config's scheduler.
    std::shared_ptr<websocket_client> create_beast_websocket_client(const signalr_client_config& config);
}
