// Copyright (c) Telexistence Inc.
// Licensed under the MIT license. See LICENSE.txt in the project root for more information.

#pragma once

#include "signalrclient/http_client.h"
#include "signalrclient/signalr_client_config.h"
#include <memory>

namespace signalr
{
    // The default http_client: HTTP/1.1 over Boost.Beast, with TLS through OpenSSL.
    std::shared_ptr<http_client> create_beast_http_client(const signalr_client_config& config);
}
