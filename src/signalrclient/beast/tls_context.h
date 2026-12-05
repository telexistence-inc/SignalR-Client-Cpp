// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#pragma once

#include "signalrclient/signalr_client_config.h"
#include "url_target.h"
#include <boost/asio/ssl/context.hpp>
#include <memory>
#include <openssl/ssl.h>

namespace signalr
{
    // A TLS client context with the config's verification settings: the system CA store plus the config's CA file.
    std::shared_ptr<boost::asio::ssl::context> create_tls_context(const signalr_client_config& config);

    // Sets SNI and the expected peer name (host name or IP address) on a session before its handshake.
    void prepare_tls_session(SSL* session, const url_target& target, bool verify_peer);
}
