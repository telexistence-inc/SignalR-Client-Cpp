// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#pragma once

#include <string>

namespace signalr
{
    // Where an http(s) or ws(s) URL points to, split up the way a socket and an HTTP request need it.
    struct url_target
    {
        bool secure = false;
        // Host to resolve and to send as SNI, without the brackets of an IPv6 literal.
        std::string host;
        std::string port;
        // Value of the Host header: the host as written in the URL, plus the port if it is not the default.
        std::string host_header;
        // Path and query of the request, at least "/".
        std::string target;
    };

    // Throws signalr_exception for anything but an absolute http, https, ws or wss URL.
    url_target parse_url_target(const std::string& url);
}
