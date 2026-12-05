// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#include "stdafx.h"
#include "url_target.h"
#include "base_uri.h"
#include "signalrclient/signalr_exception.h"
#include <algorithm>
#include <cctype>

namespace signalr
{
    url_target parse_url_target(const std::string& url)
    {
        if (!uri::validate(url))
        {
            throw signalr_exception("invalid url: " + url);
        }

        uri parsed(url);
        std::string scheme = parsed.scheme();
        std::transform(scheme.begin(), scheme.end(), scheme.begin(), [](unsigned char c) { return static_cast<char>(std::tolower(c)); });

        url_target result;
        int default_port;
        if (scheme == "http" || scheme == "ws")
        {
            result.secure = false;
            default_port = 80;
        }
        else if (scheme == "https" || scheme == "wss")
        {
            result.secure = true;
            default_port = 443;
        }
        else
        {
            throw signalr_exception("unsupported url scheme '" + parsed.scheme() + "', expected http, https, ws or wss: " + url);
        }

        const auto& host = parsed.host();
        if (host.empty())
        {
            throw signalr_exception("url has no host: " + url);
        }

        result.host = host;
        if (host.size() > 2 && host.front() == '[' && host.back() == ']')
        {
            result.host = host.substr(1, host.size() - 2);
        }

        const int port = parsed.port() > 0 ? parsed.port() : default_port;
        result.port = std::to_string(port);
        result.host_header = port == default_port ? host : host + ":" + result.port;

        result.target = parsed.path().empty() ? "/" : parsed.path();
        if (!parsed.query().empty())
        {
            result.target += "?" + parsed.query();
        }

        return result;
    }
}
