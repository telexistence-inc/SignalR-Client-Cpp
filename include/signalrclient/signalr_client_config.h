// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#pragma once

#include "_exports.h"
#include <map>
#include <string>
#include "scheduler.h"
#include <chrono>
#include <memory>

namespace signalr
{
    class signalr_client_config
    {
    public:
        SIGNALRCLIENT_API signalr_client_config();

        SIGNALRCLIENT_API const std::map<std::string, std::string>& __cdecl get_http_headers() const noexcept;
        SIGNALRCLIENT_API std::map<std::string, std::string>& __cdecl get_http_headers() noexcept;
        SIGNALRCLIENT_API void __cdecl set_http_headers(const std::map<std::string, std::string>& http_headers);
        SIGNALRCLIENT_API void __cdecl set_scheduler(std::shared_ptr<scheduler> scheduler);
        SIGNALRCLIENT_API const std::shared_ptr<scheduler>& __cdecl get_scheduler() const noexcept;
        SIGNALRCLIENT_API void set_handshake_timeout(std::chrono::milliseconds);
        SIGNALRCLIENT_API std::chrono::milliseconds get_handshake_timeout() const noexcept;
        SIGNALRCLIENT_API void set_server_timeout(std::chrono::milliseconds);
        SIGNALRCLIENT_API std::chrono::milliseconds get_server_timeout() const noexcept;
        SIGNALRCLIENT_API void set_keepalive_interval(std::chrono::milliseconds);
        SIGNALRCLIENT_API std::chrono::milliseconds get_keepalive_interval() const noexcept;
        // TLS settings of the built-in HTTP and WebSocket clients. The peer certificate is verified
        // against the system's CA store, plus the PEM file set here, unless verification is disabled.
        SIGNALRCLIENT_API void set_tls_verify_peer(bool verify_peer);
        SIGNALRCLIENT_API bool get_tls_verify_peer() const noexcept;
        SIGNALRCLIENT_API void set_tls_ca_file(const std::string& ca_file);
        SIGNALRCLIENT_API const std::string& get_tls_ca_file() const noexcept;

    private:
        std::map<std::string, std::string> m_http_headers;
        std::shared_ptr<scheduler> m_scheduler;
        std::chrono::milliseconds m_handshake_timeout;
        std::chrono::milliseconds m_server_timeout;
        std::chrono::milliseconds m_keepalive_interval;
        bool m_tls_verify_peer;
        std::string m_tls_ca_file;
    };
}
