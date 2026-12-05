// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#include "stdafx.h"
#include "signalrclient/signalr_client_config.h"
#include "signalr_default_scheduler.h"
#include <stdexcept>

namespace signalr
{
    signalr_client_config::signalr_client_config()
        : m_handshake_timeout(std::chrono::seconds(15))
        , m_server_timeout(std::chrono::seconds(30))
        , m_keepalive_interval(std::chrono::seconds(15))
        , m_tls_verify_peer(true)
    {
        m_scheduler = std::make_shared<signalr_default_scheduler>();
    }

    const std::map<std::string, std::string>& signalr_client_config::get_http_headers() const noexcept
    {
        return m_http_headers;
    }

    std::map<std::string, std::string>& signalr_client_config::get_http_headers() noexcept
    {
        return m_http_headers;
    }

    void signalr_client_config::set_http_headers(const std::map<std::string, std::string>& http_headers)
    {
        m_http_headers = http_headers;
    }

    void signalr_client_config::set_scheduler(std::shared_ptr<scheduler> scheduler)
    {
        if (!scheduler)
        {
            return;
        }

        m_scheduler = std::move(scheduler);
    }

    const std::shared_ptr<scheduler>& signalr_client_config::get_scheduler() const noexcept
    {
        return m_scheduler;
    }

    void signalr_client_config::set_handshake_timeout(std::chrono::milliseconds timeout)
    {
        if (timeout <= std::chrono::seconds(0))
        {
            throw std::runtime_error("timeout must be greater than 0.");
        }

        m_handshake_timeout = timeout;
    }

    std::chrono::milliseconds signalr_client_config::get_handshake_timeout() const noexcept
    {
        return m_handshake_timeout;
    }

    void signalr_client_config::set_server_timeout(std::chrono::milliseconds timeout)
    {
        if (timeout <= std::chrono::seconds(0))
        {
            throw std::runtime_error("timeout must be greater than 0.");
        }

        m_server_timeout = timeout;
    }

    std::chrono::milliseconds signalr_client_config::get_server_timeout() const noexcept
    {
        return m_server_timeout;
    }

    void signalr_client_config::set_keepalive_interval(std::chrono::milliseconds interval)
    {
        if (interval <= std::chrono::seconds(0))
        {
            throw std::runtime_error("interval must be greater than 0.");
        }

        m_keepalive_interval = interval;
    }

    std::chrono::milliseconds signalr_client_config::get_keepalive_interval() const noexcept
    {
        return m_keepalive_interval;
    }

    void signalr_client_config::set_tls_verify_peer(bool verify_peer)
    {
        m_tls_verify_peer = verify_peer;
    }

    bool signalr_client_config::get_tls_verify_peer() const noexcept
    {
        return m_tls_verify_peer;
    }

    void signalr_client_config::set_tls_ca_file(const std::string& ca_file)
    {
        m_tls_ca_file = ca_file;
    }

    const std::string& signalr_client_config::get_tls_ca_file() const noexcept
    {
        return m_tls_ca_file;
    }
}
