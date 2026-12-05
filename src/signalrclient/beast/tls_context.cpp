// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#include "stdafx.h"
#include "tls_context.h"
#include "signalrclient/signalr_exception.h"
#include <boost/asio/ip/address.hpp>
#include <openssl/x509v3.h>

namespace signalr
{
    std::shared_ptr<boost::asio::ssl::context> create_tls_context(const signalr_client_config& config)
    {
        namespace ssl = boost::asio::ssl;

        auto context = std::make_shared<ssl::context>(ssl::context::tls_client);
        context->set_options(ssl::context::default_workarounds | ssl::context::no_sslv2 | ssl::context::no_sslv3
            | ssl::context::no_tlsv1 | ssl::context::no_tlsv1_1);

        if (config.get_tls_verify_peer())
        {
            context->set_default_verify_paths();
            if (!config.get_tls_ca_file().empty())
            {
                boost::system::error_code ec;
                context->load_verify_file(config.get_tls_ca_file(), ec);
                if (ec)
                {
                    throw signalr_exception("could not load the TLS CA file '" + config.get_tls_ca_file() + "': " + ec.message());
                }
            }
            context->set_verify_mode(ssl::verify_peer);
        }
        else
        {
            context->set_verify_mode(ssl::verify_none);
        }

        return context;
    }

    void prepare_tls_session(SSL* session, const url_target& target, bool verify_peer)
    {
        boost::system::error_code ec;
        boost::asio::ip::make_address(target.host, ec);
        const bool is_ip_address = !ec;

        // SNI must not carry IP addresses (RFC 6066).
        if (!is_ip_address && SSL_set_tlsext_host_name(session, target.host.c_str()) != 1)
        {
            throw signalr_exception("could not set the TLS server name to '" + target.host + "'");
        }

        if (!verify_peer)
        {
            return;
        }

        const int result = is_ip_address
            ? X509_VERIFY_PARAM_set1_ip_asc(SSL_get0_param(session), target.host.c_str())
            : SSL_set1_host(session, target.host.c_str());
        if (result != 1)
        {
            throw signalr_exception("could not set the expected TLS peer name to '" + target.host + "'");
        }
    }
}
