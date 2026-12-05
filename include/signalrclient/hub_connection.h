// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#pragma once

#include "_exports.h"
#include <memory>
#include <functional>
#include "connection_state.h"
#include "trace_level.h"
#include "log_writer.h"
#include "signalr_client_config.h"
#include "signalr_value.h"
#include "reconnect_policy.h"
#include "client_stream.h"
#include "server_stream.h"

namespace signalr
{
    class http_client;
    class websocket_client;
    class hub_connection_impl;
    class hub_connection_builder;
    class hub_protocol;

    class hub_connection
    {
    public:
        typedef std::function<void __cdecl (const std::vector<signalr::value>&)> method_invoked_handler;

        SIGNALRCLIENT_API ~hub_connection();

        hub_connection(const hub_connection&) = delete;

        hub_connection& operator=(const hub_connection&) = delete;

        SIGNALRCLIENT_API hub_connection(hub_connection&&) noexcept;

        SIGNALRCLIENT_API hub_connection& operator=(hub_connection&&) noexcept;

        SIGNALRCLIENT_API void __cdecl start(std::function<void(std::exception_ptr)> callback) noexcept;
        SIGNALRCLIENT_API void __cdecl stop(std::function<void(std::exception_ptr)> callback) noexcept;

        SIGNALRCLIENT_API connection_state __cdecl get_connection_state() const;
        SIGNALRCLIENT_API std::string __cdecl get_connection_id() const;

        SIGNALRCLIENT_API void __cdecl set_disconnected(const std::function<void __cdecl(std::exception_ptr)>& disconnected_callback);

        // With automatic reconnect: called with the error when the connection is lost and retrying starts.
        SIGNALRCLIENT_API void __cdecl set_reconnecting(const std::function<void __cdecl(std::exception_ptr)>& reconnecting_callback);
        // With automatic reconnect: called with the new connection id once a retry succeeded.
        SIGNALRCLIENT_API void __cdecl set_reconnected(const std::function<void __cdecl(const std::string&)>& reconnected_callback);

        SIGNALRCLIENT_API void __cdecl set_client_config(const signalr_client_config& config);

        SIGNALRCLIENT_API void __cdecl on(const std::string& event_name, const method_invoked_handler& handler);

        SIGNALRCLIENT_API void invoke(const std::string& method_name, const std::vector<signalr::value>& arguments = std::vector<signalr::value>(), std::function<void(const signalr::value&, std::exception_ptr)> callback = [](const signalr::value&, std::exception_ptr) {}) noexcept;

        SIGNALRCLIENT_API void send(const std::string& method_name, const std::vector<signalr::value>& arguments = std::vector<signalr::value>(), std::function<void(std::exception_ptr)> callback = [](std::exception_ptr) {}) noexcept;

        // Client-to-server streaming: each stream fills one IAsyncEnumerable<T> or ChannelReader<T> parameter of
        // the hub method, after the regular arguments. See client_stream.
        SIGNALRCLIENT_API void invoke(const std::string& method_name, const std::vector<signalr::value>& arguments,
            const std::vector<std::shared_ptr<client_stream>>& streams,
            std::function<void(const signalr::value&, std::exception_ptr)> callback = [](const signalr::value&, std::exception_ptr) {}) noexcept;

        SIGNALRCLIENT_API void send(const std::string& method_name, const std::vector<signalr::value>& arguments,
            const std::vector<std::shared_ptr<client_stream>>& streams,
            std::function<void(std::exception_ptr)> callback = [](std::exception_ptr) {}) noexcept;

        // The same, choosing what a lost connection does to the streams; see on_connection_lost. The callback
        // reports the first send only.
        SIGNALRCLIENT_API void send(const std::string& method_name, const std::vector<signalr::value>& arguments,
            const std::vector<std::shared_ptr<client_stream>>& streams, on_connection_lost when_lost,
            std::function<void(std::exception_ptr)> callback = [](std::exception_ptr) {}) noexcept;

        // Server-to-client streaming from a hub method that returns IAsyncEnumerable<T> or ChannelReader<T>. on_item
        // runs for each item, in order; on_complete runs once, with nullptr when the hub method finished, or with the
        // reason the stream ended otherwise (a hub error, cancel(), a lost connection). See server_stream.
        SIGNALRCLIENT_API std::shared_ptr<server_stream> stream(const std::string& method_name, const std::vector<signalr::value>& arguments,
            std::function<void(const signalr::value&)> on_item,
            std::function<void(std::exception_ptr)> on_complete = [](std::exception_ptr) {}) noexcept;

        // The same, for a hub method that also takes client streams, after the regular arguments.
        SIGNALRCLIENT_API std::shared_ptr<server_stream> stream(const std::string& method_name, const std::vector<signalr::value>& arguments,
            const std::vector<std::shared_ptr<client_stream>>& streams, std::function<void(const signalr::value&)> on_item,
            std::function<void(std::exception_ptr)> on_complete = [](std::exception_ptr) {}) noexcept;

    private:
        friend class hub_connection_builder;

        explicit hub_connection(const std::string& url, std::unique_ptr<hub_protocol>&& hub_protocol,
            trace_level trace_level = trace_level::info, std::shared_ptr<log_writer> log_writer = nullptr,
            std::function<std::shared_ptr<http_client>(const signalr_client_config&)> http_client_factory = nullptr,
            std::function<std::shared_ptr<websocket_client>(const signalr_client_config&)> websocket_factory = nullptr,
            bool skip_negotiation = false, std::shared_ptr<reconnect_policy> reconnect_policy = nullptr);

        std::shared_ptr<hub_connection_impl> m_pImpl;
    };
}
