// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#pragma once

#include <unordered_map>
#include "callback_manager.h"
#include "case_insensitive_comparison_utils.h"
#include "completion_event.h"
#include "signalrclient/signalr_value.h"
#include "hub_protocol.h"
#include "logger.h"
#include "cancellation_token_source.h"
#include "connection_impl.h"
#include "reconnector.h"
#include "client_stream_state.h"
#include "signalrclient/client_stream.h"
#include "server_stream_state.h"
#include "signalrclient/server_stream.h"
#include "signalrclient/reconnect_policy.h"

namespace signalr
{
    class websocket_client;

    // Note:
    // Factory methods and private constructors prevent from using this class incorrectly. Because this class
    // derives from `std::enable_shared_from_this` the instance has to be owned by a `std::shared_ptr` whenever
    // a member method calls `std::shared_from_this()` otherwise the behavior is undefined. Therefore constructors
    // are private to disallow creating instances directly and factory methods return `std::shared_ptr<connection_impl>`.
    class hub_connection_impl : public std::enable_shared_from_this<hub_connection_impl>
    {
    public:
        static std::shared_ptr<hub_connection_impl> create(const std::string& url, std::unique_ptr<hub_protocol>&& hub_protocol,
            trace_level trace_level, const std::shared_ptr<log_writer>& log_writer, std::function<std::shared_ptr<http_client>(const signalr_client_config&)> http_client_factory,
            std::function<std::shared_ptr<websocket_client>(const signalr_client_config&)> websocket_factory, bool skip_negotiation = false,
            std::shared_ptr<reconnect_policy> reconnect_policy = nullptr);

        hub_connection_impl(const hub_connection_impl&) = delete;
        hub_connection_impl& operator=(const hub_connection_impl&) = delete;

        void on(const std::string& event_name, const std::function<void(const std::vector<signalr::value>&)>& handler);

        void invoke(const std::string& method_name, const std::vector<signalr::value>& arguments, std::function<void(const signalr::value&, std::exception_ptr)> callback) noexcept;
        void send(const std::string& method_name, const std::vector<signalr::value>& arguments, std::function<void(std::exception_ptr)> callback) noexcept;
        void invoke(const std::string& method_name, const std::vector<signalr::value>& arguments, const std::vector<std::shared_ptr<client_stream>>& streams,
            std::function<void(const signalr::value&, std::exception_ptr)> callback) noexcept;
        void send(const std::string& method_name, const std::vector<signalr::value>& arguments, const std::vector<std::shared_ptr<client_stream>>& streams,
            std::function<void(std::exception_ptr)> callback) noexcept;
        void send(const std::string& method_name, const std::vector<signalr::value>& arguments, const std::vector<std::shared_ptr<client_stream>>& streams,
            on_connection_lost when_lost, std::function<void(std::exception_ptr)> callback) noexcept;
        std::shared_ptr<server_stream> stream(const std::string& method_name, const std::vector<signalr::value>& arguments,
            const std::vector<std::shared_ptr<client_stream>>& streams, std::function<void(const signalr::value&)> on_item,
            std::function<void(std::exception_ptr)> on_complete) noexcept;

        void start(std::function<void(std::exception_ptr)> callback) noexcept;
        void stop(std::function<void(std::exception_ptr)> callback, bool is_dtor = false) noexcept;

        connection_state get_connection_state() const noexcept;
        std::string get_connection_id() const;

        void set_client_config(const signalr_client_config& config);
        void set_disconnected(const std::function<void(std::exception_ptr)>& disconnected);
        void set_reconnecting(const std::function<void(std::exception_ptr)>& reconnecting);
        void set_reconnected(const std::function<void(const std::string&)>& reconnected);

    private:
        hub_connection_impl(const std::string& url, std::unique_ptr<hub_protocol>&& hub_protocol, trace_level trace_level,
            const std::shared_ptr<log_writer>& log_writer, std::function<std::shared_ptr<http_client>(const signalr_client_config&)> http_client_factory,
            std::function<std::shared_ptr<websocket_client>(const signalr_client_config&)> websocket_factory,
            bool skip_negotiation, std::shared_ptr<reconnect_policy> reconnect_policy);

        std::shared_ptr<connection_impl> m_connection;
        logger m_logger;
        callback_manager m_callback_manager;
        std::unordered_map<std::string, std::function<void(const std::vector<signalr::value>&)>, case_insensitive_hash, case_insensitive_equals> m_subscriptions;
        std::atomic<bool> m_handshakeReceived;
        std::shared_ptr<completion_event> m_handshakeTask;
        std::function<void(std::exception_ptr)> m_disconnected;
        std::shared_ptr<cancellation_token_source> m_disconnect_cts;
        signalr_client_config m_signalr_client_config;
        std::unique_ptr<hub_protocol> m_protocol;
        std::string m_cached_ping;

        // Counts start attempts; a stream only sends on the connection its invocation went out on.
        std::atomic<uint64_t> m_connection_generation;
        std::atomic<uint64_t> m_next_stream_id;

        // Server-to-client streams of the current connection by invocation id; their completion is in m_callback_manager.
        std::mutex m_server_streams_lock;
        std::unordered_map<std::string, std::shared_ptr<server_stream_state>> m_server_streams;

        // A send() with on_connection_lost::restart_after_reconnect, sent again after each reconnect.
        struct restartable_invocation
        {
            std::string method_name;
            std::vector<signalr::value> arguments;
            std::vector<std::shared_ptr<client_stream_state>> streams;
            // The connection it was last sent on.
            uint64_t connection_generation;
        };
        std::mutex m_restartable_lock;
        std::vector<std::shared_ptr<restartable_invocation>> m_restartable_invocations;

        std::atomic<int64_t> m_nextActivationServerTimeout;
        std::atomic<int64_t> m_nextActivationSendPing;

        std::mutex m_stop_callback_lock;
        std::vector<std::function<void(std::exception_ptr)>> m_stop_callbacks;

        std::shared_ptr<reconnect_policy> m_reconnect_policy;
        std::function<void(std::exception_ptr)> m_reconnecting;
        std::function<void(const std::string&)> m_reconnected;
        // Cleared once the server sends a close message without allowReconnect.
        std::atomic<bool> m_close_allows_reconnect;

        // Guards the fields below, which decide what a lost connection turns into.
        mutable std::mutex m_reconnect_lock;
        std::shared_ptr<reconnector> m_reconnector;
        bool m_stop_requested;
        // A canceled or failed reconnect is reporting disconnected once the last attempt's connection is gone.
        bool m_finishing_reconnect;
        // Connections that started but whose disconnect has not been handled yet.
        int m_open_connections;
        // The connection of a successful attempt was lost again before the reconnect had finished.
        bool m_lost_during_reconnect;
        std::exception_ptr m_lost_during_reconnect_reason;

        void initialize();

        void start_internal(std::function<void(std::exception_ptr)> callback) noexcept;
        // connection_closed is false when re-handling a loss that was already counted.
        void handle_disconnected(std::exception_ptr exception, bool connection_closed = true);
        void on_reconnect_finished(reconnector::outcome outcome, std::exception_ptr exception);
        void finish_reconnect(std::exception_ptr reason);
        void complete_stop_callbacks(std::exception_ptr exception);
        void invoke_user_callback(const char* name, const std::function<void()>& callback) const;

        void process_message(std::string&& message);

        // invocation_type is message_type::invocation or message_type::stream_invocation. Both return the connection
        // generation the invocation went out on, or 0 if it was not sent.
        uint64_t invoke_hub_method(message_type invocation_type, const std::string& method_name, const std::vector<signalr::value>& arguments,
            const std::vector<std::shared_ptr<client_stream_state>>& streams, const std::string& callback_id,
            std::function<void()> set_completion, std::function<void(const std::exception_ptr)> set_exception) noexcept;
        // Sends an invocation whose streams are bound, and attaches them; leaves the streams alone if sending fails.
        uint64_t send_invocation(message_type invocation_type, const std::string& method_name, const std::vector<signalr::value>& arguments,
            const std::vector<std::shared_ptr<client_stream_state>>& streams, const std::vector<std::string>& stream_ids, const std::string& callback_id,
            std::function<void()> set_completion, std::function<void(const std::exception_ptr)> set_exception) noexcept;
        void restart_invocations();
        // The connection stopped for good: the streams of restartable invocations end.
        void end_restartable_invocations();
        static bool has_ended(const restartable_invocation& invocation);
        bool bind_streams(const std::vector<std::shared_ptr<client_stream_state>>& streams, std::vector<std::string>& stream_ids);
        void send_stream_message(uint64_t connection_generation, const hub_message& message, std::function<void(std::exception_ptr)> callback);
        static std::vector<std::shared_ptr<client_stream_state>> states_of(const std::vector<std::shared_ptr<client_stream>>& streams);
        static void fail_streams(const std::vector<std::shared_ptr<client_stream_state>>& streams, std::exception_ptr error);
        // The invocation the streams belong to completed; error is nullptr if it succeeded.
        static void end_streams(const std::vector<std::shared_ptr<client_stream_state>>& streams, std::exception_ptr error);
        bool invoke_callback(completion_message* completion);

        std::shared_ptr<server_stream_state> find_server_stream(const std::string& invocation_id);
        bool remove_server_stream(const std::string& invocation_id);
        void cancel_server_stream(const std::string& invocation_id, const std::vector<std::shared_ptr<client_stream_state>>& streams);

        void reset_send_ping();
        void reset_server_timeout();

        void start_keepalive();
    };
}
