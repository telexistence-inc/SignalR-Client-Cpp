// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#include "stdafx.h"
#include "hub_connection_impl.h"
#include "signalrclient/hub_exception.h"
#include "trace_log_writer.h"
#include "signalrclient/signalr_exception.h"
#include "json_hub_protocol.h"
#include "message_type.h"
#include "handshake_protocol.h"
#include "signalrclient/websocket_client.h"
#include "signalr_default_scheduler.h"

namespace signalr
{
    // unnamed namespace makes it invisble outside this translation unit
    namespace
    {
        static std::function<void(const char*, const signalr::value&)> create_hub_invocation_callback(const logger& logger,
            const std::function<void(const signalr::value&)>& set_result,
            const std::function<void(const std::exception_ptr e)>& set_exception);

        // Logs what a user callback throws instead of letting it end the connection.
        void run_user_callback(const logger& logger, const char* name, const std::function<void()>& callback)
        {
            try
            {
                callback();
            }
            catch (const std::exception& e)
            {
                if (logger.is_enabled(trace_level::error))
                {
                    logger.log(trace_level::error, std::string(name).append(" callback threw an exception: ").append(e.what()));
                }
            }
            catch (...)
            {
                if (logger.is_enabled(trace_level::error))
                {
                    logger.log(trace_level::error, std::string(name).append(" callback threw an unknown exception"));
                }
            }
        }
    }

    std::shared_ptr<hub_connection_impl> hub_connection_impl::create(const std::string& url, std::unique_ptr<hub_protocol>&& hub_protocol,
        trace_level trace_level, const std::shared_ptr<log_writer>& log_writer, std::function<std::shared_ptr<http_client>(const signalr_client_config&)> http_client_factory,
        std::function<std::shared_ptr<websocket_client>(const signalr_client_config&)> websocket_factory, const bool skip_negotiation,
        std::shared_ptr<reconnect_policy> reconnect_policy)
    {
        auto connection = std::shared_ptr<hub_connection_impl>(new hub_connection_impl(url, std::move(hub_protocol),
            trace_level, log_writer, http_client_factory, websocket_factory, skip_negotiation, std::move(reconnect_policy)));

        connection->initialize();

        return connection;
    }

    hub_connection_impl::hub_connection_impl(const std::string& url, std::unique_ptr<hub_protocol>&& hub_protocol, trace_level trace_level,
        const std::shared_ptr<log_writer>& log_writer, std::function<std::shared_ptr<http_client>(const signalr_client_config&)> http_client_factory,
        std::function<std::shared_ptr<websocket_client>(const signalr_client_config&)> websocket_factory, const bool skip_negotiation,
        std::shared_ptr<reconnect_policy> reconnect_policy)
        : m_connection(connection_impl::create(url, trace_level, log_writer, http_client_factory, websocket_factory, skip_negotiation))
            , m_logger(log_writer, trace_level),
        m_callback_manager("connection went out of scope before invocation result was received"),
        m_handshakeReceived(false), m_disconnected([](std::exception_ptr) noexcept {}), m_protocol(std::move(hub_protocol)),
        m_connection_generation(0), m_next_stream_id(0),
        m_reconnect_policy(std::move(reconnect_policy)), m_reconnecting([](std::exception_ptr) noexcept {}),
        m_reconnected([](const std::string&) noexcept {}), m_close_allows_reconnect(true), m_stop_requested(false),
        m_finishing_reconnect(false), m_open_connections(0), m_lost_during_reconnect(false)
    {
        hub_message ping_msg(signalr::message_type::ping);
        m_cached_ping = m_protocol->write_message(&ping_msg);
    }

    void hub_connection_impl::initialize()
    {
        // weak_ptr prevents a circular dependency leading to memory leak and other problems
        std::weak_ptr<hub_connection_impl> weak_hub_connection = shared_from_this();

        m_connection->set_message_received([weak_hub_connection](std::string&& message)
        {
            auto connection = weak_hub_connection.lock();
            if (connection)
            {
                connection->process_message(std::move(message));
            }
        });

        m_connection->set_disconnected([weak_hub_connection](std::exception_ptr exception)
        {
            auto connection = weak_hub_connection.lock();
            if (connection)
            {
                // start may be waiting on the handshake response so we complete it here, this no-ops if already set
                connection->m_handshakeTask->set(std::make_exception_ptr(signalr_exception("connection closed while handshake was in progress.")));
                try
                {
                    connection->m_disconnect_cts->cancel();
                }
                catch (const std::exception& ex)
                {
                    if (connection->m_logger.is_enabled(trace_level::warning))
                    {
                        connection->m_logger.log(trace_level::warning, std::string("disconnect event threw an exception during connection closure: ")
                            .append(ex.what()));
                    }
                }

                connection->m_callback_manager.clear("connection was stopped before invocation result was received");
                {
                    // clearing the callbacks has ended these streams
                    std::lock_guard<std::mutex> lock(connection->m_server_streams_lock);
                    connection->m_server_streams.clear();
                }

                connection->handle_disconnected(exception);
            }
        });
    }

    void hub_connection_impl::on(const std::string& event_name, const std::function<void(const std::vector<signalr::value>&)>& handler)
    {
        if (event_name.length() == 0)
        {
            throw std::invalid_argument("event_name cannot be empty");
        }

        auto weak_connection = std::weak_ptr<hub_connection_impl>(shared_from_this());
        auto connection = weak_connection.lock();
        if (connection && connection->get_connection_state() != connection_state::disconnected)
        {
            throw signalr_exception("can't register a handler if the connection is not in a disconnected state");
        }

        if (m_subscriptions.find(event_name) != m_subscriptions.end())
        {
            throw signalr_exception(
                "an action for this event has already been registered. event name: " + event_name);
        }

        m_subscriptions.insert({event_name, handler});
    }

    void hub_connection_impl::start(std::function<void(std::exception_ptr)> callback) noexcept
    {
        {
            std::unique_lock<std::mutex> lock(m_reconnect_lock);
            if (m_reconnector || m_finishing_reconnect)
            {
                lock.unlock();
                callback(std::make_exception_ptr(signalr_exception(
                    "the connection can only be started if it is in the disconnected state")));
                return;
            }
            m_stop_requested = false;
        }

        start_internal(std::move(callback));
    }

    void hub_connection_impl::start_internal(std::function<void(std::exception_ptr)> user_callback) noexcept
    {
        // The handshake can fail on several paths (send error, timeout, disconnect); only the first one reports.
        auto called = std::make_shared<std::atomic<bool>>(false);
        std::function<void(std::exception_ptr)> callback = [called, user_callback](std::exception_ptr exception)
        {
            if (!called->exchange(true))
            {
                user_callback(exception);
            }
        };

        if (m_connection->get_connection_state() != connection_state::disconnected)
        {
            callback(std::make_exception_ptr(signalr_exception(
                "the connection can only be started if it is in the disconnected state")));
            return;
        }

        m_connection->set_client_config(m_signalr_client_config);
        m_handshakeTask = std::make_shared<completion_event>();
        m_disconnect_cts = std::make_shared<cancellation_token_source>();
        ++m_connection_generation;
        m_handshakeReceived = false;
        m_close_allows_reconnect = true;
        std::weak_ptr<hub_connection_impl> weak_connection = shared_from_this();
        m_connection->start([weak_connection, callback](std::exception_ptr start_exception)
            {
                auto connection = weak_connection.lock();
                if (!connection)
                {
                    // The connection has been destructed
                    callback(std::make_exception_ptr(signalr_exception("the hub connection has been deconstructed")));
                    return;
                }

                if (start_exception)
                {
                    assert(connection->m_connection->get_connection_state() == connection_state::disconnected);
                    // connection didn't start, don't call stop
                    callback(start_exception);
                    return;
                }

                {
                    std::lock_guard<std::mutex> lock(connection->m_reconnect_lock);
                    ++connection->m_open_connections;
                }

                std::shared_ptr<std::mutex> handshake_request_lock = std::make_shared<std::mutex>();
                std::shared_ptr<bool> handshake_request_done = std::make_shared<bool>();

                auto handle_handshake = [weak_connection, handshake_request_done, handshake_request_lock, callback](std::exception_ptr exception, bool fromSend)
                {
                    assert(fromSend ? *handshake_request_done : true);

                    {
                        std::lock_guard<std::mutex> lock(*handshake_request_lock);
                        // connection.send will be waiting on the handshake task which has been set by the caller already
                        if (!fromSend && *handshake_request_done == true)
                        {
                            return;
                        }
                        *handshake_request_done = true;
                    }

                    auto connection = weak_connection.lock();
                    if (!connection)
                    {
                        // The connection has been destructed
                        callback(std::make_exception_ptr(signalr_exception("the hub connection has been deconstructed")));
                        return;
                    }

                    try
                    {
                        if (exception == nullptr)
                        {
                            connection->m_handshakeTask->get();
                            callback(nullptr);
                        }
                    }
                    catch (...)
                    {
                        exception = std::current_exception();
                    }

                    if (exception != nullptr)
                    {
                        connection->m_connection->stop([callback, exception](std::exception_ptr)
                            {
                                callback(exception);
                            }, exception);
                    }
                    else
                    {
                        connection->start_keepalive();
                    }
                };

                auto handshake_request = handshake::write_handshake(connection->m_protocol);
                auto handshake_task = connection->m_handshakeTask;
                auto handshake_timeout = connection->m_signalr_client_config.get_handshake_timeout();

                connection->m_disconnect_cts->register_callback([handle_handshake, handshake_request_lock, handshake_request_done]()
                    {
                        {
                            std::lock_guard<std::mutex> lock(*handshake_request_lock);
                            // no op after connection.send returned, m_handshakeTask should be set before m_disconnect_cts is canceled
                            if (*handshake_request_done == true)
                            {
                                return;
                            }
                        }

                        // if the request isn't completed then no one is waiting on the handshake task
                        // so we need to run the callback here instead of relying on connection.send completing
                        // handshake_request_done is set in handle_handshake, don't set it here
                        handle_handshake(nullptr, false);
                    });

                timer(connection->m_signalr_client_config.get_scheduler(),
                    [handle_handshake, handshake_task, handshake_timeout, handshake_request_lock](std::chrono::milliseconds duration)
                    {
                        {
                            std::lock_guard<std::mutex> lock(*handshake_request_lock);

                            // if the task is set then connection.send is either already waiting on the handshake or has completed,
                            // or stop has been called and will be handling the callback
                            if (handshake_task->is_set())
                            {
                                return true;
                            }

                            if (duration < handshake_timeout)
                            {
                                return false;
                            }
                        }

                        auto exception = std::make_exception_ptr(signalr_exception("timed out waiting for the server to respond to the handshake message."));
                        // unblocks connection.send if it's waiting on the task
                        handshake_task->set(exception);

                        handle_handshake(exception, false);
                        return true;
                    });

                connection->m_connection->send(handshake_request, connection->m_protocol->transfer_format(),
                    [handle_handshake, handshake_request_done, handshake_request_lock](std::exception_ptr exception)
                {
                    {
                        std::lock_guard<std::mutex> lock(*handshake_request_lock);
                        if (*handshake_request_done == true)
                        {
                            // callback ran from timer or cancellation token, nothing to do here
                            return;
                        }

                        // indicates that the handshake timer doesn't need to call the callback, it just needs to set the timeout exception
                        // handle_handshake will be waiting on the handshake completion (error or success) to call the callback
                        *handshake_request_done = true;
                    }

                    handle_handshake(exception, true);
                });
            });
    }

    void hub_connection_impl::stop(std::function<void(std::exception_ptr)> callback, bool is_dtor) noexcept
    {
        std::shared_ptr<reconnector> reconnector;
        bool finishing_reconnect;
        {
            std::lock_guard<std::mutex> lock(m_reconnect_lock);
            m_stop_requested = true;
            reconnector = m_reconnector;
            finishing_reconnect = m_finishing_reconnect;
        }

        if (!reconnector && !finishing_reconnect && m_connection->get_connection_state() == connection_state::disconnected)
        {
            // don't log if already disconnected and stop called from dtor, it's just noise
            if (!is_dtor)
            {
                m_logger.log(trace_level::debug, "stop ignored because the connection is already disconnected.");
            }
            callback(nullptr);
            return;
        }

        {
            std::lock_guard<std::mutex> lock(m_stop_callback_lock);
            m_stop_callbacks.push_back(callback);

            if (m_stop_callbacks.size() > 1)
            {
                m_logger.log(trace_level::info, "Stop is already in progress, waiting for it to finish.");
                // we already registered the callback
                // so we can just return now as the in-progress stop will trigger the callback when it completes
                return;
            }
        }

        if (finishing_reconnect || (reconnector && reconnector->cancel()))
        {
            m_logger.log(trace_level::info, "stopping while reconnecting.");
            // aborts a running attempt; finish_reconnect() completes the stop callbacks
            m_connection->stop([](std::exception_ptr) {}, nullptr);
            return;
        }

        std::weak_ptr<hub_connection_impl> weak_connection = shared_from_this();
        m_connection->stop([weak_connection](std::exception_ptr exception)
            {
                auto connection = weak_connection.lock();
                if (connection)
                {
                    connection->complete_stop_callbacks(exception);
                }
            }, nullptr);
    }

    void hub_connection_impl::complete_stop_callbacks(std::exception_ptr exception)
    {
        std::vector<std::function<void(std::exception_ptr)>> callbacks;

        {
            std::lock_guard<std::mutex> lock(m_stop_callback_lock);
            // copy the callbacks out and clear the list inside the lock
            // then run the callbacks outside of the lock
            callbacks.swap(m_stop_callbacks);
        }

        for (auto& callback : callbacks)
        {
            callback(exception);
        }
    }

    void hub_connection_impl::handle_disconnected(std::exception_ptr exception, bool connection_closed)
    {
        std::shared_ptr<reconnector> reconnector;
        {
            std::lock_guard<std::mutex> lock(m_reconnect_lock);
            if (connection_closed)
            {
                --m_open_connections;
            }

            if (m_reconnector)
            {
                // A failed attempt, which the reconnector learns about through the attempt's callback. If the attempt
                // had connected, the connection dropped before on_reconnect_finished() ran; it handles the loss.
                if (m_handshakeReceived)
                {
                    m_lost_during_reconnect = true;
                    m_lost_during_reconnect_reason = exception;
                }
                return;
            }

            if (m_finishing_reconnect)
            {
                return;
            }

            if (exception && m_reconnect_policy && !m_stop_requested && m_handshakeReceived && m_close_allows_reconnect)
            {
                std::weak_ptr<hub_connection_impl> weak_connection = shared_from_this();
                m_reconnector = reconnector::create(m_reconnect_policy, m_signalr_client_config.get_scheduler(), m_logger,
                    [weak_connection](std::function<void(std::exception_ptr)> done)
                    {
                        auto connection = weak_connection.lock();
                        if (!connection)
                        {
                            done(std::make_exception_ptr(signalr_exception("the hub connection has been deconstructed")));
                            return;
                        }
                        bool stop_requested;
                        {
                            std::lock_guard<std::mutex> lock(connection->m_reconnect_lock);
                            stop_requested = connection->m_stop_requested;
                        }
                        if (stop_requested)
                        {
                            done(std::make_exception_ptr(canceled_exception()));
                            return;
                        }
                        connection->start_internal(std::move(done));
                    },
                    [weak_connection](reconnector::outcome outcome, std::exception_ptr exception)
                    {
                        auto connection = weak_connection.lock();
                        if (connection)
                        {
                            connection->on_reconnect_finished(outcome, exception);
                        }
                    });
                reconnector = m_reconnector;
            }
        }

        if (!reconnector)
        {
            end_restartable_invocations();
            invoke_user_callback("disconnected", [&]() { m_disconnected(exception); });
            return;
        }

        m_logger.log(trace_level::warning, "connection lost, reconnecting.");
        invoke_user_callback("reconnecting", [&]() { m_reconnecting(exception); });
        reconnector->start(exception);
    }

    void hub_connection_impl::on_reconnect_finished(reconnector::outcome outcome, std::exception_ptr exception)
    {
        bool lost_again;
        std::exception_ptr lost_again_reason;
        {
            std::lock_guard<std::mutex> lock(m_reconnect_lock);
            m_reconnector.reset();
            lost_again = m_lost_during_reconnect;
            lost_again_reason = m_lost_during_reconnect_reason;
            m_lost_during_reconnect = false;
            m_lost_during_reconnect_reason = nullptr;
            if (outcome != reconnector::outcome::reconnected)
            {
                m_finishing_reconnect = true;
            }
        }

        switch (outcome)
        {
        case reconnector::outcome::reconnected:
        {
            auto connection_id = m_connection->get_connection_id();
            if (m_logger.is_enabled(trace_level::info))
            {
                m_logger.log(trace_level::info, "reconnected. connection id: " + connection_id);
            }
            restart_invocations();
            invoke_user_callback("reconnected", [&]() { m_reconnected(connection_id); });
            if (lost_again)
            {
                handle_disconnected(lost_again_reason, /* connection_closed */ false);
            }
            break;
        }
        case reconnector::outcome::gave_up:
        case reconnector::outcome::canceled:
        {
            // A canceled attempt can report back while connection_impl holds its stop lock, so stopping
            // the connection from here could deadlock.
            auto reason = outcome == reconnector::outcome::gave_up ? exception : nullptr;
            std::weak_ptr<hub_connection_impl> weak_connection = shared_from_this();
            m_signalr_client_config.get_scheduler()->schedule([weak_connection, reason]()
                {
                    auto connection = weak_connection.lock();
                    if (connection)
                    {
                        connection->finish_reconnect(reason);
                    }
                });
            break;
        }
        }
    }

    void hub_connection_impl::finish_reconnect(std::exception_ptr reason)
    {
        std::weak_ptr<hub_connection_impl> weak_connection = shared_from_this();
        m_connection->stop([weak_connection, reason](std::exception_ptr)
            {
                auto connection = weak_connection.lock();
                if (!connection)
                {
                    return;
                }

                bool done;
                {
                    std::lock_guard<std::mutex> lock(connection->m_reconnect_lock);
                    // the last attempt's disconnect must have been handled (and swallowed) first,
                    // otherwise it would report disconnected a second time
                    done = connection->m_open_connections <= 0
                        && connection->m_connection->get_connection_state() == connection_state::disconnected;
                    if (done)
                    {
                        connection->m_finishing_reconnect = false;
                    }
                }

                if (!done)
                {
                    connection->m_signalr_client_config.get_scheduler()->schedule([weak_connection, reason]()
                        {
                            auto connection = weak_connection.lock();
                            if (connection)
                            {
                                connection->finish_reconnect(reason);
                            }
                        }, std::chrono::milliseconds(10));
                    return;
                }

                connection->end_restartable_invocations();
                connection->invoke_user_callback("disconnected", [&]() { connection->m_disconnected(reason); });
                connection->complete_stop_callbacks(nullptr);
            }, nullptr);
    }

    void hub_connection_impl::invoke_user_callback(const char* name, const std::function<void()>& callback) const
    {
        run_user_callback(m_logger, name, callback);
    }

    void hub_connection_impl::process_message(std::string&& response)
    {
        try
        {
            if (!m_handshakeReceived)
            {
                signalr::value handshake;
                std::tie(response, handshake) = handshake::parse_handshake(response);

                auto& obj = handshake.as_map();
                auto found = obj.find("error");
                if (found != obj.end())
                {
                    auto& error = found->second.as_string();
                    if (m_logger.is_enabled(trace_level::error))
                    {
                        m_logger.log(trace_level::error, std::string("handshake error: ")
                            .append(error));
                    }
                    m_handshakeTask->set(std::make_exception_ptr(signalr_exception(std::string("Received an error during handshake: ").append(error))));
                    return;
                }
                else
                {
                    found = obj.find("type");
                    if (found != obj.end())
                    {
                        m_handshakeTask->set(std::make_exception_ptr(signalr_exception(std::string("Received unexpected message while waiting for the handshake response."))));
                        return;
                    }

                    m_handshakeReceived = true;
                    m_handshakeTask->set();

                    if (response.size() == 0)
                    {
                        return;
                    }
                }
            }

            reset_server_timeout();
            auto messages = m_protocol->parse_messages(response);

            for (const auto& val : messages)
            {
                // Protocol received an unknown message type and gave us a null object, close the connection like we do in other client implementations
                if (val == nullptr)
                {
                    throw std::runtime_error("null message received");
                }

                switch (val->message_type)
                {
                case message_type::invocation:
                {
                    auto invocation = static_cast<invocation_message*>(val.get());
                    auto event = m_subscriptions.find(invocation->target);
                    if (event != m_subscriptions.end())
                    {
                        const auto& args = invocation->arguments;
                        event->second(args);
                    }
                    else
                    {
                        m_logger.log(trace_level::info, "handler not found");
                    }
                    break;
                }
                case message_type::stream_invocation:
                    // Sent to server only, should not be received by client
                    throw std::runtime_error("Received unexpected message type 'StreamInvocation'");
                case message_type::stream_item:
                {
                    auto stream_item = static_cast<stream_item_message*>(val.get());
                    auto stream = find_server_stream(stream_item->invocation_id);
                    if (stream)
                    {
                        stream->deliver(stream_item->item);
                    }
                    else if (m_logger.is_enabled(trace_level::info))
                    {
                        // e.g. an item that was on its way when the stream was canceled
                        m_logger.log(trace_level::info, std::string("no stream found for id: ").append(stream_item->invocation_id));
                    }
                    break;
                }
                case message_type::completion:
                {
                    auto completion = static_cast<completion_message*>(val.get());
                    remove_server_stream(completion->invocation_id);
                    invoke_callback(completion);
                    break;
                }
                case message_type::cancel_invocation:
                    // Sent to server only, should not be received by client
                    throw std::runtime_error("Received unexpected message type 'CancelInvocation'.");
                case message_type::ping:
                    if (m_logger.is_enabled(trace_level::debug))
                    {
                        m_logger.log(trace_level::debug, "ping message received.");
                    }
                    break;
                case message_type::close:
                {
                    auto close = static_cast<close_message*>(val.get());
                    m_close_allows_reconnect = close->allow_reconnect;

                    std::exception_ptr error;
                    if (!close->error.empty())
                    {
                        error = std::make_exception_ptr(signalr_exception("the server closed the connection with an error: " + close->error));
                    }
                    else if (close->allow_reconnect)
                    {
                        error = std::make_exception_ptr(signalr_exception("the server closed the connection"));
                    }

                    if (m_logger.is_enabled(trace_level::info))
                    {
                        m_logger.log(trace_level::info, std::string("close message received. allowReconnect: ")
                            .append(close->allow_reconnect ? "true" : "false").append(", error: ").append(close->error));
                    }

                    m_connection->stop([](std::exception_ptr) {}, error);
                    return;
                }
                default:
                    throw std::runtime_error("unknown message type '" + std::to_string(static_cast<int>(val->message_type)) + "' received");
                    break;
                }
            }
        }
        catch (const std::exception &e)
        {
            if (m_logger.is_enabled(trace_level::error))
            {
                m_logger.log(trace_level::error, std::string("error occurred when parsing response: ")
                    .append(e.what())
                    .append(". response: ")
                    .append(response));
            }

            // TODO: Consider passing "reason" exception to stop
            m_connection->stop([](std::exception_ptr) {}, std::current_exception());
        }
    }

    bool hub_connection_impl::invoke_callback(completion_message* completion)
    {
        const char* error = nullptr;
        if (!completion->error.empty())
        {
            error = completion->error.data();
        }

        // TODO: consider transferring ownership of 'result' so that if we run user callbacks on a different thread we don't need to
        // worry about object lifetime
        if (!m_callback_manager.invoke_callback(completion->invocation_id, error, completion->result, true))
        {
            if (m_logger.is_enabled(trace_level::info))
            {
                m_logger.log(trace_level::info, std::string("no callback found for id: ").append(completion->invocation_id));
            }
        }

        return true;
    }

    void hub_connection_impl::invoke(const std::string& method_name, const std::vector<signalr::value>& arguments, std::function<void(const signalr::value&, std::exception_ptr)> callback) noexcept
    {
        invoke(method_name, arguments, std::vector<std::shared_ptr<client_stream>>(), std::move(callback));
    }

    void hub_connection_impl::send(const std::string& method_name, const std::vector<signalr::value>& arguments, std::function<void(std::exception_ptr)> callback) noexcept
    {
        send(method_name, arguments, std::vector<std::shared_ptr<client_stream>>(), std::move(callback));
    }

    void hub_connection_impl::invoke(const std::string& method_name, const std::vector<signalr::value>& arguments,
        const std::vector<std::shared_ptr<client_stream>>& streams, std::function<void(const signalr::value&, std::exception_ptr)> callback) noexcept
    {
        auto stream_states = states_of(streams);

        const auto& callback_id = m_callback_manager.register_callback(
            create_hub_invocation_callback(m_logger,
                [callback, stream_states](const signalr::value& result) { end_streams(stream_states, nullptr); callback(result, nullptr); },
                [callback, stream_states](const std::exception_ptr e) { end_streams(stream_states, e); callback(signalr::value(), e); }));

        invoke_hub_method(message_type::invocation, method_name, arguments, stream_states, callback_id, nullptr,
            [callback](const std::exception_ptr e){ callback(signalr::value(), e); });
    }

    void hub_connection_impl::send(const std::string& method_name, const std::vector<signalr::value>& arguments,
        const std::vector<std::shared_ptr<client_stream>>& streams, std::function<void(std::exception_ptr)> callback) noexcept
    {
        send(method_name, arguments, streams, on_connection_lost::end_streams, std::move(callback));
    }

    void hub_connection_impl::send(const std::string& method_name, const std::vector<signalr::value>& arguments,
        const std::vector<std::shared_ptr<client_stream>>& streams, on_connection_lost when_lost, std::function<void(std::exception_ptr)> callback) noexcept
    {
        auto stream_states = states_of(streams);
        auto connection_generation = invoke_hub_method(message_type::invocation, method_name, arguments, stream_states, "",
            [callback]() { callback(nullptr); },
            [callback](const std::exception_ptr e){ callback(e); });

        if (when_lost != on_connection_lost::restart_after_reconnect || connection_generation == 0 || stream_states.empty())
        {
            return;
        }
        for (const auto& stream : stream_states)
        {
            if (stream->has_failed())
            {
                return;
            }
        }

        std::lock_guard<std::mutex> lock(m_restartable_lock);
        m_restartable_invocations.push_back(std::make_shared<restartable_invocation>(
            restartable_invocation{ method_name, arguments, stream_states, connection_generation }));
    }

    void hub_connection_impl::restart_invocations()
    {
        std::vector<std::shared_ptr<restartable_invocation>> invocations;
        std::vector<std::shared_ptr<restartable_invocation>> ended;
        {
            std::lock_guard<std::mutex> lock(m_restartable_lock);
            for (const auto& invocation : m_restartable_invocations)
            {
                (has_ended(*invocation) ? ended : invocations).push_back(invocation);
            }
            m_restartable_invocations = invocations;
        }
        for (const auto& invocation : ended)
        {
            fail_streams(invocation->streams, std::make_exception_ptr(signalr_exception("another stream of this invocation failed")));
        }

        const auto connection_generation = m_connection_generation.load();
        for (const auto& invocation : invocations)
        {
            // sent on this connection already, by a send() that raced with the reconnect
            if (invocation->connection_generation == connection_generation)
            {
                continue;
            }

            std::vector<std::string> stream_ids;
            for (const auto& stream : invocation->streams)
            {
                auto stream_id = std::to_string(++m_next_stream_id);
                if (!stream->rebind(stream_id))
                {
                    break;
                }
                stream_ids.push_back(stream_id);
            }
            if (stream_ids.size() != invocation->streams.size())
            {
                // without every stream, the hub method would wait forever for the missing one
                fail_streams(invocation->streams, std::make_exception_ptr(signalr_exception("another stream of this invocation failed")));
                continue;
            }

            if (m_logger.is_enabled(trace_level::info))
            {
                m_logger.log(trace_level::info, "restarting '" + invocation->method_name + "' after reconnecting");
            }
            auto logger = m_logger;
            auto method_name = invocation->method_name;
            // a failure leaves the streams waiting for the next reconnect
            invocation->connection_generation = send_invocation(message_type::invocation, invocation->method_name, invocation->arguments,
                invocation->streams, stream_ids, "", []() {}, [logger, method_name](const std::exception_ptr)
                {
                    logger.log(trace_level::warning, "failed to restart '" + method_name + "' after reconnecting");
                });
        }
    }

    void hub_connection_impl::end_restartable_invocations()
    {
        std::vector<std::shared_ptr<restartable_invocation>> invocations;
        {
            std::lock_guard<std::mutex> lock(m_restartable_lock);
            invocations.swap(m_restartable_invocations);
        }

        auto error = std::make_exception_ptr(signalr_exception("the connection of this stream was stopped"));
        for (const auto& invocation : invocations)
        {
            fail_streams(invocation->streams, error);
        }
    }

    bool hub_connection_impl::has_ended(const restartable_invocation& invocation)
    {
        bool all_completed = true;
        for (const auto& stream : invocation.streams)
        {
            if (stream->has_failed())
            {
                return true;
            }
            all_completed = all_completed && stream->is_completed();
        }
        return all_completed;
    }

    std::shared_ptr<server_stream> hub_connection_impl::stream(const std::string& method_name, const std::vector<signalr::value>& arguments,
        const std::vector<std::shared_ptr<client_stream>>& streams, std::function<void(const signalr::value&)> on_item,
        std::function<void(std::exception_ptr)> on_complete) noexcept
    {
        auto logger = m_logger;
        auto state = std::make_shared<server_stream_state>(
            [logger, on_item](const signalr::value& item)
            {
                if (on_item)
                {
                    run_user_callback(logger, "stream item", [&]() { on_item(item); });
                }
            },
            [logger, on_complete](std::exception_ptr error)
            {
                if (on_complete)
                {
                    run_user_callback(logger, "stream completion", [&]() { on_complete(error); });
                }
            });
        auto stream_states = states_of(streams);

        const auto callback_id = m_callback_manager.register_callback(
            create_hub_invocation_callback(m_logger,
                [state, stream_states](const signalr::value&) { end_streams(stream_states, nullptr); state->finish(nullptr); },
                [state, stream_states](const std::exception_ptr e) { end_streams(stream_states, e); state->finish(e); }));

        // registered before the invocation goes out, so that no item arrives before its stream
        {
            std::lock_guard<std::mutex> lock(m_server_streams_lock);
            m_server_streams[callback_id] = state;
        }

        std::weak_ptr<hub_connection_impl> weak_connection = shared_from_this();
        state->attach([weak_connection, callback_id, stream_states]()
            {
                auto connection = weak_connection.lock();
                if (connection)
                {
                    connection->cancel_server_stream(callback_id, stream_states);
                }
            });

        invoke_hub_method(message_type::stream_invocation, method_name, arguments, stream_states, callback_id, nullptr,
            [weak_connection, callback_id, state](const std::exception_ptr e)
            {
                auto connection = weak_connection.lock();
                if (connection)
                {
                    connection->remove_server_stream(callback_id);
                }
                state->finish(e);
            });

        return std::shared_ptr<server_stream>(new server_stream(state));
    }

    std::shared_ptr<server_stream_state> hub_connection_impl::find_server_stream(const std::string& invocation_id)
    {
        std::lock_guard<std::mutex> lock(m_server_streams_lock);
        auto found = m_server_streams.find(invocation_id);
        return found == m_server_streams.end() ? nullptr : found->second;
    }

    bool hub_connection_impl::remove_server_stream(const std::string& invocation_id)
    {
        std::lock_guard<std::mutex> lock(m_server_streams_lock);
        return m_server_streams.erase(invocation_id) != 0;
    }

    void hub_connection_impl::cancel_server_stream(const std::string& invocation_id, const std::vector<std::shared_ptr<client_stream_state>>& streams)
    {
        fail_streams(streams, std::make_exception_ptr(signalr_exception("the invocation of this stream was canceled")));

        // not registered anymore: the stream completed, or its connection was lost
        if (!remove_server_stream(invocation_id))
        {
            return;
        }
        // the server completes a canceled stream; that completion is ignored now
        m_callback_manager.remove_callback(invocation_id);

        try
        {
            cancel_invocation_message cancel(invocation_id);
            auto logger = m_logger;
            m_connection->send(m_protocol->write_message(&cancel), m_protocol->transfer_format(), [logger](std::exception_ptr exception)
                {
                    if (exception)
                    {
                        logger.log(trace_level::warning, "failed to send the cancellation of a stream");
                    }
                });
            reset_send_ping();
        }
        catch (const std::exception& e)
        {
            if (m_logger.is_enabled(trace_level::warning))
            {
                m_logger.log(trace_level::warning, std::string("failed to send the cancellation of a stream: ").append(e.what()));
            }
        }
    }

    void hub_connection_impl::end_streams(const std::vector<std::shared_ptr<client_stream_state>>& streams, std::exception_ptr error)
    {
        // the server ignores items for an invocation that has completed
        if (!streams.empty())
        {
            fail_streams(streams, error ? error : std::make_exception_ptr(signalr_exception("the invocation of this stream has completed")));
        }
    }

    std::vector<std::shared_ptr<client_stream_state>> hub_connection_impl::states_of(const std::vector<std::shared_ptr<client_stream>>& streams)
    {
        std::vector<std::shared_ptr<client_stream_state>> states;
        states.reserve(streams.size());
        for (const auto& stream : streams)
        {
            states.push_back(stream ? stream->m_state : nullptr);
        }
        return states;
    }

    void hub_connection_impl::fail_streams(const std::vector<std::shared_ptr<client_stream_state>>& streams, std::exception_ptr error)
    {
        for (const auto& stream : streams)
        {
            if (stream)
            {
                stream->fail(error);
            }
        }
    }

    bool hub_connection_impl::bind_streams(const std::vector<std::shared_ptr<client_stream_state>>& streams, std::vector<std::string>& stream_ids)
    {
        for (size_t i = 0; i < streams.size(); ++i)
        {
            auto stream_id = std::to_string(++m_next_stream_id);
            if (!streams[i] || !streams[i]->bind(stream_id))
            {
                // the streams bound so far are unusable now; a rejected one may still belong to another invocation
                fail_streams(std::vector<std::shared_ptr<client_stream_state>>(streams.begin(), streams.begin() + i),
                    std::make_exception_ptr(signalr_exception("the invocation of this stream was not sent")));
                return false;
            }
            stream_ids.push_back(stream_id);
        }
        return true;
    }

    void hub_connection_impl::send_stream_message(uint64_t connection_generation, const hub_message& message, std::function<void(std::exception_ptr)> callback)
    {
        if (connection_generation != m_connection_generation || get_connection_state() != connection_state::connected)
        {
            callback(std::make_exception_ptr(signalr_exception("the connection of this stream was lost")));
            return;
        }

        try
        {
            m_connection->send(m_protocol->write_message(&message), m_protocol->transfer_format(), callback);
            reset_send_ping();
        }
        catch (const std::exception&)
        {
            callback(std::current_exception());
        }
    }

    uint64_t hub_connection_impl::invoke_hub_method(message_type invocation_type, const std::string& method_name, const std::vector<signalr::value>& arguments,
        const std::vector<std::shared_ptr<client_stream_state>>& streams, const std::string& callback_id,
        std::function<void()> set_completion, std::function<void(const std::exception_ptr)> set_exception) noexcept
    {
        std::vector<std::string> stream_ids;
        if (!bind_streams(streams, stream_ids))
        {
            m_callback_manager.remove_callback(callback_id);
            set_exception(std::make_exception_ptr(signalr_exception("a client_stream can only be passed to one invocation, and must not be null")));
            return 0;
        }

        auto fail = [streams, set_exception](const std::exception_ptr error)
        {
            fail_streams(streams, error);
            set_exception(error);
        };

        if (get_connection_state() == connection_state::reconnecting)
        {
            m_callback_manager.remove_callback(callback_id);
            fail(std::make_exception_ptr(signalr_exception("cannot send data while the connection is reconnecting")));
            return 0;
        }

        return send_invocation(invocation_type, method_name, arguments, streams, stream_ids, callback_id, std::move(set_completion), fail);
    }

    uint64_t hub_connection_impl::send_invocation(message_type invocation_type, const std::string& method_name, const std::vector<signalr::value>& arguments,
        const std::vector<std::shared_ptr<client_stream_state>>& streams, const std::vector<std::string>& stream_ids, const std::string& callback_id,
        std::function<void()> set_completion, std::function<void(const std::exception_ptr)> set_exception) noexcept
    {
        try
        {
            std::string message;
            if (invocation_type == message_type::stream_invocation)
            {
                stream_invocation_message invocation(callback_id, method_name, arguments, stream_ids);
                message = m_protocol->write_message(&invocation);
            }
            else
            {
                invocation_message invocation(callback_id, method_name, arguments, stream_ids);
                message = m_protocol->write_message(&invocation);
            }
            auto connection_generation = m_connection_generation.load();

            // weak_ptr prevents a circular dependency leading to memory leak and other problems
            auto weak_hub_connection = std::weak_ptr<hub_connection_impl>(shared_from_this());

            m_connection->send(message, m_protocol->transfer_format(), [set_completion, set_exception, weak_hub_connection, callback_id](std::exception_ptr exception)
                {
                    if (exception)
                    {
                        auto hub_connection = weak_hub_connection.lock();
                        if (hub_connection)
                        {
                            hub_connection->m_callback_manager.remove_callback(callback_id);
                        }
                        set_exception(exception);
                    }
                    else
                    {
                        if (callback_id.empty())
                        {
                            // complete nonBlocking call
                            set_completion();
                        }
                    }
                });

            reset_send_ping();

            // The invocation is queued, so stream items sent from now on follow it on the wire.
            for (const auto& stream : streams)
            {
                stream->attach([weak_hub_connection, connection_generation](const hub_message& stream_message, std::function<void(std::exception_ptr)> callback)
                    {
                        auto hub_connection = weak_hub_connection.lock();
                        if (!hub_connection)
                        {
                            callback(std::make_exception_ptr(signalr_exception("the hub connection has been deconstructed")));
                            return;
                        }
                        hub_connection->send_stream_message(connection_generation, stream_message, std::move(callback));
                    });
            }
            return connection_generation;
        }
        catch (const std::exception& e)
        {
            if (m_logger.is_enabled(trace_level::warning))
            {
                m_logger.log(trace_level::warning, std::string("failed to send invocation: ").append(e.what()));
            }
            m_callback_manager.remove_callback(callback_id);
            set_exception(std::current_exception());
            return 0;
        }
    }

    connection_state hub_connection_impl::get_connection_state() const noexcept
    {
        {
            std::lock_guard<std::mutex> lock(m_reconnect_lock);
            if (m_reconnector)
            {
                return connection_state::reconnecting;
            }
            if (m_finishing_reconnect)
            {
                return connection_state::disconnecting;
            }
        }
        return m_connection->get_connection_state();
    }

    std::string hub_connection_impl::get_connection_id() const
    {
        return m_connection->get_connection_id();
    }

    void hub_connection_impl::set_client_config(const signalr_client_config& config)
    {
        m_signalr_client_config = config;
        m_connection->set_client_config(config);
    }

    void hub_connection_impl::set_disconnected(const std::function<void(std::exception_ptr)>& disconnected)
    {
        m_disconnected = disconnected;
    }

    void hub_connection_impl::set_reconnecting(const std::function<void(std::exception_ptr)>& reconnecting)
    {
        m_reconnecting = reconnecting;
    }

    void hub_connection_impl::set_reconnected(const std::function<void(const std::string&)>& reconnected)
    {
        m_reconnected = reconnected;
    }

    void hub_connection_impl::reset_send_ping()
    {
        auto timeMs = (std::chrono::steady_clock::now() + m_signalr_client_config.get_keepalive_interval()).time_since_epoch();
        m_nextActivationSendPing.store(std::chrono::duration_cast<std::chrono::milliseconds>(timeMs).count());
    }

    void hub_connection_impl::reset_server_timeout()
    {
        auto timeMs = (std::chrono::steady_clock::now() + m_signalr_client_config.get_server_timeout()).time_since_epoch();
        m_nextActivationServerTimeout.store(std::chrono::duration_cast<std::chrono::milliseconds>(timeMs).count());
    }

    void hub_connection_impl::start_keepalive()
    {
        if (m_logger.is_enabled(trace_level::debug))
        {
            m_logger.log(trace_level::debug, "starting keep alive timer.");
        }

        auto send_ping = [](std::shared_ptr<hub_connection_impl> connection)
        {
            if (!connection)
            {
                return;
            }

            if (connection->m_connection->get_connection_state() != connection_state::connected)
            {
                return;
            }

            try
            {
                std::weak_ptr<hub_connection_impl> weak_connection = connection;
                connection->m_connection->send(
                    connection->m_cached_ping,
                    connection->m_protocol->transfer_format(), [weak_connection](std::exception_ptr exception)
                    {
                        auto connection = weak_connection.lock();
                        if (connection)
                        {
                            if (exception)
                            {
                                if (connection->m_logger.is_enabled(trace_level::warning))
                                {
                                    connection->m_logger.log(trace_level::warning, "failed to send ping!");
                                }
                            }
                            else
                            {
                                connection->reset_send_ping();
                            }
                        }
                    });
            }
            catch (const std::exception& e)
            {
                if (connection->m_logger.is_enabled(trace_level::warning))
                {
                    connection->m_logger.log(trace_level::warning, std::string("failed to send ping: ").append(e.what()));
                }
            }
        };

        send_ping(shared_from_this());
        reset_server_timeout();

        // A reconnect starts a new timer, so this one ends with the connection it was started for.
        auto disconnect_cts = m_disconnect_cts;
        std::weak_ptr<hub_connection_impl> weak_connection = shared_from_this();
        timer(m_signalr_client_config.get_scheduler(),
            [send_ping, weak_connection, disconnect_cts](std::chrono::milliseconds)
            {
                auto connection = weak_connection.lock();

                if (!connection || disconnect_cts->is_canceled())
                {
                    return true;
                }

                if (connection->m_connection->get_connection_state() != connection_state::connected)
                {
                    return true;
                }

                auto timeNowmSeconds =
                    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();

                if (timeNowmSeconds > connection->m_nextActivationServerTimeout.load())
                {
                    if (connection->m_connection->get_connection_state() == connection_state::connected)
                    {
                        auto error_msg = std::string("server timeout (")
                            .append(std::to_string(connection->m_signalr_client_config.get_server_timeout().count()))
                            .append(" ms) elapsed without receiving a message from the server.");
                        if (connection->m_logger.is_enabled(trace_level::warning))
                        {
                            connection->m_logger.log(trace_level::warning, error_msg);
                        }

                        connection->m_connection->stop([](std::exception_ptr)
                            {
                            }, std::make_exception_ptr(signalr_exception(error_msg)));
                    }
                }

                if (timeNowmSeconds > connection->m_nextActivationSendPing.load())
                {
                    if (connection->m_logger.is_enabled(trace_level::debug))
                    {
                        connection->m_logger.log(trace_level::debug, "sending ping to server.");
                    }
                    send_ping(connection);
                }

                return false;
            });
    }

    // unnamed namespace makes it invisble outside this translation unit
    namespace
    {
        static std::function<void(const char* error, const signalr::value&)> create_hub_invocation_callback(const logger& logger,
            const std::function<void(const signalr::value&)>& set_result,
            const std::function<void(const std::exception_ptr)>& set_exception)
        {
            return [logger, set_result, set_exception](const char* error, const signalr::value& message)
            {
                if (error != nullptr)
                {
                    set_exception(
                        std::make_exception_ptr(
                            hub_exception(error)));
                }
                else
                {
                    set_result(message);
                }
            };
        }
    }
}
