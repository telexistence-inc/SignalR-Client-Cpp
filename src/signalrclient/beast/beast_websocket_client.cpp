// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#include "stdafx.h"
#include "beast_websocket_client.h"
#include "asio_runtime.h"
#include "scheduler_dispatch.h"
#include "stream_connect.h"
#include "tls_context.h"
#include "user_agent.h"
#include "signalrclient/signalr_exception.h"
#include "signalrclient/web_exception.h"
#include <atomic>
#include <boost/asio/post.hpp>
#include <boost/beast/core/buffers_to_string.hpp>
#include <boost/beast/core/flat_buffer.hpp>
#include <boost/beast/http/field.hpp>
#include <boost/beast/websocket.hpp>
#include <deque>
#include <mutex>
#include <vector>

namespace signalr
{
    namespace
    {
        namespace beast = boost::beast;
        namespace websocket = boost::beast::websocket;
        using completion_callback = std::function<void(std::exception_ptr)>;
        using receive_callback = std::function<void(const std::string&, std::exception_ptr)>;

        // Covers resolving, connecting and the TLS handshake; Beast's suggested client timeouts cover the
        // WebSocket opening and closing handshakes.
        constexpr auto connect_timeout = std::chrono::seconds(30);

        std::exception_ptr not_connected_error()
        {
            return std::make_exception_ptr(signalr_exception("the websocket is not connected"));
        }

        class websocket_session
        {
        public:
            virtual ~websocket_session() = default;
            virtual void start(completion_callback callback) = 0;
            virtual void stop(completion_callback callback) = 0;
            virtual void send(std::string payload, transfer_format format, completion_callback callback) = 0;
            virtual void receive(receive_callback callback) = 0;
            // Drops the connection without a close handshake; for a client destroyed without stop().
            virtual void abandon() = 0;
        };

        // One WebSocket connection. The public methods may be called from any thread and post to the I/O thread;
        // everything else runs on it. Handlers keep the session alive through shared_from_this.
        template <class Stream>
        class websocket_session_impl : public websocket_session, public std::enable_shared_from_this<websocket_session_impl<Stream>>
        {
        public:
            websocket_session_impl(std::shared_ptr<asio_runtime> runtime, std::shared_ptr<boost::asio::ssl::context> tls,
                url_target target, const signalr_client_config& config)
                : m_runtime(std::move(runtime)), m_tls(std::move(tls)), m_target(std::move(target)),
                m_scheduler(config.get_scheduler()), m_headers(config.get_http_headers()),
                m_verify_peer(config.get_tls_verify_peer()), m_resolver(m_runtime->context()), m_ws(make_stream())
            { }

            void start(completion_callback callback) override
            {
                auto self = this->shared_from_this();
                boost::asio::post(m_runtime->context(), [self, callback]() { self->do_start(callback); });
            }

            void stop(completion_callback callback) override
            {
                // Inline when there is nothing to close: callers block on stop() inside their receive callback.
                const auto state = m_state.load();
                if (state == session_state::idle || state == session_state::closed)
                {
                    callback(nullptr);
                    return;
                }

                auto self = this->shared_from_this();
                boost::asio::post(m_runtime->context(), [self, callback]() { self->do_stop(callback); });
            }

            void send(std::string payload, transfer_format format, completion_callback callback) override
            {
                auto self = this->shared_from_this();
                auto shared_payload = std::make_shared<std::string>(std::move(payload));
                boost::asio::post(m_runtime->context(), [self, shared_payload, format, callback]()
                    {
                        self->do_send(write_request{ std::move(*shared_payload), format == transfer_format::binary, callback });
                    });
            }

            void receive(receive_callback callback) override
            {
                auto self = this->shared_from_this();
                boost::asio::post(m_runtime->context(), [self, callback]() { self->do_receive(callback); });
            }

            void abandon() override
            {
                auto self = this->shared_from_this();
                boost::asio::post(m_runtime->context(), [self]()
                    {
                        self->m_stop_requested = true;
                        self->close_socket();
                    });
            }

        private:
            enum class session_state { idle, connecting, open, closing, closed };

            struct write_request
            {
                std::string payload;
                bool binary;
                completion_callback callback;
            };

            websocket::stream<Stream> make_stream()
            {
                if constexpr (std::is_same<Stream, tls_stream>::value)
                {
                    return websocket::stream<Stream>(m_runtime->context(), *m_tls);
                }
                else
                {
                    return websocket::stream<Stream>(m_runtime->context());
                }
            }

            void complete(const completion_callback& callback, std::exception_ptr exception)
            {
                dispatch_to_scheduler(m_scheduler, [callback, exception]() { callback(exception); });
            }

            void do_start(completion_callback callback)
            {
                if (m_state != session_state::idle)
                {
                    complete(callback, std::make_exception_ptr(signalr_exception("the websocket has already been started")));
                    return;
                }
                m_state = session_state::connecting;

                if constexpr (std::is_same<Stream, tls_stream>::value)
                {
                    try
                    {
                        prepare_tls_session(m_ws.next_layer().native_handle(), m_target, m_verify_peer);
                    }
                    catch (...)
                    {
                        finish_start(callback, std::current_exception());
                        return;
                    }
                }

                auto self = this->shared_from_this();
                async_connect_stream(m_resolver, m_ws.next_layer(), m_target, std::chrono::steady_clock::now() + connect_timeout,
                    [self, callback](const boost::system::error_code& ec, const char* stage)
                    {
                        if (ec)
                        {
                            self->finish_start(callback, self->connect_error(ec, stage));
                            return;
                        }
                        self->upgrade(callback);
                    });
            }

            void upgrade(completion_callback callback)
            {
                if (m_stop_requested)
                {
                    finish_start(callback, std::make_exception_ptr(signalr_exception("the websocket was stopped while connecting")));
                    return;
                }

                // The WebSocket stream applies its own timeouts from here on.
                beast::get_lowest_layer(m_ws).expires_never();
                m_ws.set_option(websocket::stream_base::timeout::suggested(beast::role_type::client));
                auto headers = m_headers;
                m_ws.set_option(websocket::stream_base::decorator([headers](websocket::request_type& request)
                    {
                        request.set(beast::http::field::user_agent, user_agent());
                        for (const auto& header : headers)
                        {
                            request.set(header.first, header.second);
                        }
                    }));

                auto self = this->shared_from_this();
                m_ws.async_handshake(m_upgrade_response, m_target.host_header, m_target.target,
                    [self, callback](const boost::system::error_code& ec)
                    {
                        if (!ec)
                        {
                            self->finish_start(callback, nullptr);
                        }
                        else if (ec == websocket::error::upgrade_declined)
                        {
                            const auto status = self->m_upgrade_response.result_int();
                            self->finish_start(callback, std::make_exception_ptr(web_exception(
                                "the server declined the websocket upgrade with status code " + std::to_string(status),
                                static_cast<unsigned short>(status))));
                        }
                        else
                        {
                            self->finish_start(callback, self->connect_error(ec, "websocket handshake"));
                        }
                    });
            }

            std::exception_ptr connect_error(const boost::system::error_code& ec, const char* stage)
            {
                if (m_stop_requested)
                {
                    return std::make_exception_ptr(signalr_exception("the websocket was stopped while connecting"));
                }
                if (ec == beast::error::timeout)
                {
                    return std::make_exception_ptr(signalr_exception(std::string(stage) + " to " + m_target.host_header + " timed out"));
                }
                return std::make_exception_ptr(signalr_exception(describe_error(stage, m_target, ec)));
            }

            void finish_start(const completion_callback& callback, std::exception_ptr exception)
            {
                if (exception || m_stop_requested)
                {
                    close_socket();
                    complete(callback, exception ? exception : std::make_exception_ptr(signalr_exception("the websocket was stopped while connecting")));
                    complete_stop();
                    return;
                }

                m_state = session_state::open;
                complete(callback, nullptr);
            }

            void do_stop(completion_callback callback)
            {
                switch (m_state.load())
                {
                case session_state::idle:
                case session_state::closed:
                    complete(callback, nullptr);
                    return;
                case session_state::connecting:
                    m_stop_callbacks.push_back(callback);
                    m_stop_requested = true;
                    m_resolver.cancel();
                    beast::get_lowest_layer(m_ws).close();
                    return;
                case session_state::open:
                    m_stop_callbacks.push_back(callback);
                    if (!m_stop_requested)
                    {
                        m_stop_requested = true;
                        // A close frame is a write; it waits for the write in flight.
                        if (m_writes.empty())
                        {
                            start_close();
                        }
                    }
                    return;
                case session_state::closing:
                    m_stop_callbacks.push_back(callback);
                    return;
                }
            }

            void start_close()
            {
                m_state = session_state::closing;
                auto self = this->shared_from_this();
                m_ws.async_close(websocket::close_code::normal, [self](const boost::system::error_code&)
                    {
                        // A failed close handshake still ends the connection the caller asked to end.
                        self->close_socket();
                        self->complete_stop();
                    });
            }

            void complete_stop()
            {
                auto callbacks = std::move(m_stop_callbacks);
                m_stop_callbacks.clear();
                for (auto& callback : callbacks)
                {
                    complete(callback, nullptr);
                }
            }

            void do_send(write_request request)
            {
                if (m_state != session_state::open || m_stop_requested)
                {
                    complete(request.callback, not_connected_error());
                    return;
                }

                m_writes.push_back(std::move(request));
                if (m_writes.size() == 1)
                {
                    write_front();
                }
            }

            void write_front()
            {
                auto& front = m_writes.front();
                m_ws.binary(front.binary);
                auto self = this->shared_from_this();
                m_ws.async_write(boost::asio::buffer(front.payload), [self](const boost::system::error_code& ec, std::size_t)
                    {
                        self->on_write(ec);
                    });
            }

            void on_write(const boost::system::error_code& ec)
            {
                auto done = std::move(m_writes.front());
                m_writes.pop_front();

                if (ec)
                {
                    auto error = std::make_exception_ptr(signalr_exception(describe_error("sending", m_target, ec)));
                    complete(done.callback, error);
                    while (!m_writes.empty())
                    {
                        complete(m_writes.front().callback, error);
                        m_writes.pop_front();
                    }
                    close_socket();
                    complete_stop();
                    return;
                }

                complete(done.callback, nullptr);
                if (!m_writes.empty())
                {
                    write_front();
                }
                else if (m_stop_requested && m_state == session_state::open)
                {
                    start_close();
                }
            }

            void do_receive(receive_callback callback)
            {
                if (m_state != session_state::open && m_state != session_state::closing)
                {
                    dispatch_to_scheduler(m_scheduler, [callback]() { callback("", not_connected_error()); });
                    return;
                }

                auto self = this->shared_from_this();
                m_ws.async_read(m_read_buffer, [self, callback](const boost::system::error_code& ec, std::size_t)
                    {
                        if (!ec)
                        {
                            auto message = std::make_shared<std::string>(beast::buffers_to_string(self->m_read_buffer.data()));
                            self->m_read_buffer.consume(self->m_read_buffer.size());
                            dispatch_to_scheduler(self->m_scheduler, [callback, message]() { callback(*message, nullptr); });
                            return;
                        }

                        std::exception_ptr error;
                        if (ec == websocket::error::closed && !self->m_stop_requested)
                        {
                            const auto& reason = self->m_ws.reason();
                            error = std::make_exception_ptr(signalr_exception("the server closed the websocket (code "
                                + std::to_string(reason.code) + (reason.reason.empty() ? std::string() : ": " + std::string(reason.reason.c_str())) + ")"));
                        }
                        else if (ec == websocket::error::closed || self->m_stop_requested)
                        {
                            error = std::make_exception_ptr(signalr_exception("the websocket was closed"));
                        }
                        else
                        {
                            error = std::make_exception_ptr(signalr_exception(describe_error("receiving", self->m_target, ec)));
                        }

                        // Closed before the callback runs, so that a stop() from inside it completes inline.
                        self->close_socket();
                        dispatch_to_scheduler(self->m_scheduler, [callback, error]() { callback("", error); });
                    });
            }

            void close_socket()
            {
                m_state = session_state::closed;
                m_resolver.cancel();
                boost::system::error_code ignored;
                auto& socket = beast::get_lowest_layer(m_ws).socket();
                if (socket.is_open())
                {
                    socket.shutdown(boost::asio::ip::tcp::socket::shutdown_both, ignored);
                    socket.close(ignored);
                }
            }

            std::shared_ptr<asio_runtime> m_runtime;
            std::shared_ptr<boost::asio::ssl::context> m_tls;
            url_target m_target;
            std::shared_ptr<scheduler> m_scheduler;
            std::map<std::string, std::string> m_headers;
            bool m_verify_peer;
            boost::asio::ip::tcp::resolver m_resolver;
            websocket::stream<Stream> m_ws;
            websocket::response_type m_upgrade_response;
            beast::flat_buffer m_read_buffer;
            std::deque<write_request> m_writes;
            std::vector<completion_callback> m_stop_callbacks;
            std::atomic<session_state> m_state{ session_state::idle };
            bool m_stop_requested = false;
        };

        class beast_websocket_client : public websocket_client
        {
        public:
            explicit beast_websocket_client(const signalr_client_config& config)
                : m_config(config), m_runtime(asio_runtime::acquire())
            { }

            ~beast_websocket_client() override
            {
                if (auto session = get_session())
                {
                    session->abandon();
                }
            }

            void start(const std::string& url, completion_callback callback) override
            {
                std::shared_ptr<websocket_session> session;
                try
                {
                    auto target = parse_url_target(url);
                    if (target.secure)
                    {
                        session = std::make_shared<websocket_session_impl<tls_stream>>(m_runtime, create_tls_context(m_config), std::move(target), m_config);
                    }
                    else
                    {
                        session = std::make_shared<websocket_session_impl<plain_stream>>(m_runtime, nullptr, std::move(target), m_config);
                    }
                }
                catch (...)
                {
                    auto exception = std::current_exception();
                    dispatch_to_scheduler(m_config.get_scheduler(), [callback, exception]() { callback(exception); });
                    return;
                }

                {
                    std::lock_guard<std::mutex> lock(m_session_lock);
                    if (m_session)
                    {
                        dispatch_to_scheduler(m_config.get_scheduler(), [callback]()
                            {
                                callback(std::make_exception_ptr(signalr_exception("the websocket has already been started")));
                            });
                        return;
                    }
                    m_session = session;
                }
                session->start(callback);
            }

            void stop(completion_callback callback) override
            {
                if (auto session = get_session())
                {
                    session->stop(callback);
                }
                else
                {
                    callback(nullptr);
                }
            }

            void send(const std::string& payload, transfer_format format, completion_callback callback) override
            {
                if (auto session = get_session())
                {
                    session->send(payload, format, callback);
                }
                else
                {
                    dispatch_to_scheduler(m_config.get_scheduler(), [callback]() { callback(not_connected_error()); });
                }
            }

            void receive(receive_callback callback) override
            {
                if (auto session = get_session())
                {
                    session->receive(callback);
                }
                else
                {
                    dispatch_to_scheduler(m_config.get_scheduler(), [callback]() { callback("", not_connected_error()); });
                }
            }

        private:
            std::shared_ptr<websocket_session> get_session()
            {
                std::lock_guard<std::mutex> lock(m_session_lock);
                return m_session;
            }

            signalr_client_config m_config;
            std::shared_ptr<asio_runtime> m_runtime;
            std::mutex m_session_lock;
            std::shared_ptr<websocket_session> m_session;
        };
    }

    std::shared_ptr<websocket_client> create_beast_websocket_client(const signalr_client_config& config)
    {
        return std::make_shared<beast_websocket_client>(config);
    }
}
