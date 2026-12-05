// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#include "stdafx.h"
#include "beast_http_client.h"
#include "asio_runtime.h"
#include "scheduler_dispatch.h"
#include "stream_connect.h"
#include "tls_context.h"
#include "user_agent.h"
#include "cancellation_token_source.h"
#include "signalrclient/signalr_exception.h"
#include <boost/asio/post.hpp>
#include <boost/beast/core/flat_buffer.hpp>
#include <boost/beast/http.hpp>

namespace signalr
{
    namespace
    {
        namespace beast = boost::beast;
        namespace http = boost::beast::http;
        using response_callback = std::function<void(const http_response&, std::exception_ptr)>;

        // One request on its own connection. Handlers keep it alive through shared_from_this, so the client that
        // started it may go away. All members are only touched on the I/O thread.
        template <class Stream>
        class http_operation : public std::enable_shared_from_this<http_operation<Stream>>
        {
        public:
            http_operation(std::shared_ptr<asio_runtime> runtime, std::shared_ptr<boost::asio::ssl::context> tls,
                url_target target, std::shared_ptr<scheduler> scheduler, response_callback callback)
                : m_runtime(std::move(runtime)), m_tls(std::move(tls)), m_target(std::move(target)),
                m_scheduler(std::move(scheduler)), m_callback(std::move(callback)),
                m_resolver(m_runtime->context()), m_stream(make_stream())
            { }

            void run(const http_request& request, cancellation_token token, bool verify_peer)
            {
                m_request.version(11);
                m_request.method(request.method == http_method::POST ? http::verb::post : http::verb::get);
                m_request.target(m_target.target);
                m_request.set(http::field::host, m_target.host_header);
                m_request.set(http::field::user_agent, user_agent());
                for (const auto& header : request.headers)
                {
                    m_request.set(header.first, header.second);
                }
                m_request.body() = request.content;
                m_request.prepare_payload();

                if constexpr (std::is_same<Stream, tls_stream>::value)
                {
                    try
                    {
                        prepare_tls_session(m_stream.native_handle(), m_target, verify_peer);
                    }
                    catch (...)
                    {
                        complete(http_response(), std::current_exception());
                        return;
                    }
                }
                (void)verify_peer;

                m_deadline = std::chrono::steady_clock::now() + request.timeout;
                auto self = this->shared_from_this();
                std::weak_ptr<http_operation> weak_self = self;
                token.register_callback([weak_self]()
                    {
                        if (auto operation = weak_self.lock())
                        {
                            boost::asio::post(operation->m_runtime->context(), [operation]() { operation->abort(std::make_exception_ptr(canceled_exception())); });
                        }
                    });

                boost::asio::post(m_runtime->context(), [self]()
                    {
                        if (self->m_abort_reason)
                        {
                            self->complete(http_response(), self->m_abort_reason);
                            return;
                        }
                        async_connect_stream(self->m_resolver, self->m_stream, self->m_target, self->m_deadline,
                            [self](const boost::system::error_code& ec, const char* stage) { self->on_connected(ec, stage); });
                    });
            }

        private:
            Stream make_stream()
            {
                if constexpr (std::is_same<Stream, tls_stream>::value)
                {
                    return Stream(m_runtime->context(), *m_tls);
                }
                else
                {
                    return Stream(m_runtime->context());
                }
            }

            void on_connected(const boost::system::error_code& ec, const char* stage)
            {
                // An abort may race a connect that already completed.
                if (ec || m_abort_reason)
                {
                    fail(ec, stage);
                    return;
                }

                beast::get_lowest_layer(m_stream).expires_at(m_deadline);
                auto self = this->shared_from_this();
                http::async_write(m_stream, m_request, [self](const boost::system::error_code& ec, std::size_t)
                    {
                        if (ec)
                        {
                            self->fail(ec, "sending the request");
                            return;
                        }

                        beast::get_lowest_layer(self->m_stream).expires_at(self->m_deadline);
                        http::async_read(self->m_stream, self->m_buffer, self->m_response, [self](const boost::system::error_code& ec, std::size_t)
                            {
                                if (ec)
                                {
                                    self->fail(ec, "reading the response");
                                    return;
                                }

                                http_response response(self->m_response.result_int(), self->m_response.body());
                                self->close();
                                self->complete(std::move(response), nullptr);
                            });
                    });
            }

            void fail(const boost::system::error_code& ec, const char* stage)
            {
                if (!m_abort_reason)
                {
                    m_abort_reason = ec == beast::error::timeout
                        ? std::make_exception_ptr(signalr_exception(std::string(stage) + " to " + m_target.host_header + " timed out"))
                        : std::make_exception_ptr(signalr_exception(describe_error(stage, m_target, ec)));
                }
                close();
                complete(http_response(), m_abort_reason);
            }

            void abort(std::exception_ptr reason)
            {
                if (m_completed)
                {
                    return;
                }
                m_abort_reason = reason;
                m_resolver.cancel();
                close();
            }

            void close()
            {
                boost::system::error_code ignored;
                beast::get_lowest_layer(m_stream).socket().shutdown(boost::asio::ip::tcp::socket::shutdown_both, ignored);
                beast::get_lowest_layer(m_stream).close();
            }

            void complete(http_response response, std::exception_ptr exception)
            {
                if (m_completed)
                {
                    return;
                }
                m_completed = true;

                auto callback = std::move(m_callback);
                auto shared_response = std::make_shared<http_response>(std::move(response));
                dispatch_to_scheduler(m_scheduler, [callback, shared_response, exception]()
                    {
                        callback(*shared_response, exception);
                    });
            }

            std::shared_ptr<asio_runtime> m_runtime;
            std::shared_ptr<boost::asio::ssl::context> m_tls;
            url_target m_target;
            std::shared_ptr<scheduler> m_scheduler;
            response_callback m_callback;
            boost::asio::ip::tcp::resolver m_resolver;
            Stream m_stream;
            http::request<http::string_body> m_request;
            http::response<http::string_body> m_response;
            beast::flat_buffer m_buffer;
            std::chrono::steady_clock::time_point m_deadline;
            std::exception_ptr m_abort_reason;
            bool m_completed = false;
        };

        class beast_http_client : public http_client
        {
        public:
            explicit beast_http_client(const signalr_client_config& config)
                : m_config(config), m_runtime(asio_runtime::acquire())
            { }

            void send(const std::string& url, http_request& request, response_callback callback, cancellation_token token) override
            {
                const auto scheduler = m_config.get_scheduler();
                try
                {
                    auto target = parse_url_target(url);
                    if (target.secure)
                    {
                        std::make_shared<http_operation<tls_stream>>(m_runtime, create_tls_context(m_config), std::move(target), scheduler, callback)
                            ->run(request, token, m_config.get_tls_verify_peer());
                    }
                    else
                    {
                        std::make_shared<http_operation<plain_stream>>(m_runtime, nullptr, std::move(target), scheduler, callback)
                            ->run(request, token, false);
                    }
                }
                catch (...)
                {
                    auto exception = std::current_exception();
                    dispatch_to_scheduler(scheduler, [callback, exception]() { callback(http_response(), exception); });
                }
            }

        private:
            signalr_client_config m_config;
            std::shared_ptr<asio_runtime> m_runtime;
        };
    }

    std::shared_ptr<http_client> create_beast_http_client(const signalr_client_config& config)
    {
        return std::make_shared<beast_http_client>(config);
    }
}
