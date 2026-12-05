// Copyright (c) Telexistence Inc.
// Licensed under the MIT license. See LICENSE.txt in the project root for more information.

#pragma once

#include "test_websocket_client.h"
#include "signalrclient/hub_connection.h"
#include <condition_variable>
#include <exception>
#include <mutex>
#include <string>
#include <vector>

// A hub_connection on a test_websocket_client, for tests that check what the client sends and how it handles what
// the server sends (test_websocket_client::receive_message()). JSON hub protocol.

// The exception's message, or "" for nullptr.
std::string message_of(std::exception_ptr exception);

// Records hub messages the client sent after the handshake, ignoring pings.
class wire
{
public:
    std::function<void(const std::string&, std::function<void(std::exception_ptr)>)> send_function();

    // Waits until `count` messages were sent, and returns all sent so far.
    std::vector<std::string> wait_for(size_t count);

private:
    std::mutex m_lock;
    std::condition_variable m_changed;
    std::vector<std::string> m_messages;
};

// With a reconnect_policy, the connection reconnects automatically; answer_handshake() completes each attempt.
signalr::hub_connection create_connection(std::shared_ptr<test_websocket_client> websocket_client,
    std::shared_ptr<signalr::reconnect_policy> reconnect_policy = nullptr);

void answer_handshake(test_websocket_client& websocket_client);

// Starts the connection and answers its handshake.
void start(signalr::hub_connection& connection, const std::shared_ptr<test_websocket_client>& websocket_client);

void stop(signalr::hub_connection& connection);
