set (SOURCES
  base64_tests.cpp
  callback_manager_tests.cpp
  cancellation_token_source_tests.cpp
  case_insensitive_comparison_utils_tests.cpp
  connection_tests.cpp
  handshake_tests.cpp
  hub_connection_tests.cpp
  hub_exception_tests.cpp
  json_hub_protocol_tests.cpp
  logger_tests.cpp
  memory_log_writer.cpp
  negotiate_tests.cpp
  reconnect_policy_tests.cpp
  reconnect_tests.cpp
  client_stream_tests.cpp
  hub_connection_harness.cpp
  server_stream_tests.cpp
  signalrclienttests.cpp
  stdafx.cpp
  test_http_client.cpp
  test_utils.cpp
  test_websocket_client.cpp
  url_builder_tests.cpp
  websocket_transport_tests.cpp
  signalr_default_scheduler_tests.cpp
)

if(USE_BEAST)
  list (APPEND SOURCES
    beast_http_client_tests.cpp
    beast_url_target_tests.cpp
    beast_websocket_client_tests.cpp
    loopback_server.cpp
  )
endif()

if(USE_MSGPACK)
  list (APPEND SOURCES
    binary_message_formatter_tests.cpp
    binary_message_parser_tests.cpp
    messagepack_hub_protocol_tests.cpp
  )
endif()

include_directories(
  ../../src/signalrclient
)

# include main library sources for "internals visible to"
list (APPEND SOURCES
  ../../src/signalrclient/callback_manager.cpp
  ../../src/signalrclient/cancellation_token.cpp
  ../../src/signalrclient/cancellation_token_source.cpp
  ../../src/signalrclient/connection_impl.cpp
  ../../src/signalrclient/handshake_protocol.cpp
  ../../src/signalrclient/hub_connection.cpp
  ../../src/signalrclient/hub_connection_builder.cpp
  ../../src/signalrclient/hub_connection_impl.cpp
  ../../src/signalrclient/json_helpers.cpp
  ../../src/signalrclient/json_hub_protocol.cpp
  ../../src/signalrclient/logger.cpp
  ../../src/signalrclient/negotiate.cpp
  ../../src/signalrclient/reconnect_policy.cpp
  ../../src/signalrclient/reconnector.cpp
  ../../src/signalrclient/client_stream_state.cpp
  ../../src/signalrclient/server_stream_state.cpp
  ../../src/signalrclient/signalr_client_config.cpp
  ../../src/signalrclient/signalr_value.cpp
  ../../src/signalrclient/signalr_default_scheduler.cpp
  ../../src/signalrclient/trace_log_writer.cpp
  ../../src/signalrclient/transport.cpp
  ../../src/signalrclient/transport_factory.cpp
  ../../src/signalrclient/url_builder.cpp
  ../../src/signalrclient/websocket_transport.cpp
  ../../third_party_code/cpprestsdk/uri.cpp
  ../../third_party_code/cpprestsdk/uri_builder.cpp
)

if(USE_BEAST)
  list (APPEND SOURCES
    ../../src/signalrclient/beast/asio_runtime.cpp
    ../../src/signalrclient/beast/beast_http_client.cpp
    ../../src/signalrclient/beast/beast_websocket_client.cpp
    ../../src/signalrclient/beast/tls_context.cpp
    ../../src/signalrclient/beast/url_target.cpp
  )
endif()

if(USE_MSGPACK)
  list (APPEND SOURCES
    ../../src/signalrclient/binary_message_formatter.cpp
    ../../src/signalrclient/binary_message_parser.cpp
    ../../src/signalrclient/messagepack_hub_protocol.cpp
  )
endif()

include_directories(
  ../../third_party_code/cpprestsdk
)

add_executable (signalrclienttests ${SOURCES})

set(libraries)

if(USE_MSGPACK)
  target_compile_definitions(signalrclienttests PRIVATE USE_MSGPACK)
  list (APPEND libraries ${MSGPACK_LIB})
endif() # USE_MSGPACK

list (APPEND libraries ${JSONCPP_LIB})

if(USE_BEAST)
  target_compile_definitions(signalrclienttests PRIVATE USE_BEAST)
  list (APPEND libraries Boost::headers OpenSSL::SSL OpenSSL::Crypto Threads::Threads)
endif() # USE_BEAST

list (APPEND libraries gtest)

target_link_libraries(signalrclienttests ${libraries})

add_test(NAME signalrclienttests COMMAND signalrclienttests)
