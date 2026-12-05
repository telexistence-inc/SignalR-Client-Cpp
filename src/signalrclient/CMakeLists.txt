set (SOURCES
  callback_manager.cpp
  cancellation_token.cpp
  cancellation_token_source.cpp
  connection_impl.cpp
  handshake_protocol.cpp
  hub_connection.cpp
  hub_connection_builder.cpp
  hub_connection_impl.cpp
  json_helpers.cpp
  json_hub_protocol.cpp
  logger.cpp
  negotiate.cpp
  reconnect_policy.cpp
  reconnector.cpp
  client_stream_state.cpp
  server_stream_state.cpp
  signalr_client_config.cpp
  signalr_value.cpp
  stdafx.cpp
  trace_log_writer.cpp
  transport.cpp
  transport_factory.cpp
  url_builder.cpp
  websocket_transport.cpp
  signalr_default_scheduler.cpp
  ../../third_party_code/cpprestsdk/uri.cpp
  ../../third_party_code/cpprestsdk/uri_builder.cpp
)

if(USE_BEAST)
  list (APPEND SOURCES
    beast/asio_runtime.cpp
    beast/beast_http_client.cpp
    beast/beast_websocket_client.cpp
    beast/tls_context.cpp
    beast/url_target.cpp
  )
endif()

if(USE_MSGPACK)
  list (APPEND SOURCES
    binary_message_formatter.cpp
    binary_message_parser.cpp
    messagepack_hub_protocol.cpp
  )
endif()

include_directories(
  ../../third_party_code/cpprestsdk
)

add_library (microsoft-signalr ${SOURCES})

# Bump SOVERSION whenever the public API or a public class layout changes incompatibly.
set_target_properties(microsoft-signalr PROPERTIES VERSION ${PROJECT_VERSION} SOVERSION 1)

target_include_directories(microsoft-signalr PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_compile_definitions(microsoft-signalr PRIVATE SIGNALR_CLIENT_VERSION="${PROJECT_VERSION}")
if(USE_BEAST)
  target_compile_definitions(microsoft-signalr PRIVATE USE_BEAST)
endif()
# The public headers change the API with this, so consumers must see it too.
if(USE_MSGPACK)
  target_compile_definitions(microsoft-signalr PUBLIC USE_MSGPACK)
endif()

if(CMAKE_CXX_COMPILER_ID MATCHES "MSVC")
    if(WERROR)
        target_compile_options(microsoft-signalr PRIVATE /WX)
    endif()
    if(WALL)
        target_compile_options(microsoft-signalr PRIVATE /Wall)
    endif()
    target_compile_options(microsoft-signalr PRIVATE
        /wd4820 # padding added after data member
        /wd4514 # unreferenced inline function removed
        /wd5045 # compiler will insert Spectre mitigation if /Qspectre switch is added
        /wd4464 # relative include paths
        /wd4711 # function 'x' selected for automatic inline expansion
        /wd4710 # function not inlined
        /experimental:external /external:anglebrackets /external:templates- /external:W0
        # /GR- # do not disable run-time type information, it can be needed by libraries we depend on, like boost
        /guard:cf # enable control-flow guard
        /EHa # enable C++ EH (w/ SEH exceptions)
    )
else()
    if(WERROR)
        target_compile_options(microsoft-signalr PRIVATE -Werror)
    endif()
    if(WALL)
        target_compile_options(microsoft-signalr PRIVATE -Wall)
    endif()

    target_compile_options(microsoft-signalr PRIVATE -Wextra -Wpedantic -Wno-unknown-pragmas)
endif()

target_link_libraries(microsoft-signalr PUBLIC ${JSONCPP_LIB})

if(USE_BEAST)
  # Private: no public header includes Boost or OpenSSL.
  target_link_libraries(microsoft-signalr
    PRIVATE Boost::headers OpenSSL::SSL OpenSSL::Crypto Threads::Threads
  )
endif() # USE_BEAST

if(USE_MSGPACK)
  target_link_libraries(microsoft-signalr
    PRIVATE ${MSGPACK_LIB}
  )
endif() # USE_MSGPACK

include(GNUInstallDirs)

install(TARGETS microsoft-signalr
  # Creates the microsoft-signalr-targets.cmake file which allows find_package() to work
  EXPORT microsoft-signalr-targets
  RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
  LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
  ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
)

# Create the microsoft-signalr-config.cmake with resolved values for variables used to build
configure_file(microsoft-signalr-config.in.cmake "${CMAKE_CURRENT_BINARY_DIR}/microsoft-signalr-config.cmake" @ONLY)

install(
  FILES ${CMAKE_CURRENT_BINARY_DIR}/microsoft-signalr-config.cmake
  DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/microsoft-signalr
)

install(EXPORT microsoft-signalr-targets
  FILE microsoft-signalr-targets.cmake
  NAMESPACE microsoft-signalr::
  DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/microsoft-signalr
)