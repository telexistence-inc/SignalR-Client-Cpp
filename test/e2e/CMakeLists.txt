# End-to-end tests against the ASP.NET Core hub in server/. They only use the public API and skip
# unless SIGNALR_TEST_URL points at a running server (see eng/ci/build-and-test.sh).
add_executable(signalrclient_e2e_tests
  connection_tests.cpp
  reconnect_tests.cpp
  server_stream_tests.cpp
  stream_tests.cpp
)

target_link_libraries(signalrclient_e2e_tests PRIVATE microsoft-signalr gtest_main)

add_test(NAME signalrclient_e2e_tests COMMAND signalrclient_e2e_tests)
