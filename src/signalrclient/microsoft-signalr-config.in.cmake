include(CMakeFindDependencyMacro)

find_dependency(jsoncpp)

# A static library also exports its private link dependencies.
if(NOT @BUILD_SHARED_LIBS@ AND @USE_BEAST@)
  find_dependency(Boost)
  find_dependency(OpenSSL)
  find_dependency(Threads)
endif()

include("${CMAKE_CURRENT_LIST_DIR}/microsoft-signalr-targets.cmake")
