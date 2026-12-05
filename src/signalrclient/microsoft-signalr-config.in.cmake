include(CMakeFindDependencyMacro)

if(@USE_CPPRESTSDK@)
  find_dependency(cpprestsdk)
  if(UNIX AND NOT APPLE)
    find_dependency(OpenSSL)
  endif()
endif()

find_dependency(jsoncpp)

include("${CMAKE_CURRENT_LIST_DIR}/microsoft-signalr-targets.cmake")
