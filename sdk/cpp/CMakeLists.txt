cmake_minimum_required(VERSION 3.25)
project(NexVoxNativeSDK LANGUAGES CXX)

if(CMAKE_SOURCE_DIR STREQUAL CMAKE_BINARY_DIR)
  message(FATAL_ERROR "Use a separate private build directory.")
endif()

set(NEXVOX_NLOHMANN_INCLUDE "" CACHE PATH "Owner-supplied include directory for nlohmann/json 3.12.0")
if(NOT IS_ABSOLUTE "${NEXVOX_NLOHMANN_INCLUDE}" OR
   NOT EXISTS "${NEXVOX_NLOHMANN_INCLUDE}/nlohmann/json.hpp")
  message(FATAL_ERROR "Select an absolute include directory with nlohmann/json.hpp.")
endif()
file(SHA256 "${NEXVOX_NLOHMANN_INCLUDE}/nlohmann/json.hpp" NEXVOX_HEADER_SHA256)
if(NOT NEXVOX_HEADER_SHA256 STREQUAL "aaf127c04cb31c406e5b04a63f1ae89369fccde6d8fa7cdda1ed4f32dfc5de63")
  message(FATAL_ERROR "The nlohmann/json.hpp digest does not match the pinned release.")
endif()

find_package(CURL 7.85 REQUIRED)

add_library(nexvox_rest STATIC src/rest_client.cpp)
target_include_directories(nexvox_rest PUBLIC include)
target_include_directories(nexvox_rest SYSTEM PRIVATE "${NEXVOX_NLOHMANN_INCLUDE}")
target_compile_features(nexvox_rest PUBLIC cxx_std_20)
target_link_libraries(nexvox_rest PRIVATE CURL::libcurl)

function(nexvox_native_warnings target)
  set_target_properties("${target}" PROPERTIES CXX_EXTENSIONS OFF)
  if(MSVC)
    target_compile_options("${target}" PRIVATE /W4 /WX /utf-8)
  elseif(CMAKE_CXX_COMPILER_ID MATCHES "^(GNU|Clang|AppleClang)$")
    target_compile_options("${target}" PRIVATE -Wall -Wextra -Wpedantic -Werror)
  else()
    message(FATAL_ERROR "Use a qualified GCC, Clang, or MSVC-compatible compiler.")
  endif()
endfunction()
nexvox_native_warnings(nexvox_rest)

include(CTest)
if(BUILD_TESTING)
  find_package(Python3 3.9 REQUIRED COMPONENTS Interpreter)
  add_executable(nexvox_rest_smoke tests/smoke.cpp)
  target_link_libraries(nexvox_rest_smoke PRIVATE nexvox_rest)
  nexvox_native_warnings(nexvox_rest_smoke)
  add_test(NAME nexvox_rest_loopback
    COMMAND "${Python3_EXECUTABLE}" -I -B "${CMAKE_CURRENT_SOURCE_DIR}/tests/fixture.py"
            "$<TARGET_FILE:nexvox_rest_smoke>")
  set_tests_properties(nexvox_rest_loopback PROPERTIES TIMEOUT 25)
endif()
