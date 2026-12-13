cmake_minimum_required(VERSION 3.30)
project(okonomiyaki_comparison LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 26)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_CXX_SCAN_FOR_MODULES OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# Keep third-party dependencies and their CMake settings out of the library build.
find_path(BOOST_INCLUDE_DIR boost/asio/co_spawn.hpp REQUIRED)
add_subdirectory(../.. okonomiyaki EXCLUDE_FROM_ALL)

include(FetchContent)
set(LIBCORO_BUILD_TESTS OFF)
set(LIBCORO_BUILD_EXAMPLES OFF)
set(LIBCORO_FEATURE_NETWORKING OFF)
set(LIBCORO_FEATURE_TLS OFF)
set(LIBCORO_EXTERNAL_DEPENDENCIES ON)
FetchContent_Declare(libcoro
    URL https://codeload.github.com/jbaldwin/libcoro/tar.gz/refs/tags/v0.17.0
    URL_HASH SHA256=9cfc46c0ed9b008769eb0552909d20123b785f71c023e99402cd1128703660ee
    EXCLUDE_FROM_ALL)
FetchContent_Declare(concurrencpp
    URL https://codeload.github.com/David-Haim/concurrencpp/tar.gz/refs/tags/v.0.1.7
    URL_HASH SHA256=049f3e83ad1828e0b8b518652de1a3160d5849fdff03d521d0a5af0167338e89
    EXCLUDE_FROM_ALL)
FetchContent_MakeAvailable(libcoro concurrencpp)

add_executable(compare_schedulers main.cpp)
target_include_directories(compare_schedulers SYSTEM PRIVATE "${BOOST_INCLUDE_DIR}")
target_link_libraries(compare_schedulers PRIVATE
    okonomiyaki::okonomiyaki libcoro concurrencpp::concurrencpp)

option(OKONOMIYAKI_COMPARE_SEASTAR "Build the standalone Seastar benchmark" OFF)
if(OKONOMIYAKI_COMPARE_SEASTAR)
    # Match the standard of the packaged Seastar library. Keep its allocator,
    # reactor and compile definitions out of the other executables.
    block()
        set(CMAKE_CXX_STANDARD 23)
        find_package(Threads REQUIRED)
        find_package(Seastar CONFIG REQUIRED)
        add_executable(compare_seastar seastar.cpp)
        target_link_libraries(compare_seastar PRIVATE Seastar::seastar)
    endblock()
endif()
