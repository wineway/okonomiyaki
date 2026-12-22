cmake_minimum_required(VERSION 3.30)
project(okonomiyaki VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 26)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_CXX_SCAN_FOR_MODULES OFF)

option(OKONOMIYAKI_BUILD_EXAMPLES "Build examples" ${PROJECT_IS_TOP_LEVEL})
option(OKONOMIYAKI_BUILD_MERCURY_EXAMPLE "Build the Mercury loopback RPC example" OFF)
option(OKONOMIYAKI_BUILD_SPDK_EXAMPLE "Build the SPDK thread message example" OFF)
option(OKONOMIYAKI_BUILD_BENCHMARKS "Build microbenchmarks" OFF)
option(OKONOMIYAKI_ENABLE_SCHEDULER_PREFETCH "Prefetch the next ready node and remote message" OFF)
option(OKONOMIYAKI_ENABLE_COROUTINE_STACK "Record running coroutine stacks on workers" OFF)
option(OKONOMIYAKI_ENABLE_COROUTINE_CALLERS "Save native callers between coroutine frames" OFF)
option(OKONOMIYAKI_BUILD_COROUTINE_PROFILER "Build the standalone eBPF coroutine profiler" OFF)

if(OKONOMIYAKI_ENABLE_COROUTINE_CALLERS)
    set(OKONOMIYAKI_ENABLE_COROUTINE_STACK ON)
endif()

if(OKONOMIYAKI_ENABLE_COROUTINE_STACK OR OKONOMIYAKI_BUILD_COROUTINE_PROFILER)
    if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux" OR
       NOT CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|amd64|AMD64)$" OR NOT CMAKE_SIZEOF_VOID_P EQUAL 8)
        message(FATAL_ERROR "Coroutine profiling requires Linux x86-64")
    endif()
endif()

find_package(Threads REQUIRED)

add_library(okonomiyaki)
add_library(okonomiyaki::okonomiyaki ALIAS okonomiyaki)
target_compile_features(okonomiyaki PUBLIC cxx_std_26)
target_link_libraries(okonomiyaki PUBLIC Threads::Threads)
target_sources(okonomiyaki
    PRIVATE
        src/local_pool_resource.cpp
        src/placement.cpp
        src/scheduler.cpp
        src/shard_resource.cpp
        src/shard_storage.cpp
    PUBLIC
        FILE_SET HEADERS
        BASE_DIRS include
        FILES
            include/okonomiyaki/memory/detail/size_class.hpp
            include/okonomiyaki/memory/local_pool_resource.hpp
            include/okonomiyaki/memory/shard_resource.hpp
            include/okonomiyaki/runtime/detail/frame_stack.hpp
            include/okonomiyaki/runtime/detail/shard_storage.hpp
            include/okonomiyaki/runtime/detail/worker.hpp
            include/okonomiyaki/runtime/fuse.hpp
            include/okonomiyaki/runtime/future.hpp
            include/okonomiyaki/runtime/poller.hpp
            include/okonomiyaki/runtime/scheduler.hpp
            include/okonomiyaki/runtime/spsc_queue.hpp
            include/okonomiyaki/runtime/task.hpp
            include/okonomiyaki/runtime/when_all.hpp
)
target_compile_options(okonomiyaki PRIVATE
    $<$<CXX_COMPILER_ID:GNU,Clang,AppleClang>:-Wall;-Wextra;-Wpedantic;-Wconversion;-Wshadow>
    $<$<CXX_COMPILER_ID:MSVC>:/W4>
)

# Clang can pass an unpadded frame size. Let it supply the alignment too,
# including in application translation units that instantiate task<T>.
if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    include(CheckCXXCompilerFlag)
    check_cxx_compiler_flag("-fcoro-aligned-allocation" OKONOMIYAKI_HAS_CORO_ALIGNMENT)
    if(OKONOMIYAKI_HAS_CORO_ALIGNMENT)
        target_compile_options(okonomiyaki PUBLIC
            $<$<COMPILE_LANG_AND_ID:CXX,Clang,AppleClang>:-fcoro-aligned-allocation>)
        target_compile_definitions(okonomiyaki PUBLIC
            $<$<COMPILE_LANG_AND_ID:CXX,Clang,AppleClang>:OKONOMIYAKI_CLANG_ALIGNED_FRAMES=1>)
    endif()
endif()

if(OKONOMIYAKI_ENABLE_SCHEDULER_PREFETCH)
    include(CheckCXXSourceCompiles)
    check_cxx_source_compiles("int main() { int x = 0; __builtin_prefetch(&x); }"
        OKONOMIYAKI_HAS_BUILTIN_PREFETCH)
    if(NOT OKONOMIYAKI_HAS_BUILTIN_PREFETCH)
        message(FATAL_ERROR "Scheduler prefetch requires __builtin_prefetch")
    endif()
    target_compile_definitions(okonomiyaki PRIVATE OKONOMIYAKI_ENABLE_SCHEDULER_PREFETCH=1)
endif()

if(OKONOMIYAKI_ENABLE_COROUTINE_STACK)
    target_compile_definitions(okonomiyaki PUBLIC OKONOMIYAKI_ENABLE_COROUTINE_STACK=1)
    target_sources(okonomiyaki
        PRIVATE src/coroutine_stack.cpp
        PUBLIC FILE_SET HEADERS FILES include/okonomiyaki/runtime/detail/coroutine_stack.h)
endif()

if(OKONOMIYAKI_ENABLE_COROUTINE_CALLERS)
    # Keep the coroutine factory distinct from the ordinary functions calling
    # it. Symmetric transfers still need sibling-call optimization on GCC.
    target_compile_definitions(okonomiyaki PUBLIC OKONOMIYAKI_ENABLE_COROUTINE_CALLERS=1)
    target_compile_options(okonomiyaki INTERFACE
        $<$<COMPILE_LANG_AND_ID:CXX,GNU,Clang>:-fno-inline;-fno-omit-frame-pointer>
        $<$<COMPILE_LANG_AND_ID:CXX,Clang>:-fno-optimize-sibling-calls>)
endif()

if(OKONOMIYAKI_BUILD_COROUTINE_PROFILER)
    add_subdirectory(tools/coro_profiler)
endif()

if(OKONOMIYAKI_BUILD_EXAMPLES)
    add_executable(okonomiyaki_example examples/shards.cpp)
    target_link_libraries(okonomiyaki_example PRIVATE okonomiyaki::okonomiyaki)
endif()

if(OKONOMIYAKI_BUILD_MERCURY_EXAMPLE OR OKONOMIYAKI_BUILD_SPDK_EXAMPLE)
    find_package(PkgConfig REQUIRED)
endif()

if(OKONOMIYAKI_BUILD_MERCURY_EXAMPLE)
    pkg_check_modules(MERCURY REQUIRED IMPORTED_TARGET mercury)
    add_executable(okonomiyaki_mercury examples/mercury.cpp)
    target_link_libraries(okonomiyaki_mercury PRIVATE okonomiyaki::okonomiyaki PkgConfig::MERCURY)
endif()

if(OKONOMIYAKI_BUILD_SPDK_EXAMPLE)
    pkg_check_modules(SPDK REQUIRED IMPORTED_TARGET spdk_thread spdk_env_dpdk spdk_syslibs)
    add_executable(okonomiyaki_spdk examples/spdk.cpp)
    # DPDK registers drivers (including the ring mempool) in ELF constructors.
    target_link_options(okonomiyaki_spdk PRIVATE "LINKER:--no-as-needed")
    target_link_libraries(okonomiyaki_spdk PRIVATE okonomiyaki::okonomiyaki PkgConfig::SPDK)
endif()

if(OKONOMIYAKI_BUILD_BENCHMARKS)
    add_executable(okonomiyaki_memory benchmarks/memory.cpp)
    target_link_libraries(okonomiyaki_memory PRIVATE okonomiyaki::okonomiyaki)
    add_executable(okonomiyaki_bench benchmarks/runtime.cpp)
    target_link_libraries(okonomiyaki_bench PRIVATE okonomiyaki::okonomiyaki)
    add_executable(okonomiyaki_calls benchmarks/calls.cpp benchmarks/call_steps.cpp)
    set_target_properties(okonomiyaki_calls PROPERTIES INTERPROCEDURAL_OPTIMIZATION OFF)
    target_link_libraries(okonomiyaki_calls PRIVATE okonomiyaki::okonomiyaki)
    add_executable(okonomiyaki_local benchmarks/local.cpp)
    target_link_libraries(okonomiyaki_local PRIVATE okonomiyaki::okonomiyaki)
    add_executable(okonomiyaki_ready benchmarks/ready.cpp)
    target_link_libraries(okonomiyaki_ready PRIVATE okonomiyaki::okonomiyaki)
    add_executable(okonomiyaki_when_all benchmarks/when_all.cpp)
    target_link_libraries(okonomiyaki_when_all PRIVATE okonomiyaki::okonomiyaki)
    add_executable(okonomiyaki_spsc_queue benchmarks/spsc_queue.cpp)
    target_link_libraries(okonomiyaki_spsc_queue PRIVATE okonomiyaki::okonomiyaki)
    add_executable(okonomiyaki_paths benchmarks/paths.cpp)
    target_link_libraries(okonomiyaki_paths PRIVATE okonomiyaki::okonomiyaki)
    add_executable(okonomiyaki_frame_stack benchmarks/frame_stack.cpp)
    target_link_libraries(okonomiyaki_frame_stack PRIVATE okonomiyaki::okonomiyaki)
    add_executable(okonomiyaki_fanout benchmarks/fanout.cpp)
    target_link_libraries(okonomiyaki_fanout PRIVATE okonomiyaki::okonomiyaki)
    add_executable(okonomiyaki_poller benchmarks/poller.cpp)
    target_link_libraries(okonomiyaki_poller PRIVATE okonomiyaki::okonomiyaki)
    add_executable(okonomiyaki_backlog benchmarks/backlog.cpp)
    target_link_libraries(okonomiyaki_backlog PRIVATE okonomiyaki::okonomiyaki)
    if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
        add_executable(okonomiyaki_external benchmarks/external.cpp)
        target_link_libraries(okonomiyaki_external PRIVATE okonomiyaki::okonomiyaki)
        # The comparison driver waits for an external sampler before timing.
        add_executable(okonomiyaki_coro_bench EXCLUDE_FROM_ALL benchmarks/coroutine_stack.cpp)
        target_link_libraries(okonomiyaki_coro_bench PRIVATE okonomiyaki::okonomiyaki)
    endif()
endif()

if(PROJECT_IS_TOP_LEVEL)
    include(CTest)
    if(BUILD_TESTING)
        add_subdirectory(tests)
    endif()

    include(GNUInstallDirs)
    include(CMakePackageConfigHelpers)
    set(package_dir "${CMAKE_INSTALL_LIBDIR}/cmake/okonomiyaki")
    configure_package_config_file(cmake/okonomiyakiConfig.cmake.in
        "${CMAKE_CURRENT_BINARY_DIR}/okonomiyakiConfig.cmake"
        INSTALL_DESTINATION "${package_dir}")
    write_basic_package_version_file(
        "${CMAKE_CURRENT_BINARY_DIR}/okonomiyakiConfigVersion.cmake"
        COMPATIBILITY SameMinorVersion)
    install(TARGETS okonomiyaki EXPORT okonomiyakiTargets FILE_SET HEADERS)
    if(OKONOMIYAKI_BUILD_COROUTINE_PROFILER)
        install(TARGETS okonomiyaki_coro_profiler RUNTIME DESTINATION "${CMAKE_INSTALL_BINDIR}")
    endif()
    install(EXPORT okonomiyakiTargets NAMESPACE okonomiyaki:: DESTINATION "${package_dir}")
    install(FILES
        "${CMAKE_CURRENT_BINARY_DIR}/okonomiyakiConfig.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/okonomiyakiConfigVersion.cmake"
        DESTINATION "${package_dir}")
endif()
