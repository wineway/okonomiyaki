find_package(PkgConfig REQUIRED)
pkg_check_modules(LIBBPF REQUIRED IMPORTED_TARGET libbpf>=1.0)
pkg_check_modules(LIBDW REQUIRED IMPORTED_TARGET libdw libelf)
find_program(OKONOMIYAKI_BPF_CLANG
    NAMES clang-23 clang-22 clang-21 clang-20 clang-19 clang-18 clang-17 clang-16 clang-15 clang-14 clang
    REQUIRED)
find_program(OKONOMIYAKI_BPFTOOL bpftool REQUIRED)

set(bpf_object "${CMAKE_CURRENT_BINARY_DIR}/coroutine.bpf.o")
set(skeleton "${CMAKE_CURRENT_BINARY_DIR}/coroutine.skel.h")
add_custom_command(
    OUTPUT "${bpf_object}"
    COMMAND "${OKONOMIYAKI_BPF_CLANG}" -target bpfel -O2 -g -Wall -Werror
            -I${PROJECT_SOURCE_DIR}/include -idirafter /usr/include/${CMAKE_LIBRARY_ARCHITECTURE}
            ${LIBBPF_CFLAGS} -MD -MF "${bpf_object}.d"
            -c "${CMAKE_CURRENT_SOURCE_DIR}/coroutine.bpf.c" -o "${bpf_object}"
    DEPENDS coroutine.bpf.c
    DEPFILE "${bpf_object}.d"
    VERBATIM)
add_custom_command(
    OUTPUT "${skeleton}"
    COMMAND "${OKONOMIYAKI_BPFTOOL}" gen skeleton "${bpf_object}" > "${skeleton}"
    DEPENDS "${bpf_object}"
    VERBATIM)

add_executable(okonomiyaki_coro_profiler main.cpp native_stack.cpp perf_data.cpp "${skeleton}")
target_include_directories(okonomiyaki_coro_profiler PRIVATE "${PROJECT_SOURCE_DIR}/include")
target_include_directories(okonomiyaki_coro_profiler SYSTEM PRIVATE "${CMAKE_CURRENT_BINARY_DIR}")
target_link_libraries(okonomiyaki_coro_profiler PRIVATE PkgConfig::LIBBPF PkgConfig::LIBDW)
target_compile_options(okonomiyaki_coro_profiler PRIVATE
    $<$<CXX_COMPILER_ID:GNU,Clang>:-Wall;-Wextra;-Wpedantic;-Wconversion;-Wshadow>)
set_target_properties(okonomiyaki_coro_profiler PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${PROJECT_BINARY_DIR}")
