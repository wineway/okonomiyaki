set(components memory arena frame_stack runtime concurrency future fuse spsc_queue spsc_batch when_all shards transport local budgets ingress batch poller)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    list(APPEND components worker_heap)
endif()
if(OKONOMIYAKI_ENABLE_COROUTINE_STACK)
    list(APPEND components coroutine_stack)
endif()

foreach(component IN LISTS components)
    add_executable(okonomiyaki_${component}_test ${component}.cpp)
    target_link_libraries(okonomiyaki_${component}_test PRIVATE okonomiyaki::okonomiyaki)
    add_test(NAME ${component} COMMAND okonomiyaki_${component}_test)
    set_tests_properties(${component} PROPERTIES TIMEOUT 30)
endforeach()

# Each invalid lifetime terminates its own process. The test arms its expected
# failure handler only after the required frames are live.
add_executable(okonomiyaki_frame_order_test frame_order.cpp)
target_link_libraries(okonomiyaki_frame_order_test PRIVATE okonomiyaki::okonomiyaki)
foreach(case IN ITEMS order root_order group_order vector_order escape foreign cross_thread)
    add_test(NAME frame_stack_${case} COMMAND okonomiyaki_frame_order_test ${case})
    set_tests_properties(frame_stack_${case} PROPERTIES TIMEOUT 30)
endforeach()

foreach(backend IN ITEMS mercury spdk)
    if(TARGET okonomiyaki_${backend})
        add_test(NAME poller_${backend} COMMAND okonomiyaki_${backend})
        set_tests_properties(poller_${backend} PROPERTIES TIMEOUT 30 LABELS integration)
    endif()
endforeach()

if(OKONOMIYAKI_ENABLE_COROUTINE_STACK AND TARGET okonomiyaki_coro_profiler)
    find_package(Python3 QUIET COMPONENTS Interpreter)
    if(Python3_Interpreter_FOUND AND CMAKE_NM AND CMAKE_STRIP)
        add_executable(okonomiyaki_coro_target coroutine_profiler.cpp)
        target_link_libraries(okonomiyaki_coro_target PRIVATE okonomiyaki::okonomiyaki)
        add_test(NAME coroutine_profiler
            COMMAND "${Python3_EXECUTABLE}" "${CMAKE_CURRENT_SOURCE_DIR}/coroutine_profiler.py"
                    $<TARGET_FILE:okonomiyaki_coro_profiler> $<TARGET_FILE:okonomiyaki_coro_target>
                    "${CMAKE_NM}" "${CMAKE_STRIP}"
                    $<$<BOOL:${OKONOMIYAKI_ENABLE_COROUTINE_CALLERS}>:--callers>)
        set_tests_properties(coroutine_profiler PROPERTIES LABELS integration TIMEOUT 30
                             SKIP_RETURN_CODE 77)
    endif()
endif()
