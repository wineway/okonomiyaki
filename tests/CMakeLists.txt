set(components memory arena runtime concurrency future when_all shards transport local budgets ingress batch poller)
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
