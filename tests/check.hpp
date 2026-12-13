#pragma once

#include <cstdlib>
#include <iostream>

// Keep checks active in Release too.
#define CHECK(expression)                                                                          \
    do {                                                                                           \
        if (!(expression)) {                                                                       \
            std::cerr << __FILE__ << ':' << __LINE__ << " failed: " #expression << '\n';           \
            std::abort();                                                                          \
        }                                                                                          \
    } while (false)

template <class Error, class Function>
void expect_throw(Function function) {
    try {
        function();
    } catch (const Error&) {
        return;
    }
    CHECK(false && "missing expected exception");
}
