cmake_minimum_required(VERSION 3.16)

project(my_server VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Threads REQUIRED)
include(CTest)

add_executable(my-server
    src/main.cpp
    src/epoll_server.cpp
    src/protocol.cpp
    src/thread_pool.cpp
)

target_include_directories(my-server PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(my-server PRIVATE Threads::Threads)

# 本项目使用的 Linux API：accept4、timerfd、sendfile、O_NOFOLLOW 和
# 64 位文件偏移。_GNU_SOURCE 还能让 accept4 在严格 C++17 模式下可见。
target_compile_definitions(my-server PRIVATE _GNU_SOURCE _FILE_OFFSET_BITS=64)

if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(my-server PRIVATE -Wall -Wextra -Wpedantic)
endif()

if(BUILD_TESTING)
    add_executable(thread_pool_test
        tests/thread_pool_test.cpp
        src/thread_pool.cpp
    )
    target_include_directories(thread_pool_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/include)
    target_link_libraries(thread_pool_test PRIVATE Threads::Threads)
    if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
        target_compile_options(thread_pool_test PRIVATE -Wall -Wextra -Wpedantic)
    endif()
    add_test(NAME thread_pool COMMAND thread_pool_test)
    set_tests_properties(thread_pool PROPERTIES TIMEOUT 15)
endif()
