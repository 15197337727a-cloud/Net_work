cmake_minimum_required(VERSION 3.16)

project(day03_mini_reactor LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

add_executable(mini_reactor_echo
    observability/src/main.cpp
    observability/src/EventLoop.cpp
    src/Channel.cpp
    src/Acceptor.cpp
    observability/src/TcpConnection.cpp
    src/TcpServer.cpp
    src/Buffer.cpp
    observability/src/Metrics.cpp
)

target_include_directories(mini_reactor_echo PRIVATE
    src
    observability/src
)

target_compile_options(mini_reactor_echo PRIVATE
    -Wall
    -Wextra
    -Wpedantic
)
