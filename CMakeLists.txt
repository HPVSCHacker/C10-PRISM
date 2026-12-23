cmake_minimum_required(VERSION 3.16)
project(heartbeat_monitor LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

add_executable(coordinator
    coordinator.cpp
    networking.cpp
)

add_executable(worker
    worker.cpp
    networking.cpp
)
