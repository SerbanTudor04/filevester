cmake_minimum_required(VERSION 3.10)
project(filevester)

# Reverted to C++17 for AppleClang compatibility
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Add the include directory so headers can be found
include_directories(include)

# Find Threads (required for std::thread)
find_package(Threads REQUIRED)

# Create the protocol library
add_library(filevester_protocol src/node.cpp src/protocol.cpp
        src/compressor.cpp
        src/compressor.h)
target_link_libraries(filevester_protocol Threads::Threads)

# Create the executable
add_executable(filevester src/main.cpp)
target_link_libraries(filevester filevester_protocol)