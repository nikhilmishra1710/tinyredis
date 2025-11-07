cmake_minimum_required(VERSION 3.13)

project(redis-starter-cpp)

file(GLOB_RECURSE SOURCE_FILES src/*.cpp)

set(CMAKE_CXX_STANDARD 23)
set(THREADS_PREFER_PTHREAD_FLAG ON)

find_package(Threads REQUIRED)
find_package(OpenSSL REQUIRED)
# Use standalone ASIO include path from vcpkg
include_directories($ENV{VCPKG_ROOT}/installed/x64-linux/include)

add_executable(redis ${SOURCE_FILES})
target_link_libraries(redis PRIVATE Threads::Threads OpenSSL::Crypto OpenSSL::SSL)
