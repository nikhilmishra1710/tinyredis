cmake_minimum_required(VERSION 3.13)

project(redis-starter-cpp)

file(GLOB_RECURSE SOURCE_FILES src/*.cpp)
file(GLOB_RECURSE LIB_SOURCE_FILES src/*.cpp)
list(FILTER LIB_SOURCE_FILES EXCLUDE REGEX ".*main\\.cpp$")

set(CMAKE_CXX_STANDARD 23)
set(THREADS_PREFER_PTHREAD_FLAG ON)

# Coverage support
option(ENABLE_COVERAGE "Enable code coverage" OFF)
if(ENABLE_COVERAGE)
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} --coverage -fprofile-arcs -ftest-coverage")
    set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} --coverage")
    find_package(GCOVR REQUIRED)
endif()

find_package(Threads REQUIRED)
find_package(OpenSSL REQUIRED)
# Use standalone ASIO include path from vcpkg
include_directories($ENV{VCPKG_ROOT}/installed/x64-linux/include)

add_executable(redis ${SOURCE_FILES})
target_link_libraries(redis PRIVATE Threads::Threads OpenSSL::Crypto OpenSSL::SSL)

# Testing
enable_testing()
find_package(GTest REQUIRED)
add_subdirectory(tests)
