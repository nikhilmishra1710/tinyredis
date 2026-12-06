# Unit tests
file(GLOB UNIT_TEST_SOURCES unit/*.cpp)
add_executable(unit_tests ${UNIT_TEST_SOURCES})
target_link_libraries(unit_tests PRIVATE GTest::GTest GTest::Main)
target_include_directories(unit_tests PRIVATE ${CMAKE_SOURCE_DIR}/src/include)
# Link against the library source files (without main.cpp)
target_sources(unit_tests PRIVATE ${LIB_SOURCE_FILES})
target_link_libraries(unit_tests PRIVATE Threads::Threads OpenSSL::Crypto OpenSSL::SSL)
add_test(NAME unit_tests COMMAND unit_tests)

# Integration tests - need to link against the redis server components
file(GLOB INTEGRATION_TEST_SOURCES integration/*.cpp)
add_executable(integration_tests ${INTEGRATION_TEST_SOURCES})
target_link_libraries(integration_tests PRIVATE GTest::GTest GTest::Main)
target_include_directories(integration_tests PRIVATE ${CMAKE_SOURCE_DIR}/src/include)
# Link against the library source files (without main.cpp)
target_sources(integration_tests PRIVATE ${LIB_SOURCE_FILES})
target_link_libraries(integration_tests PRIVATE Threads::Threads OpenSSL::Crypto OpenSSL::SSL)
# Run integration tests sequentially to avoid port conflicts
add_test(NAME integration_tests COMMAND integration_tests --gtest_parallel=1)
# Run integration tests sequentially to avoid port conflicts
set_tests_properties(integration_tests PROPERTIES RUN_SERIAL ON)