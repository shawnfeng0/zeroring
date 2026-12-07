include(GoogleTest)

# Find all test source files in the current directory
file(GLOB TEST_SOURCES CONFIGURE_DEPENDS "*.cc" "*.cpp")

# Create a single executable for all test files found
set(TEST_TARGET zeroring_tests)
add_executable(${TEST_TARGET} ${TEST_SOURCES})

# Link test with core zeroring interface rules and googletest
target_link_libraries(${TEST_TARGET} 
    PRIVATE 
        zeroring 
        GTest::gtest_main
)
if(UNIX AND NOT APPLE)
    target_link_libraries(${TEST_TARGET} PRIVATE rt)
endif()
target_compile_definitions(${TEST_TARGET} PRIVATE ZERORING_ENABLE_TEST_HOOKS=1)

# Automatically register GTest tests into CTest
gtest_discover_tests(${TEST_TARGET} DISCOVERY_TIMEOUT 30)
