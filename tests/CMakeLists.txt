include(GoogleTest)

# Find all test source files in the current directory
file(GLOB TEST_SOURCES CONFIGURE_DEPENDS "*.cc" "*.cpp")
list(APPEND TEST_SOURCES mpmc_slot_ring_test.cc)
list(REMOVE_DUPLICATES TEST_SOURCES)

# Create a single executable for all test files found
set(TEST_TARGET zeroring_tests)
add_executable(${TEST_TARGET} ${TEST_SOURCES})

# Link test with core zeroring interface rules and googletest
target_link_libraries(${TEST_TARGET} 
    PRIVATE 
        zeroring 
        GTest::gtest_main
)

# Automatically register GTest tests into CTest
gtest_discover_tests(${TEST_TARGET})
