# Find all demonstration examples in the current directory
file(GLOB EXAMPLE_SOURCES "*.cc" "*.cpp")
# Process each file to become a standalone example application module
foreach(EXAMPLE_SOURCE IN LISTS EXAMPLE_SOURCES)
    # Extract the script name without extension to use as target name
    get_filename_component(EXAMPLE_NAME ${EXAMPLE_SOURCE} NAME_WE)
    add_executable(${EXAMPLE_NAME} ${EXAMPLE_SOURCE})
    # Just inherit our interface queue headers dependency
    target_link_libraries(${EXAMPLE_NAME} 
        PRIVATE 
            zeroring
    )
    if(UNIX AND NOT APPLE)
        target_link_libraries(${EXAMPLE_NAME} PRIVATE rt)
    endif()
    if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
        target_compile_options(${EXAMPLE_NAME} PRIVATE -Wall -Wextra -Wpedantic -Wshadow -Wconversion)
    endif()
endforeach()
