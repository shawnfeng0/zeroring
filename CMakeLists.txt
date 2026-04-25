cmake_minimum_required(VERSION 3.14)

project(zeroring
    DESCRIPTION "A high-performance lock-free queue library"
    LANGUAGES CXX
)



# Core Settings
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)


set(ZERORING_TOP_LEVEL OFF)
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
    set(ZERORING_TOP_LEVEL ON)
endif()


# User options
option(ZERORING_BUILD_TESTS "Build zeroring tests" ${ZERORING_TOP_LEVEL})
option(ZERORING_BUILD_EXAMPLES "Build zeroring examples" ${ZERORING_TOP_LEVEL})
option(ZERORING_BUILD_BENCHMARKS "Build zeroring benchmarks" ${ZERORING_TOP_LEVEL})


# Library Target (Header-only library)
add_library(zeroring INTERFACE)
add_library(zeroring::zeroring ALIAS zeroring)

target_include_directories(zeroring INTERFACE
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:include>
)


# Testing
if(ZERORING_BUILD_TESTS)
    enable_testing()
    
    # Retrieve GoogleTest dependency locally
    include(FetchContent)
    FetchContent_Declare(
        googletest
        URL https://github.com/google/googletest/archive/refs/tags/v1.14.0.tar.gz
        EXCLUDE_FROM_ALL
        DOWNLOAD_EXTRACT_TIMESTAMP TRUE
    )
    
    # Prevent overriding parent project's linker settings on Windows
    set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
    
    # Disable GoogleTest installation and testing to hide its targets
    set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
    set(BUILD_GMOCK OFF CACHE BOOL "" FORCE)
    
    FetchContent_MakeAvailable(googletest)

    add_subdirectory(tests)
endif()


# Examples
if(ZERORING_BUILD_EXAMPLES)
    add_subdirectory(examples)
endif()

if(ZERORING_BUILD_BENCHMARKS)
    add_subdirectory(bench)
endif()

# Installation rules
include(GNUInstallDirs)
include(CMakePackageConfigHelpers)

set(ZERORING_INSTALL_CMAKEDIR "${CMAKE_INSTALL_LIBDIR}/cmake/zeroring" CACHE PATH "Installation directory for CMake package config files")

# Install the headers
install(
    DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}/include/zeroring"
    DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}"
    FILES_MATCHING PATTERN "*.h" PATTERN "*.hpp"
)

# Install the target
install(
    TARGETS zeroring
    EXPORT zeroringTargets
)

# Install export configuration
install(
    EXPORT zeroringTargets
    FILE zeroringTargets.cmake
    NAMESPACE zeroring::
    DESTINATION "${ZERORING_INSTALL_CMAKEDIR}"
)

# Generate and install package config file
configure_package_config_file(
    "${CMAKE_CURRENT_SOURCE_DIR}/cmake/zeroringConfig.cmake.in"
    "${CMAKE_CURRENT_BINARY_DIR}/zeroringConfig.cmake"
    INSTALL_DESTINATION "${ZERORING_INSTALL_CMAKEDIR}"
)

# Generate version file
write_basic_package_version_file(
    "${CMAKE_CURRENT_BINARY_DIR}/zeroringConfigVersion.cmake"
    VERSION 1.0.0
    COMPATIBILITY SameMajorVersion
)

install(
    FILES
        "${CMAKE_CURRENT_BINARY_DIR}/zeroringConfig.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/zeroringConfigVersion.cmake"
    DESTINATION "${ZERORING_INSTALL_CMAKEDIR}"
)
