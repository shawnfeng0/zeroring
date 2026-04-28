cmake_minimum_required(VERSION 3.14)

project(zeroring
    DESCRIPTION "A high-performance lock-free queue library"
    LANGUAGES CXX
)



# Core Settings
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(APPLE AND CMAKE_SYSTEM_PROCESSOR MATCHES "^(arm64|aarch64)$" AND CMAKE_CXX_FLAGS MATCHES "(^| )-m32($| )")
    message(WARNING
        "Detected '-m32' in CMAKE_CXX_FLAGS on macOS arm64. AppleClang does not provide a reliable local 32-bit target here; "
        "the build may still produce arm64 binaries. Verify outputs with 'file' or use a real 32-bit-capable toolchain/sysroot.")
endif()


set(ZERORING_TOP_LEVEL OFF)
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
    set(ZERORING_TOP_LEVEL ON)
endif()


# User options
option(ZERORING_BUILD_TESTS "Build zeroring tests" ${ZERORING_TOP_LEVEL})
option(ZERORING_BUILD_EXAMPLES "Build zeroring examples" ${ZERORING_TOP_LEVEL})
option(ZERORING_BUILD_BENCHMARKS "Build zeroring benchmarks" ${ZERORING_TOP_LEVEL})
option(ZERORING_BUILD_RELACY "Build Relacy model checks" OFF)
option(ZERORING_RELACY_PATCH_MACOS_ARM64_UCONTEXT "Patch Relacy platform backend on macOS arm64 to avoid runtime crashes" ON)
set(ZERORING_RELACY_PATH "" CACHE PATH "Path to Relacy repository root")
set(ZERORING_RELACY_GIT_REPOSITORY "https://github.com/dvyukov/relacy.git" CACHE STRING "Relacy git repository used for auto-fetch")
set(ZERORING_RELACY_GIT_TAG "master" CACHE STRING "Relacy git tag/branch used for auto-fetch")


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

if(ZERORING_BUILD_RELACY)
    set(ZERORING_RELACY_ROOT "${ZERORING_RELACY_PATH}")

    if(NOT EXISTS "${ZERORING_RELACY_ROOT}/relacy/relacy_std.hpp")
        include(FetchContent)
        message(STATUS "ZERORING_RELACY_PATH is empty or invalid, auto-fetching Relacy from ${ZERORING_RELACY_GIT_REPOSITORY} (${ZERORING_RELACY_GIT_TAG})")

        FetchContent_Declare(
            zeroring_relacy_dep
            GIT_REPOSITORY ${ZERORING_RELACY_GIT_REPOSITORY}
            GIT_TAG ${ZERORING_RELACY_GIT_TAG}
            GIT_SHALLOW TRUE
            EXCLUDE_FROM_ALL
        )

        FetchContent_GetProperties(zeroring_relacy_dep)
        if(NOT zeroring_relacy_dep_POPULATED)
            cmake_policy(PUSH)
            if(POLICY CMP0169)
                cmake_policy(SET CMP0169 OLD)
            endif()
            FetchContent_Populate(zeroring_relacy_dep)
            cmake_policy(POP)
        endif()

        set(ZERORING_RELACY_ROOT "${zeroring_relacy_dep_SOURCE_DIR}")
    endif()

    if(NOT EXISTS "${ZERORING_RELACY_ROOT}/relacy/relacy_std.hpp")
        message(FATAL_ERROR "Relacy headers not found. ZERORING_RELACY_PATH='${ZERORING_RELACY_PATH}', resolved root='${ZERORING_RELACY_ROOT}'")
    endif()

    if(APPLE AND CMAKE_SYSTEM_PROCESSOR MATCHES "^(arm64|aarch64)$" AND ZERORING_RELACY_PATCH_MACOS_ARM64_UCONTEXT)
        set(_zr_relacy_platform "${ZERORING_RELACY_ROOT}/relacy/platform.hpp")
        if(EXISTS "${_zr_relacy_platform}")
            file(READ "${_zr_relacy_platform}" _zr_relacy_platform_src)
            string(REGEX REPLACE "#if[ \t]+0([\r\n]+[\r\n]*typedef ucontext_t fiber_t;)"
                                 "#if 1\\1"
                                 _zr_relacy_platform_patched
                                 "${_zr_relacy_platform_src}")
            if(NOT _zr_relacy_platform_patched STREQUAL _zr_relacy_platform_src)
                file(WRITE "${_zr_relacy_platform}" "${_zr_relacy_platform_patched}")
                message(STATUS "Applied macOS arm64 Relacy backend patch: ${_zr_relacy_platform}")
            endif()
        endif()
    endif()

    set(ZERORING_RELACY_PATH "${ZERORING_RELACY_ROOT}" CACHE PATH "Path to Relacy repository root" FORCE)
    add_subdirectory(relacy)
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
