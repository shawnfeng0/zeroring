# Coverage-guided LibFuzzer targets (requires Clang with libFuzzer).
if(NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    message(FATAL_ERROR "ZERORING_BUILD_FUZZERS=ON requires Clang with -fsanitize=fuzzer")
endif()

function(zeroring_add_fuzzer target_name source_file)
    add_executable(${target_name} ${source_file})
    target_link_libraries(${target_name} PRIVATE zeroring)
    target_compile_options(${target_name} PRIVATE
        -fsanitize=fuzzer,address,undefined
        -fno-omit-frame-pointer
        -fno-sanitize-recover=all
        -Wall -Wextra
    )
    target_link_options(${target_name} PRIVATE
        -fsanitize=fuzzer,address,undefined
    )
endfunction()

zeroring_add_fuzzer(shm_corruption_fuzzer shm_corruption_fuzzer.cpp)
zeroring_add_fuzzer(var_ring_ops_fuzzer var_ring_ops_fuzzer.cpp)
