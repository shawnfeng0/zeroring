add_executable(zeroring_bench benchmark_queues.cpp)

target_link_libraries(zeroring_bench
    PRIVATE
        zeroring
)

