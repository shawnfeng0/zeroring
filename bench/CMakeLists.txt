include(FetchContent)

FetchContent_Declare(
  rigtorp_mpmc
  GIT_REPOSITORY https://github.com/rigtorp/MPMCQueue.git
  GIT_TAG        master
)

FetchContent_Declare(
  moodycamel_concurrentqueue
  GIT_REPOSITORY https://github.com/cameron314/concurrentqueue.git
  GIT_TAG        master
)

FetchContent_MakeAvailable(rigtorp_mpmc)
FetchContent_GetProperties(rigtorp_mpmc)
FetchContent_GetProperties(moodycamel_concurrentqueue)
if(NOT moodycamel_concurrentqueue_POPULATED)
  FetchContent_Populate(moodycamel_concurrentqueue)
endif()

add_executable(zeroring_bench benchmark_queues.cpp)

target_link_libraries(zeroring_bench
    PRIVATE
        zeroring
)
target_include_directories(zeroring_bench PRIVATE ${rigtorp_mpmc_SOURCE_DIR}/include)
target_include_directories(zeroring_bench PRIVATE ${moodycamel_concurrentqueue_SOURCE_DIR})
add_executable(slotmq_microbench slotmq_microbench.cpp)
target_link_libraries(slotmq_microbench PRIVATE zeroring)
target_include_directories(slotmq_microbench PRIVATE ${rigtorp_mpmc_SOURCE_DIR}/include)

add_executable(slotmq_wrap_compare slotmq_wrap_compare.cpp)
target_link_libraries(slotmq_wrap_compare PRIVATE zeroring)

add_executable(slotmq_notify_compare slotmq_notify_compare.cpp)
target_link_libraries(slotmq_notify_compare PRIVATE zeroring)

add_executable(spsc_wait_strategy_compare spsc_wait_strategy_compare.cpp)
target_link_libraries(spsc_wait_strategy_compare PRIVATE zeroring)

add_executable(varslot_compare varslot_compare.cpp)
target_link_libraries(varslot_compare PRIVATE zeroring)

add_executable(producer_claim_compare producer_claim_compare.cpp)
target_link_libraries(producer_claim_compare PRIVATE zeroring)

add_executable(logging_compare logging_compare.cpp)
target_link_libraries(logging_compare PRIVATE zeroring)

add_executable(logging_variable_compare logging_variable_compare.cpp)
target_link_libraries(logging_variable_compare PRIVATE zeroring)

add_executable(v3_spsc_optimizer_bench v3_spsc_optimizer_bench.cpp)
target_link_libraries(v3_spsc_optimizer_bench PRIVATE zeroring)

add_executable(v3_mpmc_adapter_compare v3_mpmc_adapter_compare.cpp)
target_link_libraries(v3_mpmc_adapter_compare PRIVATE zeroring)

