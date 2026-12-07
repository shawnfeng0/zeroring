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
  cmake_policy(PUSH)
  if(POLICY CMP0169)
    cmake_policy(SET CMP0169 OLD)
  endif()
  FetchContent_Populate(moodycamel_concurrentqueue)
  cmake_policy(POP)
endif()

add_executable(zeroring_bench benchmark_queues.cpp)

target_link_libraries(zeroring_bench
    PRIVATE
        zeroring
)
target_include_directories(zeroring_bench SYSTEM PRIVATE ${rigtorp_mpmc_SOURCE_DIR}/include)
target_include_directories(zeroring_bench SYSTEM PRIVATE ${moodycamel_concurrentqueue_SOURCE_DIR})

add_executable(spsc_wait_strategy_compare spsc_wait_strategy_compare.cpp)
target_link_libraries(spsc_wait_strategy_compare PRIVATE zeroring)

add_executable(producer_claim_compare producer_claim_compare.cpp)
target_link_libraries(producer_claim_compare PRIVATE zeroring)

add_executable(logging_compare logging_compare.cpp)
target_link_libraries(logging_compare PRIVATE zeroring)

add_executable(logging_variable_compare logging_variable_compare.cpp)
target_link_libraries(logging_variable_compare PRIVATE zeroring)

add_executable(spsc_optimizer_bench spsc_optimizer_bench.cpp)
target_link_libraries(spsc_optimizer_bench PRIVATE zeroring)

add_executable(mpsc_logging_bench mpsc_logging_bench.cpp)
target_link_libraries(mpsc_logging_bench PRIVATE zeroring)
target_include_directories(mpsc_logging_bench SYSTEM PRIVATE ${rigtorp_mpmc_SOURCE_DIR}/include)
target_include_directories(mpsc_logging_bench SYSTEM PRIVATE ${moodycamel_concurrentqueue_SOURCE_DIR})

add_executable(scenario_selection_bench scenario_selection_bench.cpp)
target_link_libraries(scenario_selection_bench PRIVATE zeroring)

if(UNIX)
  add_executable(shm_ipc_bench shm_ipc_bench.cpp)
  target_link_libraries(shm_ipc_bench PRIVATE zeroring)
  if(NOT APPLE)
    target_link_libraries(shm_ipc_bench PRIVATE rt)
  endif()
endif()

