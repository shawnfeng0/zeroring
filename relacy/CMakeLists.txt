add_executable(zeroring_relacy_models
    relacy_queue_models.cpp
)

target_compile_features(zeroring_relacy_models PRIVATE cxx_std_20)
target_compile_definitions(zeroring_relacy_models PRIVATE ZERORING_RELACY_MODE=1)

target_include_directories(zeroring_relacy_models PRIVATE
    "${ZERORING_RELACY_PATH}/relacy/fakestd"
    "${ZERORING_RELACY_PATH}"
    "${CMAKE_CURRENT_SOURCE_DIR}/../include"
)

add_test(NAME zeroring_relacy_models_smoke COMMAND zeroring_relacy_models --mode=smoke)
set_tests_properties(zeroring_relacy_models_smoke PROPERTIES TIMEOUT 90)

add_test(NAME zeroring_relacy_varslot_protocol_fast COMMAND zeroring_relacy_models --mode=lockfree-fast)
set_tests_properties(zeroring_relacy_varslot_protocol_fast PROPERTIES TIMEOUT 30)

add_test(NAME zeroring_relacy_models_strict COMMAND zeroring_relacy_models --mode=strict)
set_tests_properties(zeroring_relacy_models_strict PROPERTIES TIMEOUT 180)

