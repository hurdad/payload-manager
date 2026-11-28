# Fuzz targets. Each is built two ways:
#
#   payload_manager_fuzz_<name>_replay  always (with BUILD_TESTING): the target
#     plus a small driver that replays corpus/<name>/, registered with ctest. The
#     seed inputs, and every crash minimised into the corpus, run as regression
#     tests in every build, including the GCC and sanitizer jobs.
#   payload_manager_fuzz_<name>  with PAYLOAD_MANAGER_BUILD_FUZZERS (Clang
#     only): the libFuzzer binary, for the CI fuzz job and for running locally:
#       build/tests/fuzz/payload_manager_fuzz_<name> -max_total_time=60 \
#         tests/fuzz/corpus/<name>

set(_pm_fuzz_targets page_token config parsers)
# The labels target exercises the Postgres labels codec.
if(PAYLOAD_MANAGER_ENABLE_POSTGRES)
  list(APPEND _pm_fuzz_targets labels)
endif()

foreach(name IN LISTS _pm_fuzz_targets)
  set(replay payload_manager_fuzz_${name}_replay)
  add_executable(${replay} fuzz_${name}.cpp replay_main.cpp)
  target_compile_features(${replay} PRIVATE cxx_std_20)
  target_include_directories(${replay} PRIVATE ${PROJECT_SOURCE_DIR})
  target_link_libraries(${replay} PRIVATE payload_manager::internal)
  add_test(NAME ${replay} COMMAND ${replay} ${CMAKE_CURRENT_SOURCE_DIR}/corpus/${name})
  set_tests_properties(${replay} PROPERTIES LABELS "unit;fuzz")

  if(PAYLOAD_MANAGER_BUILD_FUZZERS)
    set(fuzzer payload_manager_fuzz_${name})
    add_executable(${fuzzer} fuzz_${name}.cpp)
    target_compile_features(${fuzzer} PRIVATE cxx_std_20)
    target_include_directories(${fuzzer} PRIVATE ${PROJECT_SOURCE_DIR})
    target_link_libraries(${fuzzer} PRIVATE payload_manager::internal)
    target_link_options(${fuzzer} PRIVATE -fsanitize=fuzzer)
  endif()
endforeach()
