cmake_minimum_required(VERSION 3.20)

# Shared helper for consistent test registration + labeling.
function(payload_manager_register_test target labels)
  add_test(NAME ${target} COMMAND ${target})
  set_tests_properties(${target} PROPERTIES LABELS "${labels}")
endfunction()

add_subdirectory(unit)
add_subdirectory(integration)
add_subdirectory(benchmarks)
add_subdirectory(fuzz)

# Runs the two shipped binaries against each other. Only when both are built:
# a client-only or service-only build has nothing to drive or nothing to drive
# it with.
if(TARGET payload-manager AND TARGET payloadctl)
  add_test(NAME payload_manager_cli_smoke
           COMMAND bash ${CMAKE_CURRENT_SOURCE_DIR}/cli/cli_smoke_test.sh
                   $<TARGET_FILE:payload-manager> $<TARGET_FILE:payloadctl>)
  set_tests_properties(payload_manager_cli_smoke PROPERTIES LABELS "cli;unit" TIMEOUT 120)
endif()
