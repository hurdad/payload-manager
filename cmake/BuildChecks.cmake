# Sanitizers, hardening and warnings, as options so CI and the images ask for
# them by name rather than splicing flags into CMAKE_CXX_FLAGS.
#
#   PAYLOAD_MANAGER_SANITIZE         "" | address,undefined | thread
#   PAYLOAD_MANAGER_HARDENING        ON: stack protector, stack-clash, CET,
#                                    _FORTIFY_SOURCE=3, PIE, full RELRO, BIND_NOW,
#                                    non-executable stack
#   PAYLOAD_MANAGER_WARNINGS         ON: the warning set below, on our own code only
#   PAYLOAD_MANAGER_WARNINGS_AS_ERRORS
#   PAYLOAD_MANAGER_BUILD_FUZZERS    libFuzzer targets in tests/fuzz (Clang)
#
# Ubuntu's GCC already enables most of the hardening by default. Stating it
# here is what makes it hold on any other toolchain (clang, a distro that does
# not patch GCC), and scripts/check-hardening.sh is what notices if a build
# quietly lost it.

include(CheckPIESupported)

set(PAYLOAD_MANAGER_SANITIZE "" CACHE STRING "Sanitizers to build with: empty, address,undefined, or thread")
set_property(CACHE PAYLOAD_MANAGER_SANITIZE PROPERTY STRINGS "" "address,undefined" "thread")
option(PAYLOAD_MANAGER_HARDENING "Build with stack protection, FORTIFY_SOURCE, PIE and full RELRO" ON)
option(PAYLOAD_MANAGER_WARNINGS "Enable the project warning set on payload-manager's own targets" ON)
option(PAYLOAD_MANAGER_WARNINGS_AS_ERRORS "Treat the project warnings as errors" OFF)

set(_pm_gnu_like FALSE)
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
  set(_pm_gnu_like TRUE)
endif()

# spdlog's bundled fmt checks format strings with consteval, which Clang
# cannot constant-evaluate through spdlog's logger templates; every TU that
# logs then fails to compile. GCC builds keep the compile-time check, so a bad
# format string is still caught. (The clang-tidy job passes the same define.)
if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
  add_compile_definitions(FMT_CONSTEVAL=)
endif()

# --- sanitizers -------------------------------------------------------------
if(PAYLOAD_MANAGER_SANITIZE)
  if(NOT _pm_gnu_like)
    message(FATAL_ERROR "PAYLOAD_MANAGER_SANITIZE requires GCC or Clang")
  endif()
  if(PAYLOAD_MANAGER_SANITIZE MATCHES "thread" AND PAYLOAD_MANAGER_SANITIZE MATCHES "address")
    message(FATAL_ERROR "ThreadSanitizer cannot be combined with AddressSanitizer")
  endif()
  set(_pm_san -fsanitize=${PAYLOAD_MANAGER_SANITIZE} -fno-omit-frame-pointer -g)
  if(PAYLOAD_MANAGER_SANITIZE MATCHES "undefined")
    # A UB report must fail the test, not scroll past it.
    list(APPEND _pm_san -fno-sanitize-recover=undefined)
  endif()
  if(PAYLOAD_MANAGER_SANITIZE MATCHES "thread")
    # The instrumentation stays; only the headers are told otherwise.
    # protobuf's map_field.h adds two members to MapFieldBase under
    # __SANITIZE_THREAD__, and abseil switches inline code on it too, but the
    # system libprotobuf/libabsl were built without TSan. Left defined, every
    # google.protobuf.Struct that crosses into the library (config, JWT claims,
    # metadata) has the wrong layout and the tests SEGV in Map::SearchFrom.
    list(APPEND _pm_san -O1 -U__SANITIZE_THREAD__)
  endif()
  add_compile_options(${_pm_san})
  add_link_options(-fsanitize=${PAYLOAD_MANAGER_SANITIZE})
  message(STATUS "Sanitizers: ${PAYLOAD_MANAGER_SANITIZE}")
endif()

# --- fuzzing ----------------------------------------------------------------
# Instruments everything for libFuzzer's coverage feedback; the fuzz targets
# then link with -fsanitize=fuzzer (tests/fuzz). Pair with
# PAYLOAD_MANAGER_SANITIZE=address,undefined so a fuzzer finds memory errors,
# not only crashes.
option(PAYLOAD_MANAGER_BUILD_FUZZERS "Build the libFuzzer targets in tests/fuzz (Clang only)" OFF)
if(PAYLOAD_MANAGER_BUILD_FUZZERS)
  if(NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    message(FATAL_ERROR "PAYLOAD_MANAGER_BUILD_FUZZERS needs Clang (libFuzzer); configure with -DCMAKE_CXX_COMPILER=clang++")
  endif()
  add_compile_options(-fsanitize=fuzzer-no-link)
endif()

# --- hardening --------------------------------------------------------------
if(PAYLOAD_MANAGER_HARDENING AND _pm_gnu_like)
  check_pie_supported()
  set(CMAKE_POSITION_INDEPENDENT_CODE ON)

  add_compile_options(-fstack-protector-strong -fstack-clash-protection)
  if(CMAKE_SYSTEM_PROCESSOR MATCHES "x86_64|AMD64")
    add_compile_options(-fcf-protection=full)
  elseif(CMAKE_SYSTEM_PROCESSOR MATCHES "aarch64|arm64")
    add_compile_options(-mbranch-protection=standard)
  endif()

  # FORTIFY needs the optimiser and fights the sanitizers' own interceptors,
  # and coverage forces -O0; it is a #warning (an error under -Werror) in
  # those builds, so it is left to the ones that can use it. -U first because
  # Ubuntu's GCC predefines it, and redefining warns.
  if(NOT PAYLOAD_MANAGER_SANITIZE AND NOT PAYLOAD_MANAGER_ENABLE_COVERAGE)
    add_compile_options($<$<NOT:$<CONFIG:Debug>>:-U_FORTIFY_SOURCE> $<$<NOT:$<CONFIG:Debug>>:-D_FORTIFY_SOURCE=3>)
  endif()

  add_link_options(LINKER:-z,relro LINKER:-z,now LINKER:-z,noexecstack)
  message(STATUS "Hardening: on")
endif()

# --- warnings ---------------------------------------------------------------
# Applied with add_compile_options by the caller *after* proto/ is added, so
# generated protobuf/gRPC sources never see them (and their headers are
# SYSTEM includes for the same reason).
set(PAYLOAD_MANAGER_WARNING_FLAGS "")
if(PAYLOAD_MANAGER_WARNINGS AND _pm_gnu_like)
  set(PAYLOAD_MANAGER_WARNING_FLAGS
      -Wall -Wextra -Wpedantic -Wshadow -Wnon-virtual-dtor -Woverloaded-virtual
      -Wcast-align -Wimplicit-fallthrough -Wformat=2
      -Wno-missing-field-initializers) # designated initialisers leave the rest defaulted
  if(PAYLOAD_MANAGER_WARNINGS_AS_ERRORS)
    list(APPEND PAYLOAD_MANAGER_WARNING_FLAGS -Werror)
  endif()
endif()
