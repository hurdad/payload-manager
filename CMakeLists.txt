cmake_minimum_required(VERSION 3.20)
project(payload_manager VERSION 0.1.0 LANGUAGES CXX)

list(APPEND CMAKE_MODULE_PATH "${CMAKE_SOURCE_DIR}/cmake")
list(APPEND CMAKE_PREFIX_PATH "${CMAKE_SOURCE_DIR}/cmake")

find_package(spdlog REQUIRED)
find_package(GTest REQUIRED)

include(CTest)

# The commit a release build came from, reported as service.version
# "<version>+<sha>" in telemetry. Passed in by the image build rather than read
# from git at configure time, which would go stale on incremental builds.
set(PAYLOAD_MANAGER_GIT_SHA "" CACHE STRING "Source commit to report in telemetry (optional)")

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# clang-tidy, IWYU and most IDEs consume this.
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# Defaults to whatever the machine can build rather than to OFF. Every build
# that ships or is tested uses ON — the service images, the integration test
# images and CI's own build-test job all pass it explicitly — so a plain
# `cmake ..` defaulting to OFF made a developer's local build the only one
# compiling a different service. That is not cosmetic: otel_interceptor.cpp is
# entirely behind ENABLE_OTEL, as is most of tracing.cpp, metrics.cpp and
# logging.cpp, and the observability unit tests are not built without it.
#
# Straight ON is not an option either: opentelemetry-cpp is not packaged before
# Ubuntu 26.04, and `cmake ..` has to keep working there. So the default follows
# the package, and an explicit -DPAYLOAD_MANAGER_ENABLE_OTEL=ON/OFF still wins —
# passing -D defines the cache variable, which is what the check below tests.
if(NOT DEFINED PAYLOAD_MANAGER_ENABLE_OTEL)
  find_package(opentelemetry-cpp QUIET)
  if(opentelemetry-cpp_FOUND)
    set(_payload_otel_default ON)
    message(STATUS "OpenTelemetry: found, enabling by default")
  else()
    set(_payload_otel_default OFF)
    message(STATUS "OpenTelemetry: not found, building without it "
                   "(install opentelemetry-cpp-dev, or pass -DPAYLOAD_MANAGER_ENABLE_OTEL=ON to require it)")
  endif()
else()
  set(_payload_otel_default ${PAYLOAD_MANAGER_ENABLE_OTEL})
endif()
option(PAYLOAD_MANAGER_ENABLE_OTEL "Enable OpenTelemetry integration" ${_payload_otel_default})
option(PAYLOAD_MANAGER_BUILD_SERVICE "Build payload-manager service components" ON)
option(PAYLOAD_MANAGER_BUILD_PAYLOADCTL "Build payloadctl CLI" ON)
option(PAYLOAD_MANAGER_BUILD_CLIENT "Build C++ client library" ON)
option(PAYLOAD_MANAGER_BUILD_EXAMPLES "Build C++ examples" ON)
option(PAYLOAD_MANAGER_ENABLE_PYTHON_PROTO
       "Generate Python protobuf/gRPC stubs (requires grpcio-tools); OFF = auto-detect"
       OFF)

option(PAYLOAD_MANAGER_ENABLE_COVERAGE
       "Instrument the build for gcov/llvm-cov coverage reporting"
       OFF)

# Off by default so a plain `cmake ..` needs no jemalloc installed; the service
# images turn it on. No header is included and no jemalloc API is called — the
# whole mechanism is symbol interposition at link time, which is also why this
# only applies to the service binary and not to the library targets.
option(PAYLOAD_MANAGER_ENABLE_JEMALLOC
       "Link the payload-manager binary against jemalloc"
       OFF)

include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/BuildChecks.cmake)

if(PAYLOAD_MANAGER_ENABLE_JEMALLOC)
  find_library(PAYLOAD_MANAGER_JEMALLOC_LIBRARY NAMES jemalloc REQUIRED)
  message(STATUS "jemalloc: ${PAYLOAD_MANAGER_JEMALLOC_LIBRARY}")
endif()

if(PAYLOAD_MANAGER_ENABLE_COVERAGE)
  if(NOT CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    message(FATAL_ERROR "PAYLOAD_MANAGER_ENABLE_COVERAGE requires GCC or Clang")
  endif()
  # Coverage counters are meaningless against an optimised build, and inlining
  # makes line attribution misleading, so force -O0 -g here rather than trusting
  # whatever CMAKE_BUILD_TYPE was passed.
  add_compile_options(-O0 -g --coverage -fprofile-update=atomic)
  add_link_options(--coverage)
  message(STATUS "Coverage instrumentation enabled (-O0 -g --coverage)")
endif()

if(PAYLOAD_MANAGER_ENABLE_OTEL)
  add_compile_definitions(ENABLE_OTEL)

  # opentelemetry-cpp comes from the system package; there is no vendored copy.
  # Ubuntu 26.04 ships "opentelemetry-cpp-dev" 1.23.0 (universe) with all six
  # OTLP exporters (grpc/http x trace/metric/log) built as shared libraries.
  find_package(opentelemetry-cpp REQUIRED)
  message(STATUS "OpenTelemetry: using package ${opentelemetry-cpp_VERSION}")

  # The package exports targets in the opentelemetry-cpp:: namespace under
  # short names; the rest of the project refers to the bare upstream names.
  macro(_otel_alias _alias _short)
    if(TARGET opentelemetry-cpp::${_short} AND NOT TARGET ${_alias})
      add_library(${_alias} ALIAS opentelemetry-cpp::${_short})
    endif()
  endmacro()
  _otel_alias(opentelemetry_trace                      trace)
  _otel_alias(opentelemetry_metrics                    metrics)
  _otel_alias(opentelemetry_logs                       logs)
  _otel_alias(opentelemetry_resources                  resources)
  _otel_alias(opentelemetry_exporter_otlp_grpc         otlp_grpc_exporter)
  _otel_alias(opentelemetry_exporter_otlp_grpc_metrics otlp_grpc_metrics_exporter)
  _otel_alias(opentelemetry_exporter_otlp_grpc_log     otlp_grpc_log_record_exporter)
  _otel_alias(opentelemetry_ext                        ext)
  _otel_alias(opentelemetry_exporter_otlp_http         otlp_http_exporter)
  _otel_alias(opentelemetry_exporter_otlp_http_metric  otlp_http_metric_exporter)
  _otel_alias(opentelemetry_exporter_otlp_http_log     otlp_http_log_record_exporter)

  # Fail here rather than with an undefined reference at link time if the
  # installed package does not export something the project links against.
  foreach(_otel_required
      opentelemetry_trace opentelemetry_metrics opentelemetry_logs
      opentelemetry_resources opentelemetry_ext
      opentelemetry_exporter_otlp_grpc opentelemetry_exporter_otlp_grpc_metrics
      opentelemetry_exporter_otlp_grpc_log
      opentelemetry_exporter_otlp_http opentelemetry_exporter_otlp_http_metric
      opentelemetry_exporter_otlp_http_log)
    if(NOT TARGET ${_otel_required})
      message(FATAL_ERROR
        "opentelemetry-cpp ${opentelemetry-cpp_VERSION} does not provide "
        "${_otel_required}. Install a build with the OTLP gRPC and HTTP "
        "exporters enabled (Ubuntu 26.04: opentelemetry-cpp-dev).")
    endif()
  endforeach()
  unset(_otel_required)
endif()

# ================================================================
# Arrow (system package)
# ================================================================
#
# Arrow is always taken from an installed package; there is no vendored copy.
#
# Use the Apache Arrow apt repo (apache.jfrog.io/artifactory/arrow/ubuntu).
# Ubuntu 26.04 universe's libarrow-dev 23.0.1 is NOT sufficient: it is built
# with ARROW_S3=OFF (and ARROW_GCS=OFF), so the object tier and the client's
# EnsureS3Initialized call fail to link. The Apache packages enable S3, and are
# the only source of libarrow-cuda-dev. See the S3 check below, which turns
# that into a configure-time error rather than an obscure undefined reference.
#
# The version floor is deliberately loose so a developer can build against
# whichever Arrow they install; the container images pin an exact version so CI
# is reproducible.

option(PAYLOAD_MANAGER_ENABLE_ARROW_CUDA
       "Enable Arrow CUDA integration (requires libarrow-cuda-dev and a GPU build)"
       OFF)

# NB: ArrowConfigVersion.cmake declares SameMajorVersion compatibility, so
# find_package(Arrow 23.0) *rejects* Arrow 25.x rather than treating 23.0 as a
# floor.  Request any version and enforce the real minimum ourselves.
set(PAYLOAD_MANAGER_ARROW_MIN_VERSION 23.0)
find_package(Arrow REQUIRED)
if(Arrow_VERSION VERSION_LESS PAYLOAD_MANAGER_ARROW_MIN_VERSION)
  message(FATAL_ERROR
    "Arrow ${Arrow_VERSION} is older than the minimum supported "
    "${PAYLOAD_MANAGER_ARROW_MIN_VERSION}. Install a newer libarrow-dev.")
endif()
message(STATUS "Arrow: using package ${Arrow_VERSION}")

# ArrowOptions.cmake (pulled in by find_package(Arrow)) records the flags the
# package was built with. Both the object tier and the C++ client reference
# arrow::fs::EnsureS3Initialized, so an Arrow without S3 fails at link time with
# nothing pointing at the real cause. Catch it here instead.
if(PAYLOAD_MANAGER_BUILD_SERVICE OR PAYLOAD_MANAGER_BUILD_CLIENT)
  if(DEFINED ARROW_S3 AND NOT ARROW_S3)
    message(FATAL_ERROR
      "The installed Arrow ${Arrow_VERSION} was built with ARROW_S3=OFF, which "
      "cannot provide the object tier or the client's S3 initialisation.\n"
      "Ubuntu universe's libarrow-dev is built this way; install from the "
      "Apache Arrow apt repository instead:\n"
      "  https://arrow.apache.org/install/")
  endif()
endif()

# The optional filesystem backends follow what the installed Arrow was built
# with, which ArrowOptions.cmake records as ARROW_GCS / ARROW_AZURE /
# ARROW_HDFS. These used to default to OFF whatever Arrow had, so GCS, Azure
# and HDFS answered "not compiled in" even on an Arrow with all three, and the
# HDFS code bit-rotted against an Arrow API change without anything noticing.
# internal/CMakeLists.txt turns them into compile definitions. Set one OFF to
# leave a backend out; ON for a backend Arrow lacks is refused here.
foreach(_fs IN ITEMS GCS AZURE HDFS)
  set(_have FALSE)
  if(ARROW_${_fs})
    set(_have TRUE)
  endif()
  option(PAYLOAD_MANAGER_ARROW_${_fs} "Build the ${_fs} object-tier backend (default: whether Arrow has it)" ${_have})
  if(PAYLOAD_MANAGER_ARROW_${_fs} AND NOT _have)
    message(FATAL_ERROR "PAYLOAD_MANAGER_ARROW_${_fs}=ON, but the installed Arrow ${Arrow_VERSION} was built without ARROW_${_fs}")
  endif()
endforeach()
message(STATUS "Arrow filesystems: S3=ON GCS=${PAYLOAD_MANAGER_ARROW_GCS} AZURE=${PAYLOAD_MANAGER_ARROW_AZURE} HDFS=${PAYLOAD_MANAGER_ARROW_HDFS}")

# ArrowConfig.cmake may export Arrow::arrow_static as an alias of
# Arrow::arrow_shared.  CMake >= 3.28 forbids an ALIAS of an ALIAS, so point
# our own names directly at the shared target.  The bare arrow_static name is
# pre-created so ArrowCUDAConfig.cmake's backward-compat block skips its own
# alias creation.
if(TARGET Arrow::arrow_shared AND NOT TARGET Arrow::arrow_static)
  add_library(Arrow::arrow_static ALIAS Arrow::arrow_shared)
endif()
if(TARGET Arrow::arrow_shared AND NOT TARGET arrow_static)
  add_library(arrow_static ALIAS Arrow::arrow_shared)
endif()

# Prefer the shared Arrow everywhere.  The packaged static libarrow.a pulls in
# libarrow_bundled_dependencies.a, which contains google-cloud-cpp (the packages
# enable GCS).  Its Abseil references — absl::...::RFC3339_full, ParseTime,
# ToChronoTime — go unresolved because Ubuntu's gcc links with --as-needed, so
# libabsl_time.so is dropped before that archive is processed.  libarrow.so has
# the same dependencies resolved internally and links cleanly.
if(TARGET Arrow::arrow_shared)
  set(PAYLOAD_MANAGER_ARROW_LINK_TARGET Arrow::arrow_shared)
else()
  set(PAYLOAD_MANAGER_ARROW_LINK_TARGET Arrow::arrow_static)
endif()
message(STATUS "Arrow: linking ${PAYLOAD_MANAGER_ARROW_LINK_TARGET}")

# Arrow 26 moved S3 out of libarrow into libarrow_s3 (package libarrow-s3-dev,
# CMake package ArrowS3). ArrowOptions.cmake still says ARROW_S3=ON, so the
# check above passes, but libarrow.so no longer contains S3FileSystem or
# EnsureS3Initialized and the object tier and the client fail to link with
# nothing pointing at the cause. Up to 25, S3 is inside libarrow and this stays
# empty.
set(PAYLOAD_MANAGER_ARROW_S3_TARGETS)
if(PAYLOAD_MANAGER_BUILD_SERVICE OR PAYLOAD_MANAGER_BUILD_CLIENT)
  find_package(ArrowS3 CONFIG QUIET)
  if(TARGET ArrowS3::arrow_s3_shared)
    set(PAYLOAD_MANAGER_ARROW_S3_TARGETS ArrowS3::arrow_s3_shared)
  elseif(TARGET ArrowS3::arrow_s3_static)
    set(PAYLOAD_MANAGER_ARROW_S3_TARGETS ArrowS3::arrow_s3_static)
  elseif(Arrow_VERSION VERSION_GREATER_EQUAL 26.0)
    message(FATAL_ERROR
      "Arrow ${Arrow_VERSION} ships S3 support as a separate library, and it "
      "was not found. Install libarrow-s3-dev from the Apache Arrow apt "
      "repository (same version as libarrow-dev).")
  endif()
  if(PAYLOAD_MANAGER_ARROW_S3_TARGETS)
    message(STATUS "Arrow: S3 from ${PAYLOAD_MANAGER_ARROW_S3_TARGETS}")
  endif()
endif()

if(PAYLOAD_MANAGER_ENABLE_ARROW_CUDA)
  find_package(ArrowCUDA REQUIRED)
  message(STATUS "Arrow CUDA: using package ${ArrowCUDA_VERSION}")
  if(TARGET ArrowCUDA::arrow_cuda_shared AND NOT TARGET ArrowCUDA::arrow_cuda_static)
    add_library(ArrowCUDA::arrow_cuda_static ALIAS ArrowCUDA::arrow_cuda_shared)
  endif()
  if(TARGET ArrowCUDA::arrow_cuda_shared AND NOT TARGET ArrowCUDA::arrow_cuda)
    add_library(ArrowCUDA::arrow_cuda ALIAS ArrowCUDA::arrow_cuda_shared)
  endif()
endif()

find_program(CLANG_FORMAT_EXE NAMES clang-format)
if(CLANG_FORMAT_EXE)
  add_custom_target(
    format
    COMMAND
      ${CMAKE_COMMAND}
      -DCLANG_FORMAT_EXE=${CLANG_FORMAT_EXE}
      -DSOURCE_DIR=${CMAKE_SOURCE_DIR}
      -P
      ${CMAKE_SOURCE_DIR}/cmake/RunClangFormat.cmake
    WORKING_DIRECTORY ${CMAKE_SOURCE_DIR}
    COMMENT "Running clang-format using ${CMAKE_SOURCE_DIR}/.clang-format")

  # Same script in report-only mode, for CI.
  add_custom_target(
    format-check
    COMMAND
      ${CMAKE_COMMAND}
      -DCLANG_FORMAT_EXE=${CLANG_FORMAT_EXE}
      -DSOURCE_DIR=${CMAKE_SOURCE_DIR}
      -DCHECK=ON
      -P
      ${CMAKE_SOURCE_DIR}/cmake/RunClangFormat.cmake
    WORKING_DIRECTORY ${CMAKE_SOURCE_DIR}
    COMMENT "Checking formatting against ${CMAKE_SOURCE_DIR}/.clang-format")
else()
  add_custom_target(
    format
    COMMAND
      ${CMAKE_COMMAND} -E echo
      "clang-format not found; install clang-format to use the format target"
    COMMENT "Skipping formatting because clang-format is unavailable")
  add_custom_target(
    format-check
    COMMAND
      ${CMAKE_COMMAND} -E echo
      "clang-format not found; install clang-format to use the format-check target"
    COMMENT "Skipping format check because clang-format is unavailable")
endif()

add_subdirectory(proto)

# Our own code from here on; proto/ above is generated and is not held to it.
add_compile_options(${PAYLOAD_MANAGER_WARNING_FLAGS})

if(PAYLOAD_MANAGER_BUILD_SERVICE)
  add_subdirectory(internal/db)
  add_subdirectory(internal)
  add_subdirectory(cmd/payload-manager)
endif()

if(PAYLOAD_MANAGER_BUILD_PAYLOADCTL)
  add_subdirectory(cmd/payloadctl)
endif()

if(PAYLOAD_MANAGER_BUILD_CLIENT)
  add_subdirectory(client/cpp)
endif()

if(PAYLOAD_MANAGER_BUILD_EXAMPLES)
  if(NOT PAYLOAD_MANAGER_BUILD_CLIENT)
    message(FATAL_ERROR "PAYLOAD_MANAGER_BUILD_EXAMPLES=ON requires PAYLOAD_MANAGER_BUILD_CLIENT=ON")
  endif()

  add_subdirectory(examples/cpp)
endif()

if(BUILD_TESTING AND PAYLOAD_MANAGER_BUILD_SERVICE)
  add_subdirectory(tests)
endif()
