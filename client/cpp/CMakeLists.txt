find_package(gRPC REQUIRED)
# ring.cc logs through spdlog. Consumed standalone via
# find_package(PayloadManagerClientCpp) nothing has found it yet, and the
# in-tree build only linked by accident — payload_manager_internal drags
# spdlog into the final executables, so the client archive's undefined
# fmt symbols happened to resolve. An external consumer linking only
# payload_manager::client got link errors.
if(NOT TARGET spdlog::spdlog)
    find_package(spdlog REQUIRED)
endif()
include(GNUInstallDirs)
include(CMakePackageConfigHelpers)

option(PAYLOAD_MANAGER_CLIENT_ENABLE_CUDA
        "Enable GPU-tier payloads in the C++ client (requires Arrow CUDA and the CUDA toolkit); implies PAYLOAD_MANAGER_CLIENT_ENABLE_RING_CUDA"
        OFF)

# The ring tier's GPU registration (RingConsumer::Options::register_for_gpu)
# calls the CUDA runtime only. It was tied to the option above, which also
# requires Arrow CUDA -- and a Jetson, the hardware that registration is for,
# has no Arrow CUDA package (and no use for one: the GPU tier's CUDA IPC does
# not work on Tegra).
option(PAYLOAD_MANAGER_CLIENT_ENABLE_RING_CUDA
        "Enable GPU registration of ring slots in the C++ client (requires only the CUDA toolkit, not Arrow CUDA)"
        OFF)

option(PAYLOAD_MANAGER_CLIENT_ENABLE_OTEL
        "Enable W3C Trace Context propagation in the C++ client (requires OTel API headers)"
        OFF)

# Built as part of the top-level project, Arrow and ArrowCUDA have already been
# discovered by the root CMakeLists before this directory is added. Consumed
# standalone via find_package(PayloadManagerClientCpp), nothing has found them —
# and the target probe below would fail with a misleading "no Arrow CUDA target
# was found". Find them here so the installed package works outside this repo.
if(NOT TARGET Arrow::arrow_shared AND NOT TARGET Arrow::arrow_static)
    find_package(Arrow REQUIRED)
endif()

# Arrow 26+ keeps S3 in a separate libarrow_s3 (see the root CMakeLists). The
# root has already resolved this when building in-tree; standalone, resolve it
# here the same way.
if(NOT DEFINED PAYLOAD_MANAGER_ARROW_S3_TARGETS)
    set(PAYLOAD_MANAGER_ARROW_S3_TARGETS)
    find_package(ArrowS3 CONFIG QUIET)
    if(TARGET ArrowS3::arrow_s3_shared)
        set(PAYLOAD_MANAGER_ARROW_S3_TARGETS ArrowS3::arrow_s3_shared)
    elseif(TARGET ArrowS3::arrow_s3_static)
        set(PAYLOAD_MANAGER_ARROW_S3_TARGETS ArrowS3::arrow_s3_static)
    elseif(Arrow_VERSION VERSION_GREATER_EQUAL 26.0)
        message(FATAL_ERROR "Arrow ${Arrow_VERSION} needs libarrow-s3-dev for the client's S3 upload support.")
    endif()
endif()

if(PAYLOAD_MANAGER_CLIENT_ENABLE_CUDA
        AND NOT TARGET ArrowCUDA::arrow_cuda_shared
        AND NOT TARGET ArrowCUDA::arrow_cuda_static)
    find_package(ArrowCUDA REQUIRED)
endif()

set(_payload_manager_client_arrow_cuda_targets)

if(PAYLOAD_MANAGER_CLIENT_ENABLE_CUDA)
    # Prefer shared: static arrow_cuda pulls Arrow::arrow_static and with it
    # libarrow_bundled_dependencies.a, whose Abseil references go unresolved
    # under Ubuntu's default --as-needed.
    foreach(_arrow_cuda_target IN ITEMS
            ArrowCUDA::arrow_cuda_shared
            arrow_cuda_shared
            ArrowCUDA::arrow_cuda
            Arrow::arrow_cuda
            arrow_cuda
            ArrowCUDA::arrow_cuda_static
            arrow_cuda_static)
        if(TARGET ${_arrow_cuda_target})
            list(APPEND _payload_manager_client_arrow_cuda_targets ${_arrow_cuda_target})
            break()
        endif()
    endforeach()

    if(NOT _payload_manager_client_arrow_cuda_targets)
        message(FATAL_ERROR
                "PAYLOAD_MANAGER_CLIENT_ENABLE_CUDA=ON but no Arrow CUDA target was found.\n"
                "GPU-tier payloads need Arrow built with -DARROW_CUDA=ON (libarrow-cuda-dev).\n"
                "For GPU registration of ring slots alone (register_for_gpu, e.g. on a Jetson) "
                "set PAYLOAD_MANAGER_CLIENT_ENABLE_RING_CUDA=ON instead: it needs only the CUDA toolkit.")
    endif()
endif()

set(_payload_manager_client_ring_cuda OFF)
if(PAYLOAD_MANAGER_CLIENT_ENABLE_CUDA OR PAYLOAD_MANAGER_CLIENT_ENABLE_RING_CUDA)
    set(_payload_manager_client_ring_cuda ON)

    # ring.cc calls the CUDA *runtime* API -- cudaHostRegister and friends --
    # which the Arrow CUDA targets do not carry. Anything linking only the
    # client failed at link with undefined references to cudaHostRegister,
    # cudaHostUnregister, cudaHostGetDevicePointer and cudaGetErrorString;
    # the server escaped it because internal/ links CUDA::cudart itself.
    find_package(CUDAToolkit REQUIRED)
    list(APPEND _payload_manager_client_arrow_cuda_targets CUDA::cudart)
endif()

# Prefer Arrow shared library so the installed client does not bake Arrow in.
# Falls back to the static target if only a static build is available.
if(TARGET Arrow::arrow_shared)
    set(_arrow_link_target Arrow::arrow_shared)
elseif(TARGET arrow_shared)
    set(_arrow_link_target arrow_shared)
else()
    set(_arrow_link_target Arrow::arrow_static)
endif()

# Respects BUILD_SHARED_LIBS (default OFF = static archive).
add_library(payload_manager_client
        channel.cc
        client.cc
        ring.cc
)
add_library(payload_manager::client ALIAS payload_manager_client)

target_include_directories(payload_manager_client
        PUBLIC
        $<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)

target_compile_definitions(payload_manager_client
        PUBLIC
        PAYLOAD_CLIENT_ARROW_CUDA=$<IF:$<BOOL:${PAYLOAD_MANAGER_CLIENT_ENABLE_CUDA}>,1,0>
        PAYLOAD_CLIENT_RING_CUDA=$<IF:$<BOOL:${_payload_manager_client_ring_cuda}>,1,0>
)

if(PAYLOAD_MANAGER_CLIENT_ENABLE_OTEL)
    target_compile_definitions(payload_manager_client
            PRIVATE
            PAYLOAD_CLIENT_ENABLE_OTEL=1
    )
endif()

target_link_libraries(payload_manager_client
        PUBLIC
        payload_manager::proto
        payload_manager::grpc
        gRPC::grpc++
        spdlog::spdlog
        ${_arrow_link_target}
        ${PAYLOAD_MANAGER_ARROW_S3_TARGETS}
        ${_payload_manager_client_arrow_cuda_targets}
)

unset(_payload_manager_client_arrow_cuda_targets)
unset(_payload_manager_client_ring_cuda)
unset(_arrow_link_target)

# ---------------------------------------------------------------------------
# Install rules
# ---------------------------------------------------------------------------

install(TARGETS payload_manager_client
        EXPORT PayloadManagerClientTargets
        LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
        ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
        RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
        INCLUDES DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
)

# Public headers — installed as <payload-manager/cpp/{client,ring}.h>.
# ring.h is part of the public surface: RingConsumer / RingProducerSlot
# are the whole point of the extraction, and shipping the library without
# the header that declares them makes the ring API unusable outside this
# tree. ring.h includes "client.h" unqualified, so the two must stay in
# the same directory.
install(FILES channel.h client.h ring.h
        DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/payload-manager/cpp
)

# ---------------------------------------------------------------------------
# CMake package config (find_package(PayloadManagerClientCpp))
# ---------------------------------------------------------------------------

set(_cmake_dest ${CMAKE_INSTALL_LIBDIR}/cmake/PayloadManagerClientCpp)

install(EXPORT PayloadManagerClientTargets
        FILE PayloadManagerClientTargets.cmake
        NAMESPACE payload_manager::
        DESTINATION ${_cmake_dest}
)

configure_package_config_file(
        ${CMAKE_CURRENT_SOURCE_DIR}/PayloadManagerClientCppConfig.cmake.in
        ${CMAKE_CURRENT_BINARY_DIR}/PayloadManagerClientCppConfig.cmake
        INSTALL_DESTINATION ${_cmake_dest}
)

write_basic_package_version_file(
        ${CMAKE_CURRENT_BINARY_DIR}/PayloadManagerClientCppConfigVersion.cmake
        VERSION ${CMAKE_PROJECT_VERSION}
        COMPATIBILITY SameMajorVersion
)

install(FILES
        ${CMAKE_CURRENT_BINARY_DIR}/PayloadManagerClientCppConfig.cmake
        ${CMAKE_CURRENT_BINARY_DIR}/PayloadManagerClientCppConfigVersion.cmake
        DESTINATION ${_cmake_dest}
)

unset(_cmake_dest)
