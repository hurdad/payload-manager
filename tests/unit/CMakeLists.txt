cmake_minimum_required(VERSION 3.20)

function(payload_manager_add_unit_test target source labels)
  add_executable(${target} ${source})

  target_compile_features(${target} PRIVATE cxx_std_20)
  target_include_directories(${target} PRIVATE ${PROJECT_SOURCE_DIR})
  target_link_libraries(${target} PRIVATE
    payload_manager::internal
    GTest::gtest
    GTest::gtest_main
  )

  payload_manager_register_test(${target} "unit;${labels}")
endfunction()

payload_manager_add_unit_test(payload_manager_unit_placement_engine placement_engine_test.cpp "placement;core")
payload_manager_add_unit_test(payload_manager_unit_lease_table lease_table_test.cpp "lease")
payload_manager_add_unit_test(payload_manager_unit_data_permissions data_permissions_test.cpp "storage;security")
payload_manager_add_unit_test(payload_manager_unit_config_loader config_loader_test.cpp "config")
payload_manager_add_unit_test(payload_manager_unit_server_credentials server_credentials_test.cpp "config;server;tls")
payload_manager_add_unit_test(payload_manager_unit_jwt_verifier jwt_verifier_test.cpp "auth;tls")
payload_manager_add_unit_test(payload_manager_unit_auth_processor auth_processor_test.cpp "auth;tls")
# Labelled parity too, so the Postgres single-instance case runs where a
# database is provided; elsewhere it skips.
payload_manager_add_unit_test(payload_manager_unit_factory factory_test.cpp "factory;shm;parity")
if(PAYLOAD_MANAGER_ENABLE_POSTGRES)
  payload_manager_add_unit_test(payload_manager_unit_pg_repository_errors pg_repository_errors_test.cpp "db;postgres;parity")
  payload_manager_add_unit_test(payload_manager_unit_pg_pool pg_pool_test.cpp "db;postgres;parity")
  # All three bootstrap the schema on the shared test database; two first-time
  # bootstraps at once can collide on Postgres' catalog, so never in parallel.
  set_tests_properties(payload_manager_unit_factory payload_manager_unit_pg_repository_errors payload_manager_unit_pg_pool PROPERTIES RESOURCE_LOCK postgres)
endif()
# Reads the service protos to check every RPC has a scope.
target_compile_definitions(payload_manager_unit_auth_processor PRIVATE PAYLOAD_MANAGER_SOURCE_DIR="${PROJECT_SOURCE_DIR}")
payload_manager_add_unit_test(payload_manager_unit_metrics_options metrics_options_test.cpp "config;metrics")
payload_manager_add_unit_test(payload_manager_unit_logging logging_test.cpp "observability;logging")
payload_manager_add_unit_test(payload_manager_unit_grpc_status grpc_status_test.cpp "grpc")
payload_manager_add_unit_test(payload_manager_unit_payload_delete payload_manager_delete_test.cpp "payload")
payload_manager_add_unit_test(payload_manager_unit_mutex_map payload_manager_mutex_map_test.cpp "payload;concurrency")
payload_manager_add_unit_test(payload_manager_unit_promote_policy payload_manager_promote_policy_test.cpp "payload;concurrency")
payload_manager_add_unit_test(payload_manager_unit_lock_scope payload_manager_lock_scope_test.cpp "payload;concurrency")
payload_manager_add_unit_test(payload_manager_unit_catalog_service catalog_service_test.cpp "catalog")
payload_manager_add_unit_test(payload_manager_unit_catalog_service_list_payloads catalog_service_list_payloads_test.cpp "catalog;pagination")
payload_manager_add_unit_test(payload_manager_unit_catalog_labels catalog_service_labels_test.cpp "catalog;labels")
payload_manager_add_unit_test(payload_manager_unit_snapshot_reads payload_manager_snapshot_read_test.cpp "payload")
payload_manager_add_unit_test(payload_manager_unit_hydrate_size_metadata payload_manager_hydrate_size_metadata_test.cpp "payload")
payload_manager_add_unit_test(payload_manager_unit_metadata_cache metadata_cache_test.cpp "metadata")
payload_manager_add_unit_test(payload_manager_unit_tiering_policy tiering_policy_test.cpp "tiering")
payload_manager_add_unit_test(payload_manager_unit_stream_service_concurrency stream_service_concurrency_test.cpp "stream")
payload_manager_add_unit_test(payload_manager_unit_memory_repository_stream_merge memory_repository_stream_merge_test.cpp "stream;db;concurrency")
payload_manager_add_unit_test(payload_manager_unit_payload_manager_commit_order payload_manager_commit_order_test.cpp "payload")
payload_manager_add_unit_test(payload_manager_unit_ttl payload_manager_ttl_test.cpp "payload;ttl")
payload_manager_add_unit_test(payload_manager_unit_eviction_policy payload_manager_eviction_policy_test.cpp "payload;eviction")
payload_manager_add_unit_test(payload_manager_unit_stream_service_retention stream_service_retention_test.cpp "stream;retention")
payload_manager_add_unit_test(payload_manager_unit_catalog_service_tier_arguments catalog_service_tier_arguments_test.cpp "catalog")
payload_manager_add_unit_test(payload_manager_unit_smoke payload_manager_smoke_test.cpp "smoke;payload")
payload_manager_add_unit_test(payload_manager_unit_tiering_pressure tiering_pressure_test.cpp "tiering;pressure")
payload_manager_add_unit_test(payload_manager_unit_spill_worker_independent_stop spill_worker_independent_stop_test.cpp "spill;worker")
payload_manager_add_unit_test(payload_manager_unit_catalog_service_spill_policy catalog_service_spill_policy_test.cpp "catalog;spill;policy")
payload_manager_add_unit_test(payload_manager_unit_stream_service_subscribe_next_offset stream_service_subscribe_next_offset_test.cpp "stream;subscribe")
payload_manager_add_unit_test(payload_manager_unit_lease_table_multi_payload lease_table_multi_payload_test.cpp "lease")
payload_manager_add_unit_test(payload_manager_unit_tiering_manager_stop tiering_manager_stop_test.cpp "tiering;stop")
payload_manager_add_unit_test(payload_manager_unit_data_service_best_effort data_service_best_effort_test.cpp "data;lease")
payload_manager_add_unit_test(payload_manager_unit_storage_sidecar storage_sidecar_test.cpp "storage;sidecar;disk")
payload_manager_add_unit_test(payload_manager_unit_arrow_utils arrow_utils_test.cpp "storage;arrow")
payload_manager_add_unit_test(payload_manager_unit_object_compression object_compression_test.cpp "storage;object;arrow")
payload_manager_add_unit_test(payload_manager_unit_ram_orphan_purge ram_orphan_purge_test.cpp "storage;ram;shm")
payload_manager_add_unit_test(payload_manager_unit_ring_service ring_service_test.cpp "ring;storage;shm")
payload_manager_add_unit_test(payload_manager_unit_ring_stats ring_stats_test.cpp "ring;stats;metrics;shm")

# New tests covering previously missing scenarios
payload_manager_add_unit_test(payload_manager_unit_lease_manager lease_manager_test.cpp "lease")
payload_manager_add_unit_test(payload_manager_unit_concurrency payload_manager_concurrency_test.cpp "payload;concurrency")
payload_manager_add_unit_test(payload_manager_unit_spill_source_remove_failure payload_manager_spill_source_remove_failure_test.cpp "payload;spill")
payload_manager_add_unit_test(payload_manager_unit_spill_wait_timeout catalog_service_spill_wait_timeout_test.cpp "catalog;spill")
payload_manager_add_unit_test(payload_manager_unit_delete_lease_race payload_manager_delete_lease_race_test.cpp "payload;lease;concurrency")
payload_manager_add_unit_test(payload_manager_unit_tier_accounting_stress tier_accounting_stress_test.cpp "payload;tiering;stress")
payload_manager_add_unit_test(payload_manager_unit_import payload_manager_import_test.cpp "payload;import;object")
payload_manager_add_unit_test(payload_manager_unit_void_tier void_tier_test.cpp "tiering;void;eviction")
payload_manager_add_unit_test(payload_manager_unit_disk_cold_tier disk_cold_tier_test.cpp "tiering;disk;cold;eviction")
payload_manager_add_unit_test(payload_manager_unit_payload_manager_refused_requests payload_manager_refused_requests_test.cpp "payload;spill")
payload_manager_add_unit_test(payload_manager_unit_payload_manager_spill payload_manager_spill_test.cpp "payload;spill;tiering")
payload_manager_add_unit_test(payload_manager_unit_payload_manager_eviction_skip payload_manager_eviction_skip_test.cpp "payload;tiering")
payload_manager_add_unit_test(payload_manager_unit_eviction_robustness eviction_robustness_test.cpp "payload;tiering;eviction")
payload_manager_add_unit_test(payload_manager_unit_payload_manager_reconcile payload_manager_reconcile_test.cpp "payload;spill;lease")
payload_manager_add_unit_test(payload_manager_unit_catalog_service_payload_id catalog_service_payload_id_test.cpp "catalog")
payload_manager_add_unit_test(payload_manager_unit_spill_scheduling spill_scheduling_test.cpp "spill;catalog")
payload_manager_add_unit_test(payload_manager_unit_lease_expiry_sweep lease_expiry_sweep_test.cpp "lease")
payload_manager_add_unit_test(payload_manager_unit_stream_service_request_validation stream_service_request_validation_test.cpp "stream")
payload_manager_add_unit_test(payload_manager_unit_payload_manager_restart payload_manager_restart_test.cpp "payload;spill")
payload_manager_add_unit_test(payload_manager_unit_memory_repository_expiry_batch memory_repository_expiry_batch_test.cpp "payload")
payload_manager_add_unit_test(payload_manager_unit_payload_manager_promote_failure payload_manager_promote_failure_test.cpp "payload;tiering")
payload_manager_add_unit_test(payload_manager_unit_disk_arrow_store_fsync disk_arrow_store_fsync_test.cpp "storage")
payload_manager_add_unit_test(payload_manager_unit_stream_subscribe_wakeup stream_subscribe_wakeup_test.cpp "stream;runtime")
payload_manager_add_unit_test(payload_manager_unit_logging_shutdown logging_shutdown_test.cpp "observability")
payload_manager_add_unit_test(payload_manager_unit_ram_arrow_store_fd ram_arrow_store_fd_test.cpp "storage")
payload_manager_add_unit_test(payload_manager_unit_error_class error_class_test.cpp "grpc;errors")
payload_manager_add_unit_test(payload_manager_unit_util_ids_time util_ids_time_test.cpp "util;security")
payload_manager_add_unit_test(payload_manager_unit_memory_repository_consistency memory_repository_consistency_test.cpp "db;concurrency")

if(TARGET payload_manager::client)
  # Credential selection for client channels. Builds channels but connects
  # nothing: gRPC dials lazily, so every case here is decided before any socket.
  payload_manager_add_unit_test(payload_manager_unit_client_channel client/channel_test.cpp "client;tls")
  target_link_libraries(payload_manager_unit_client_channel PRIVATE payload_manager::client)

  payload_manager_add_unit_test(payload_manager_unit_client_payload_manager_client client/payload_manager_client_test.cpp "client")
  target_link_libraries(payload_manager_unit_client_payload_manager_client PRIVATE payload_manager::client)

  # Drives the client ring helpers against a real RingServer over an
  # in-process channel, so it needs the server side as well.
  payload_manager_add_unit_test(payload_manager_unit_client_ring client/ring_client_test.cpp "client;ring;shm")
  target_link_libraries(payload_manager_unit_client_ring PRIVATE payload_manager::client)

  # Drives the client's RPC wrappers against real services over an in-process
  # channel, so it needs the server side too.
  payload_manager_add_unit_test(payload_manager_unit_client_rpc client/client_rpc_test.cpp "client;rpc")
  target_link_libraries(payload_manager_unit_client_rpc PRIVATE payload_manager::client)

  # The data path: maps real RAM (shm) and disk payloads and uploads to an
  # object store in a temp directory, all from one process.
  payload_manager_add_unit_test(payload_manager_unit_client_data_path client/client_data_path_test.cpp "client;rpc")
  target_link_libraries(payload_manager_unit_client_data_path PRIVATE payload_manager::client)
endif()

if(PAYLOAD_MANAGER_ENABLE_OTEL)
  add_executable(payload_manager_unit_otel_interceptor otel_interceptor_test.cpp)
  target_compile_features(payload_manager_unit_otel_interceptor PRIVATE cxx_std_20)
  target_include_directories(payload_manager_unit_otel_interceptor
          PRIVATE
          ${PROJECT_SOURCE_DIR}
  )
  target_link_libraries(payload_manager_unit_otel_interceptor
          PRIVATE
          payload_manager::internal
          GTest::gtest
          GTest::gtest_main
  )
  payload_manager_register_test(payload_manager_unit_otel_interceptor "unit;observability;otel")

  # Exercises the enabled paths of tracing.cpp and metrics.cpp — exporter and
  # provider construction plus every instrument registration — which the rest
  # of the suite never reaches because it never switches observability on.
  payload_manager_add_unit_test(payload_manager_unit_observability_init observability_init_test.cpp "observability;otel")
  # The same paths with a loopback OTLP/HTTP receiver, so the export itself and
  # the observable-gauge callbacks it triggers are exercised and checked.
  payload_manager_add_unit_test(payload_manager_unit_otlp_export otlp_export_test.cpp "observability;otel")
  # The exported service.version must be this, not a constant.
  target_compile_definitions(payload_manager_unit_otlp_export PRIVATE PAYLOAD_MANAGER_TEST_PROJECT_VERSION="${PROJECT_VERSION}")
endif()

if(PAYLOAD_MANAGER_ENABLE_ARROW_CUDA)
  payload_manager_add_unit_test(payload_manager_unit_cuda_integration cuda_integration_test.cpp "storage;gpu;cuda")
endif()
