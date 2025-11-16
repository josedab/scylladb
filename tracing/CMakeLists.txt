include(add_whole_archive)

add_library(scylla_tracing STATIC)
target_sources(scylla_tracing
  PRIVATE
    tracing.cc
    trace_keyspace_helper.cc
    trace_state.cc
    traced_file.cc
    otel_tracer.cc
    otel_span.cc)
target_include_directories(scylla_tracing
  PUBLIC
    ${CMAKE_SOURCE_DIR})
target_link_libraries(scylla_tracing
  PUBLIC
    Seastar::seastar
    xxHash::xxhash
  PRIVATE
    service
    scylla-main)

# Link OpenTelemetry libraries if available
if(TARGET OpenTelemetry::sdk)
  target_link_libraries(scylla_tracing
    PRIVATE
      OpenTelemetry::api
      OpenTelemetry::sdk)
  if(TARGET OpenTelemetry::exporter_otlp_grpc)
    target_link_libraries(scylla_tracing PRIVATE OpenTelemetry::exporter_otlp_grpc)
  endif()
  if(TARGET OpenTelemetry::exporter_otlp_http)
    target_link_libraries(scylla_tracing PRIVATE OpenTelemetry::exporter_otlp_http)
  endif()
endif()

add_whole_archive(tracing scylla_tracing)

check_headers(check-headers scylla_tracing
  GLOB_RECURSE ${CMAKE_CURRENT_SOURCE_DIR}/*.hh)
