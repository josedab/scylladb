#
# Copyright 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
#

# FindOpenTelemetry
# ----------------
# Find the OpenTelemetry C++ SDK
#
# This module defines:
#  OpenTelemetry_FOUND - system has OpenTelemetry
#  OpenTelemetry::api - OpenTelemetry API library
#  OpenTelemetry::sdk - OpenTelemetry SDK library
#  OpenTelemetry::exporter_otlp_grpc - OTLP gRPC exporter
#  OpenTelemetry::exporter_otlp_http - OTLP HTTP exporter

find_package(PkgConfig QUIET)

# Try to find OpenTelemetry using pkg-config
pkg_check_modules(PC_OTEL QUIET opentelemetry-cpp)

# Find the API library
find_library(OTEL_API_LIBRARY
  NAMES opentelemetry_api otel_api
  HINTS
    ${PC_OTEL_LIBDIR}
    ${PC_OTEL_LIBRARY_DIRS}
  PATH_SUFFIXES lib)

# Find the SDK library
find_library(OTEL_SDK_LIBRARY
  NAMES opentelemetry_trace otel_trace
  HINTS
    ${PC_OTEL_LIBDIR}
    ${PC_OTEL_LIBRARY_DIRS}
  PATH_SUFFIXES lib)

# Find the OTLP gRPC exporter library
find_library(OTEL_OTLP_GRPC_EXPORTER_LIBRARY
  NAMES opentelemetry_exporter_otlp_grpc otel_exporter_otlp_grpc
  HINTS
    ${PC_OTEL_LIBDIR}
    ${PC_OTEL_LIBRARY_DIRS}
  PATH_SUFFIXES lib)

# Find the OTLP HTTP exporter library
find_library(OTEL_OTLP_HTTP_EXPORTER_LIBRARY
  NAMES opentelemetry_exporter_otlp_http otel_exporter_otlp_http
  HINTS
    ${PC_OTEL_LIBDIR}
    ${PC_OTEL_LIBRARY_DIRS}
  PATH_SUFFIXES lib)

# Find the include directory
find_path(OTEL_INCLUDE_DIR
  NAMES opentelemetry/trace/provider.h
  HINTS
    ${PC_OTEL_INCLUDEDIR}
    ${PC_OTEL_INCLUDE_DIRS}
  PATH_SUFFIXES include)

mark_as_advanced(
  OTEL_API_LIBRARY
  OTEL_SDK_LIBRARY
  OTEL_OTLP_GRPC_EXPORTER_LIBRARY
  OTEL_OTLP_HTTP_EXPORTER_LIBRARY
  OTEL_INCLUDE_DIR)

include(FindPackageHandleStandardArgs)

find_package_handle_standard_args(OpenTelemetry
  REQUIRED_VARS
    OTEL_API_LIBRARY
    OTEL_SDK_LIBRARY
    OTEL_INCLUDE_DIR
  VERSION_VAR PC_OTEL_VERSION)

if(OpenTelemetry_FOUND)
  # Create OpenTelemetry::api target
  if(NOT TARGET OpenTelemetry::api)
    add_library(OpenTelemetry::api UNKNOWN IMPORTED)
    set_target_properties(OpenTelemetry::api
      PROPERTIES
        IMPORTED_LOCATION ${OTEL_API_LIBRARY}
        INTERFACE_INCLUDE_DIRECTORIES ${OTEL_INCLUDE_DIR})
  endif()

  # Create OpenTelemetry::sdk target
  if(NOT TARGET OpenTelemetry::sdk)
    add_library(OpenTelemetry::sdk UNKNOWN IMPORTED)
    set_target_properties(OpenTelemetry::sdk
      PROPERTIES
        IMPORTED_LOCATION ${OTEL_SDK_LIBRARY}
        INTERFACE_INCLUDE_DIRECTORIES ${OTEL_INCLUDE_DIR}
        INTERFACE_LINK_LIBRARIES OpenTelemetry::api)
  endif()

  # Create OpenTelemetry::exporter_otlp_grpc target if found
  if(OTEL_OTLP_GRPC_EXPORTER_LIBRARY AND NOT TARGET OpenTelemetry::exporter_otlp_grpc)
    add_library(OpenTelemetry::exporter_otlp_grpc UNKNOWN IMPORTED)
    set_target_properties(OpenTelemetry::exporter_otlp_grpc
      PROPERTIES
        IMPORTED_LOCATION ${OTEL_OTLP_GRPC_EXPORTER_LIBRARY}
        INTERFACE_INCLUDE_DIRECTORIES ${OTEL_INCLUDE_DIR}
        INTERFACE_LINK_LIBRARIES OpenTelemetry::sdk)
  endif()

  # Create OpenTelemetry::exporter_otlp_http target if found
  if(OTEL_OTLP_HTTP_EXPORTER_LIBRARY AND NOT TARGET OpenTelemetry::exporter_otlp_http)
    add_library(OpenTelemetry::exporter_otlp_http UNKNOWN IMPORTED)
    set_target_properties(OpenTelemetry::exporter_otlp_http
      PROPERTIES
        IMPORTED_LOCATION ${OTEL_OTLP_HTTP_EXPORTER_LIBRARY}
        INTERFACE_INCLUDE_DIRECTORIES ${OTEL_INCLUDE_DIR}
        INTERFACE_LINK_LIBRARIES OpenTelemetry::sdk)
  endif()
endif()
