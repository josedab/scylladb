/*
 * Copyright (C) 2025-present ScyllaDB
 *
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.0 and Apache-2.0)
 */

#pragma once

#include <memory>
#include <seastar/core/sstring.hh>
#include <seastar/core/future.hh>
#include <seastar/core/sharded.hh>
#include "seastarx.hh"

// Forward declarations for OpenTelemetry types to avoid exposing OTel headers
// in the public API
namespace opentelemetry {
namespace trace {
class TracerProvider;
class Tracer;
} // namespace trace

namespace sdk {
namespace trace {
class TracerProvider;
} // namespace trace
} // namespace sdk
} // namespace opentelemetry

namespace tracing {

/**
 * @brief Configuration for OpenTelemetry tracer provider
 */
struct otel_config {
    bool enabled = false;
    sstring service_name = "scylladb";
    sstring service_namespace = "default";
    sstring service_instance_id;
    sstring exporter_protocol = "grpc"; // "grpc" or "http"
    sstring exporter_endpoint = "localhost:4317";
    double sampling_ratio = 0.01; // 1% by default
    size_t max_queue_size = 2048;
    size_t max_export_batch_size = 512;
    size_t schedule_delay_millis = 5000;
    size_t max_attributes_per_span = 128;
    size_t max_events_per_span = 128;
    size_t max_links_per_span = 128;
};

/**
 * @brief OpenTelemetry tracer provider for ScyllaDB
 *
 * This class manages the lifecycle of the OpenTelemetry tracer provider
 * and provides access to tracers for creating spans. It is designed to be
 * sharded across all Seastar cores.
 */
class otel_tracer_provider {
private:
    std::shared_ptr<opentelemetry::sdk::trace::TracerProvider> _provider;
    std::shared_ptr<opentelemetry::trace::Tracer> _tracer;
    otel_config _config;
    bool _initialized = false;

public:
    /**
     * @brief Construct a new otel tracer provider object
     *
     * @param config Configuration for the tracer provider
     */
    explicit otel_tracer_provider(const otel_config& config);

    /**
     * @brief Initialize the tracer provider
     *
     * This method sets up the OpenTelemetry SDK, configures exporters,
     * and establishes the global tracer provider.
     *
     * @return future<> that resolves when initialization is complete
     */
    future<> start();

    /**
     * @brief Get the tracer instance for creating spans
     *
     * @return Reference to the tracer instance
     */
    opentelemetry::trace::Tracer& get_tracer();

    /**
     * @brief Check if the tracer provider is enabled
     *
     * @return true if enabled, false otherwise
     */
    bool is_enabled() const {
        return _config.enabled && _initialized;
    }

    /**
     * @brief Get the sampling ratio
     *
     * @return double sampling ratio (0.0 to 1.0)
     */
    double get_sampling_ratio() const {
        return _config.sampling_ratio;
    }

    /**
     * @brief Shutdown the tracer provider
     *
     * Flushes all pending spans and shuts down the exporter.
     *
     * @return future<> that resolves when shutdown is complete
     */
    future<> shutdown();

    ~otel_tracer_provider();
};

/**
 * @brief Get the global OpenTelemetry tracer provider instance
 *
 * This is a per-shard instance of the tracer provider.
 *
 * @return Reference to the global tracer provider
 */
otel_tracer_provider& global_otel_tracer();

/**
 * @brief Set the global OpenTelemetry tracer provider instance
 *
 * @param provider Unique pointer to the tracer provider
 */
void set_global_otel_tracer(std::unique_ptr<otel_tracer_provider> provider);

} // namespace tracing
