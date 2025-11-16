/*
 * Copyright (C) 2025-present ScyllaDB
 *
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.0 and Apache-2.0)
 */

#include "tracing/otel_tracer.hh"
#include "utils/log.hh"

#ifdef SCYLLA_ENABLE_OTEL
#include <opentelemetry/sdk/trace/tracer_provider.h>
#include <opentelemetry/sdk/trace/tracer_provider_factory.h>
#include <opentelemetry/sdk/trace/simple_processor_factory.h>
#include <opentelemetry/sdk/trace/batch_span_processor_factory.h>
#include <opentelemetry/sdk/trace/batch_span_processor_options.h>
#include <opentelemetry/sdk/trace/sampler.h>
#include <opentelemetry/sdk/trace/samplers/parent_factory.h>
#include <opentelemetry/sdk/trace/samplers/trace_id_ratio_factory.h>
#include <opentelemetry/sdk/resource/resource.h>
#include <opentelemetry/exporters/otlp/otlp_grpc_exporter_factory.h>
#include <opentelemetry/exporters/otlp/otlp_grpc_exporter_options.h>
#include <opentelemetry/exporters/otlp/otlp_http_exporter_factory.h>
#include <opentelemetry/exporters/otlp/otlp_http_exporter_options.h>
#include <opentelemetry/trace/provider.h>
#endif

#include <seastar/core/reactor.hh>

namespace tracing {

static logging::logger otel_logger("otel_tracer");

// Thread-local storage for the global tracer provider
static thread_local std::unique_ptr<otel_tracer_provider> global_tracer_provider;

otel_tracer_provider::otel_tracer_provider(const otel_config& config)
    : _config(config) {
}

future<> otel_tracer_provider::start() {
#ifdef SCYLLA_ENABLE_OTEL
    if (!_config.enabled) {
        otel_logger.info("OpenTelemetry tracing is disabled");
        return make_ready_future<>();
    }

    try {
        namespace trace_sdk = opentelemetry::sdk::trace;
        namespace otlp = opentelemetry::exporter::otlp;
        namespace resource = opentelemetry::sdk::resource;

        otel_logger.info("Initializing OpenTelemetry tracer provider");
        otel_logger.info("  Service: {}/{}", _config.service_namespace, _config.service_name);
        otel_logger.info("  Exporter: {} ({})", _config.exporter_protocol, _config.exporter_endpoint);
        otel_logger.info("  Sampling ratio: {}", _config.sampling_ratio);

        // Create resource attributes
        resource::ResourceAttributes attributes = {
            {"service.name", _config.service_name},
            {"service.namespace", _config.service_namespace},
            {"service.instance.id", _config.service_instance_id},
            {"telemetry.sdk.name", "opentelemetry"},
            {"telemetry.sdk.language", "cpp"},
            {"telemetry.sdk.version", OPENTELEMETRY_VERSION},
        };
        auto resource_ptr = resource::Resource::Create(attributes);

        // Create exporter based on protocol
        std::unique_ptr<trace_sdk::SpanExporter> exporter;
        if (_config.exporter_protocol == "grpc") {
            otlp::OtlpGrpcExporterOptions exporter_opts;
            exporter_opts.endpoint = _config.exporter_endpoint;
            exporter = otlp::OtlpGrpcExporterFactory::Create(exporter_opts);
        } else if (_config.exporter_protocol == "http") {
            otlp::OtlpHttpExporterOptions exporter_opts;
            exporter_opts.url = "http://" + _config.exporter_endpoint + "/v1/traces";
            exporter = otlp::OtlpHttpExporterFactory::Create(exporter_opts);
        } else {
            otel_logger.error("Unknown exporter protocol: {}", _config.exporter_protocol);
            return make_ready_future<>();
        }

        // Create batch span processor
        trace_sdk::BatchSpanProcessorOptions processor_opts;
        processor_opts.max_queue_size = _config.max_queue_size;
        processor_opts.max_export_batch_size = _config.max_export_batch_size;
        processor_opts.schedule_delay_millis = std::chrono::milliseconds(_config.schedule_delay_millis);

        auto processor = trace_sdk::BatchSpanProcessorFactory::Create(
            std::move(exporter), processor_opts);

        // Create sampler (parent-based trace ID ratio)
        auto sampler = trace_sdk::ParentBasedSamplerFactory::Create(
            trace_sdk::TraceIdRatioBasedSamplerFactory::Create(_config.sampling_ratio));

        // Create tracer provider
        _provider = trace_sdk::TracerProviderFactory::Create(
            std::move(processor), resource_ptr, std::move(sampler));

        // Get tracer instance
        _tracer = _provider->GetTracer(_config.service_name, OPENTELEMETRY_VERSION);

        _initialized = true;
        otel_logger.info("OpenTelemetry tracer provider initialized successfully");

    } catch (const std::exception& e) {
        otel_logger.error("Failed to initialize OpenTelemetry: {}", e.what());
        _initialized = false;
    }
#else
    if (_config.enabled) {
        otel_logger.warn("OpenTelemetry support not compiled in. Tracing disabled.");
    }
#endif

    return make_ready_future<>();
}

opentelemetry::trace::Tracer& otel_tracer_provider::get_tracer() {
#ifdef SCYLLA_ENABLE_OTEL
    if (!_tracer) {
        throw std::runtime_error("OpenTelemetry tracer not initialized");
    }
    return *_tracer;
#else
    throw std::runtime_error("OpenTelemetry support not compiled in");
#endif
}

future<> otel_tracer_provider::shutdown() {
#ifdef SCYLLA_ENABLE_OTEL
    if (_provider && _initialized) {
        otel_logger.info("Shutting down OpenTelemetry tracer provider");
        try {
            // Force flush all pending spans
            auto sdk_provider = std::static_pointer_cast<
                opentelemetry::sdk::trace::TracerProvider>(_provider);
            if (sdk_provider) {
                sdk_provider->ForceFlush();
                sdk_provider->Shutdown();
            }
            _initialized = false;
            otel_logger.info("OpenTelemetry tracer provider shut down successfully");
        } catch (const std::exception& e) {
            otel_logger.error("Error during OpenTelemetry shutdown: {}", e.what());
        }
    }
#endif
    return make_ready_future<>();
}

otel_tracer_provider::~otel_tracer_provider() {
    // Note: Shutdown should be called explicitly before destruction
    // to ensure proper cleanup
}

otel_tracer_provider& global_otel_tracer() {
    if (!global_tracer_provider) {
        throw std::runtime_error("Global OpenTelemetry tracer provider not set");
    }
    return *global_tracer_provider;
}

void set_global_otel_tracer(std::unique_ptr<otel_tracer_provider> provider) {
    global_tracer_provider = std::move(provider);
}

} // namespace tracing
