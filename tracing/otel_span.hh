/*
 * Copyright (C) 2025-present ScyllaDB
 *
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.0 and Apache-2.0)
 */

#pragma once

#include <memory>
#include <optional>
#include <string>
#include <seastar/core/sstring.hh>
#include <seastar/util/variant_utils.hh>
#include "bytes.hh"
#include "seastarx.hh"

// Forward declarations for OpenTelemetry types
namespace opentelemetry {
namespace trace {
class Span;
class SpanContext;
enum class SpanKind : uint8_t;
} // namespace trace

namespace context {
class Context;
} // namespace context

namespace nostd {
template<typename T>
class unique_ptr;
} // namespace nostd
} // namespace opentelemetry

namespace tracing {

/**
 * @brief Wrapper around OpenTelemetry SpanContext for serialization
 *
 * This class encapsulates the OpenTelemetry SpanContext and provides
 * methods for serialization/deserialization for RPC transmission.
 */
class otel_span_context {
private:
    std::unique_ptr<opentelemetry::trace::SpanContext> _ctx;

public:
    otel_span_context();
    explicit otel_span_context(const opentelemetry::trace::SpanContext& ctx);
    otel_span_context(const otel_span_context& other);
    otel_span_context(otel_span_context&& other) noexcept;
    otel_span_context& operator=(const otel_span_context& other);
    otel_span_context& operator=(otel_span_context&& other) noexcept;
    ~otel_span_context();

    /**
     * @brief Serialize the span context to bytes for RPC transmission
     *
     * Uses W3C Trace Context format (traceparent).
     *
     * @return Serialized span context
     */
    bytes serialize() const;

    /**
     * @brief Deserialize a span context from bytes
     *
     * @param data Serialized span context data
     * @return Deserialized span context
     */
    static otel_span_context deserialize(bytes_view data);

    /**
     * @brief Convert to OpenTelemetry context for creating child spans
     *
     * @return OpenTelemetry context object
     */
    opentelemetry::context::Context to_context() const;

    /**
     * @brief Get the trace ID as a hex string
     *
     * @return Trace ID string
     */
    sstring trace_id_string() const;

    /**
     * @brief Get the span ID as a hex string
     *
     * @return Span ID string
     */
    sstring span_id_string() const;

    /**
     * @brief Check if the context is valid
     *
     * @return true if valid, false otherwise
     */
    bool is_valid() const;

    /**
     * @brief Get the underlying OpenTelemetry SpanContext
     *
     * @return Reference to the SpanContext
     */
    const opentelemetry::trace::SpanContext& get() const;
};

/**
 * @brief RAII wrapper for OpenTelemetry spans
 *
 * This class provides a convenient C++ interface for creating and managing
 * OpenTelemetry spans. The span is automatically ended when the object is
 * destroyed (RAII pattern).
 */
class scoped_span {
private:
    opentelemetry::nostd::unique_ptr<opentelemetry::trace::Span> _span;
    bool _ended = false;

public:
    /**
     * @brief Construct a new root span
     *
     * @param operation_name Name of the operation being traced
     * @param kind Kind of span (Internal, Server, Client, Producer, Consumer)
     */
    explicit scoped_span(const sstring& operation_name,
                        opentelemetry::trace::SpanKind kind);

    /**
     * @brief Construct a child span from a parent context
     *
     * @param operation_name Name of the operation being traced
     * @param parent_ctx Parent span context
     * @param kind Kind of span
     */
    scoped_span(const sstring& operation_name,
                const otel_span_context& parent_ctx,
                opentelemetry::trace::SpanKind kind);

    /**
     * @brief Construct a child span from the current active span
     *
     * @param operation_name Name of the operation being traced
     * @param kind Kind of span
     */
    static scoped_span start_child(const sstring& operation_name,
                                   opentelemetry::trace::SpanKind kind);

    // Non-copyable but movable
    scoped_span(const scoped_span&) = delete;
    scoped_span& operator=(const scoped_span&) = delete;
    scoped_span(scoped_span&& other) noexcept;
    scoped_span& operator=(scoped_span&& other) noexcept;

    /**
     * @brief Set a string attribute on the span
     *
     * @param key Attribute key
     * @param value Attribute value
     */
    void set_attribute(const sstring& key, const sstring& value);

    /**
     * @brief Set an integer attribute on the span
     *
     * @param key Attribute key
     * @param value Attribute value
     */
    void set_attribute(const sstring& key, int64_t value);

    /**
     * @brief Set a double attribute on the span
     *
     * @param key Attribute key
     * @param value Attribute value
     */
    void set_attribute(const sstring& key, double value);

    /**
     * @brief Set a boolean attribute on the span
     *
     * @param key Attribute key
     * @param value Attribute value
     */
    void set_attribute(const sstring& key, bool value);

    /**
     * @brief Record an exception on the span
     *
     * @param ex The exception to record
     */
    void record_exception(const std::exception& ex);

    /**
     * @brief Mark the span as an error
     *
     * @param message Error message
     */
    void set_error(const sstring& message);

    /**
     * @brief Add an event to the span
     *
     * @param name Event name
     * @param message Event message
     */
    void add_event(const sstring& name, const sstring& message = "");

    /**
     * @brief Get the span context for propagation
     *
     * @return Span context
     */
    otel_span_context get_context() const;

    /**
     * @brief Explicitly end the span
     *
     * This is called automatically by the destructor if not called explicitly.
     */
    void end();

    /**
     * @brief Check if the span is valid (not null)
     *
     * @return true if valid, false otherwise
     */
    bool is_valid() const;

    /**
     * @brief Destructor - automatically ends the span
     */
    ~scoped_span();
};

/**
 * @brief Create a new span or return a no-op span if tracing is disabled
 *
 * This is the primary entry point for creating spans in ScyllaDB code.
 *
 * @param operation_name Name of the operation
 * @param kind Kind of span
 * @return scoped_span object
 */
std::optional<scoped_span> maybe_start_span(const sstring& operation_name,
                                            opentelemetry::trace::SpanKind kind);

/**
 * @brief Start a child span if parent context is present
 *
 * @param operation_name Name of the operation
 * @param parent_ctx Optional parent context
 * @param kind Kind of span
 * @return Optional scoped_span
 */
std::optional<scoped_span> maybe_start_child_span(
    const sstring& operation_name,
    const std::optional<otel_span_context>& parent_ctx,
    opentelemetry::trace::SpanKind kind);

} // namespace tracing
