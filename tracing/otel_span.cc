/*
 * Copyright (C) 2025-present ScyllaDB
 *
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.0 and Apache-2.0)
 */

#include "tracing/otel_span.hh"
#include "tracing/otel_tracer.hh"
#include "utils/log.hh"

#ifdef SCYLLA_ENABLE_OTEL
#include <opentelemetry/trace/span.h>
#include <opentelemetry/trace/span_context.h>
#include <opentelemetry/trace/tracer.h>
#include <opentelemetry/trace/provider.h>
#include <opentelemetry/context/context.h>
#include <opentelemetry/nostd/unique_ptr.h>
#include <opentelemetry/nostd/string_view.h>
#include <opentelemetry/common/attribute_value.h>
#include <opentelemetry/trace/semantic_conventions.h>
#endif

#include <fmt/format.h>

namespace tracing {

static logging::logger otel_span_logger("otel_span");

//
// otel_span_context implementation
//

otel_span_context::otel_span_context()
    : _ctx(nullptr) {
}

#ifdef SCYLLA_ENABLE_OTEL
otel_span_context::otel_span_context(const opentelemetry::trace::SpanContext& ctx)
    : _ctx(std::make_unique<opentelemetry::trace::SpanContext>(ctx)) {
}
#else
otel_span_context::otel_span_context(const opentelemetry::trace::SpanContext& ctx)
    : _ctx(nullptr) {
}
#endif

otel_span_context::otel_span_context(const otel_span_context& other) {
#ifdef SCYLLA_ENABLE_OTEL
    if (other._ctx) {
        _ctx = std::make_unique<opentelemetry::trace::SpanContext>(*other._ctx);
    }
#endif
}

otel_span_context::otel_span_context(otel_span_context&& other) noexcept
    : _ctx(std::move(other._ctx)) {
}

otel_span_context& otel_span_context::operator=(const otel_span_context& other) {
#ifdef SCYLLA_ENABLE_OTEL
    if (this != &other) {
        if (other._ctx) {
            _ctx = std::make_unique<opentelemetry::trace::SpanContext>(*other._ctx);
        } else {
            _ctx.reset();
        }
    }
#endif
    return *this;
}

otel_span_context& otel_span_context::operator=(otel_span_context&& other) noexcept {
    if (this != &other) {
        _ctx = std::move(other._ctx);
    }
    return *this;
}

otel_span_context::~otel_span_context() = default;

bytes otel_span_context::serialize() const {
#ifdef SCYLLA_ENABLE_OTEL
    if (!_ctx || !_ctx->IsValid()) {
        return bytes();
    }

    // W3C Trace Context format: 00-<trace-id>-<span-id>-<trace-flags>
    // trace-id: 32 hex chars (16 bytes)
    // span-id: 16 hex chars (8 bytes)
    // trace-flags: 2 hex chars (1 byte)

    auto trace_id = _ctx->trace_id();
    auto span_id = _ctx->span_id();
    auto trace_flags = _ctx->trace_flags();

    char buffer[55]; // "00-" + 32 + "-" + 16 + "-" + 2 = 55
    std::snprintf(buffer, sizeof(buffer),
                  "00-%s-%s-%02x",
                  trace_id.ToHex().c_str(),
                  span_id.ToHex().c_str(),
                  trace_flags.flags());

    return bytes(reinterpret_cast<const int8_t*>(buffer), std::strlen(buffer));
#else
    return bytes();
#endif
}

otel_span_context otel_span_context::deserialize(bytes_view data) {
#ifdef SCYLLA_ENABLE_OTEL
    if (data.empty()) {
        return otel_span_context();
    }

    // Parse W3C Trace Context format
    std::string str(reinterpret_cast<const char*>(data.data()), data.size());

    // Expected format: 00-<trace-id>-<span-id>-<trace-flags>
    if (str.size() != 55 || str[0] != '0' || str[1] != '0' || str[2] != '-') {
        otel_span_logger.warn("Invalid W3C trace context format: {}", str);
        return otel_span_context();
    }

    try {
        std::string trace_id_str = str.substr(3, 32);
        std::string span_id_str = str.substr(36, 16);
        std::string flags_str = str.substr(53, 2);

        auto trace_id = opentelemetry::trace::TraceId();
        trace_id.CopyFromHex(opentelemetry::nostd::string_view(trace_id_str.data(), trace_id_str.size()));

        auto span_id = opentelemetry::trace::SpanId();
        span_id.CopyFromHex(opentelemetry::nostd::string_view(span_id_str.data(), span_id_str.size()));

        uint8_t flags = static_cast<uint8_t>(std::stoul(flags_str, nullptr, 16));
        auto trace_flags = opentelemetry::trace::TraceFlags(flags);

        return otel_span_context(opentelemetry::trace::SpanContext(
            trace_id, span_id, trace_flags, true /* is_remote */));

    } catch (const std::exception& e) {
        otel_span_logger.warn("Failed to parse W3C trace context: {}", e.what());
        return otel_span_context();
    }
#else
    return otel_span_context();
#endif
}

opentelemetry::context::Context otel_span_context::to_context() const {
#ifdef SCYLLA_ENABLE_OTEL
    if (_ctx) {
        return opentelemetry::context::Context{};
        // TODO: Properly create context with span context
    }
#endif
    return opentelemetry::context::Context{};
}

sstring otel_span_context::trace_id_string() const {
#ifdef SCYLLA_ENABLE_OTEL
    if (_ctx && _ctx->IsValid()) {
        return sstring(_ctx->trace_id().ToHex());
    }
#endif
    return "";
}

sstring otel_span_context::span_id_string() const {
#ifdef SCYLLA_ENABLE_OTEL
    if (_ctx && _ctx->IsValid()) {
        return sstring(_ctx->span_id().ToHex());
    }
#endif
    return "";
}

bool otel_span_context::is_valid() const {
#ifdef SCYLLA_ENABLE_OTEL
    return _ctx && _ctx->IsValid();
#else
    return false;
#endif
}

const opentelemetry::trace::SpanContext& otel_span_context::get() const {
#ifdef SCYLLA_ENABLE_OTEL
    if (!_ctx) {
        throw std::runtime_error("Span context is null");
    }
    return *_ctx;
#else
    throw std::runtime_error("OpenTelemetry support not compiled in");
#endif
}

//
// scoped_span implementation
//

#ifdef SCYLLA_ENABLE_OTEL
scoped_span::scoped_span(const sstring& operation_name,
                         opentelemetry::trace::SpanKind kind) {
    try {
        auto& tracer = global_otel_tracer().get_tracer();

        opentelemetry::trace::StartSpanOptions options;
        options.kind = kind;

        _span = tracer.StartSpan(
            opentelemetry::nostd::string_view(operation_name.data(), operation_name.size()),
            options);
    } catch (const std::exception& e) {
        otel_span_logger.debug("Failed to start span '{}': {}", operation_name, e.what());
        _span = nullptr;
    }
}

scoped_span::scoped_span(const sstring& operation_name,
                         const otel_span_context& parent_ctx,
                         opentelemetry::trace::SpanKind kind) {
    try {
        auto& tracer = global_otel_tracer().get_tracer();

        opentelemetry::trace::StartSpanOptions options;
        options.kind = kind;
        options.parent = parent_ctx.get();

        _span = tracer.StartSpan(
            opentelemetry::nostd::string_view(operation_name.data(), operation_name.size()),
            options);
    } catch (const std::exception& e) {
        otel_span_logger.debug("Failed to start child span '{}': {}", operation_name, e.what());
        _span = nullptr;
    }
}

scoped_span scoped_span::start_child(const sstring& operation_name,
                                     opentelemetry::trace::SpanKind kind) {
    // This would use the current active span as parent
    // For now, create a new root span
    return scoped_span(operation_name, kind);
}

scoped_span::scoped_span(scoped_span&& other) noexcept
    : _span(std::move(other._span))
    , _ended(other._ended) {
    other._ended = true;
}

scoped_span& scoped_span::operator=(scoped_span&& other) noexcept {
    if (this != &other) {
        end();
        _span = std::move(other._span);
        _ended = other._ended;
        other._ended = true;
    }
    return *this;
}

void scoped_span::set_attribute(const sstring& key, const sstring& value) {
    if (_span && !_ended) {
        _span->SetAttribute(
            opentelemetry::nostd::string_view(key.data(), key.size()),
            opentelemetry::nostd::string_view(value.data(), value.size()));
    }
}

void scoped_span::set_attribute(const sstring& key, int64_t value) {
    if (_span && !_ended) {
        _span->SetAttribute(
            opentelemetry::nostd::string_view(key.data(), key.size()),
            value);
    }
}

void scoped_span::set_attribute(const sstring& key, double value) {
    if (_span && !_ended) {
        _span->SetAttribute(
            opentelemetry::nostd::string_view(key.data(), key.size()),
            value);
    }
}

void scoped_span::set_attribute(const sstring& key, bool value) {
    if (_span && !_ended) {
        _span->SetAttribute(
            opentelemetry::nostd::string_view(key.data(), key.size()),
            value);
    }
}

void scoped_span::record_exception(const std::exception& ex) {
    if (_span && !_ended) {
        _span->AddEvent("exception", {
            {"exception.type", typeid(ex).name()},
            {"exception.message", ex.what()}
        });
        set_attribute("error", true);
    }
}

void scoped_span::set_error(const sstring& message) {
    if (_span && !_ended) {
        _span->SetStatus(opentelemetry::trace::StatusCode::kError,
                        opentelemetry::nostd::string_view(message.data(), message.size()));
        set_attribute("error", true);
    }
}

void scoped_span::add_event(const sstring& name, const sstring& message) {
    if (_span && !_ended) {
        if (message.empty()) {
            _span->AddEvent(opentelemetry::nostd::string_view(name.data(), name.size()));
        } else {
            _span->AddEvent(
                opentelemetry::nostd::string_view(name.data(), name.size()),
                {{"message", opentelemetry::nostd::string_view(message.data(), message.size())}});
        }
    }
}

otel_span_context scoped_span::get_context() const {
    if (_span) {
        return otel_span_context(_span->GetContext());
    }
    return otel_span_context();
}

void scoped_span::end() {
    if (_span && !_ended) {
        _span->End();
        _ended = true;
    }
}

bool scoped_span::is_valid() const {
    return _span != nullptr && !_ended;
}

scoped_span::~scoped_span() {
    end();
}

#else

// No-op implementations when OpenTelemetry is not enabled

scoped_span::scoped_span(const sstring& operation_name,
                         opentelemetry::trace::SpanKind kind)
    : _span(nullptr), _ended(true) {
}

scoped_span::scoped_span(const sstring& operation_name,
                         const otel_span_context& parent_ctx,
                         opentelemetry::trace::SpanKind kind)
    : _span(nullptr), _ended(true) {
}

scoped_span scoped_span::start_child(const sstring& operation_name,
                                     opentelemetry::trace::SpanKind kind) {
    return scoped_span(operation_name, kind);
}

scoped_span::scoped_span(scoped_span&& other) noexcept
    : _span(nullptr), _ended(true) {
}

scoped_span& scoped_span::operator=(scoped_span&& other) noexcept {
    return *this;
}

void scoped_span::set_attribute(const sstring& key, const sstring& value) {}
void scoped_span::set_attribute(const sstring& key, int64_t value) {}
void scoped_span::set_attribute(const sstring& key, double value) {}
void scoped_span::set_attribute(const sstring& key, bool value) {}
void scoped_span::record_exception(const std::exception& ex) {}
void scoped_span::set_error(const sstring& message) {}
void scoped_span::add_event(const sstring& name, const sstring& message) {}
otel_span_context scoped_span::get_context() const { return otel_span_context(); }
void scoped_span::end() {}
bool scoped_span::is_valid() const { return false; }
scoped_span::~scoped_span() = default;

#endif

//
// Helper functions
//

std::optional<scoped_span> maybe_start_span(const sstring& operation_name,
                                            opentelemetry::trace::SpanKind kind) {
#ifdef SCYLLA_ENABLE_OTEL
    try {
        if (global_otel_tracer().is_enabled()) {
            return scoped_span(operation_name, kind);
        }
    } catch (const std::exception& e) {
        // Global tracer not initialized
    }
#endif
    return std::nullopt;
}

std::optional<scoped_span> maybe_start_child_span(
    const sstring& operation_name,
    const std::optional<otel_span_context>& parent_ctx,
    opentelemetry::trace::SpanKind kind) {
#ifdef SCYLLA_ENABLE_OTEL
    try {
        if (global_otel_tracer().is_enabled()) {
            if (parent_ctx && parent_ctx->is_valid()) {
                return scoped_span(operation_name, *parent_ctx, kind);
            } else {
                return scoped_span(operation_name, kind);
            }
        }
    } catch (const std::exception& e) {
        // Global tracer not initialized
    }
#endif
    return std::nullopt;
}

} // namespace tracing
