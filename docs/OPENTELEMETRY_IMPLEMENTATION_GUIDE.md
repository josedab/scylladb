# OpenTelemetry Implementation Guide for Developers

This guide helps ScyllaDB developers add OpenTelemetry tracing to new and existing code.

## Quick Start

### Adding Tracing to a Function

```cpp
#include "tracing/otel_span.hh"

#ifdef SCYLLA_ENABLE_OTEL
#include <opentelemetry/trace/span_startoptions.h>
#endif

future<> my_operation() {
    // Create a span (no-op if tracing disabled)
    auto span = tracing::maybe_start_span("my_operation",
        opentelemetry::trace::SpanKind::kInternal);

    if (span) {
        span->set_attribute("operation.type", "custom");
        span->set_attribute("items.count", item_count);
    }

    try {
        co_await do_work();

        if (span) {
            span->set_attribute("result.status", "success");
        }
    } catch (const std::exception& e) {
        if (span) {
            span->record_exception(e);
            span->set_error("Operation failed");
        }
        throw;
    }
    // Span automatically ends when it goes out of scope
}
```

### Integrating with Existing Trace State

```cpp
future<> process_with_trace_state(trace_state_ptr trace_state) {
    // The trace_state already contains an optional OTel span
    if (trace_state) {
        auto& otel_span = trace_state->otel_span();
        if (otel_span) {
            otel_span->set_attribute("keyspace", ks_name);
            otel_span->add_event("processing.started");
        }
    }

    co_await perform_operation();

    if (trace_state) {
        auto& otel_span = trace_state->otel_span();
        if (otel_span) {
            otel_span->add_event("processing.completed");
        }
    }
}
```

### Creating Child Spans

```cpp
future<> parent_operation(trace_state_ptr trace_state) {
    // Parent span is in trace_state
    if (trace_state) {
        auto& parent_span = trace_state->otel_span();
        if (parent_span) {
            parent_span->set_attribute("parent.op", "coordinator");
        }
    }

    // Create child span for sub-operation
    auto child_span = tracing::maybe_start_span("child_operation",
        opentelemetry::trace::SpanKind::kInternal);

    if (child_span) {
        child_span->set_attribute("child.op", "replica_query");
        co_await query_replicas();
    }
}
```

## Span Kinds

Choose the appropriate span kind:

- **`kInternal`**: Internal operations (compaction, memtable flush)
- **`kServer`**: Entry points (CQL query processing)
- **`kClient`**: Outgoing RPC calls (replica writes)
- **`kProducer`**: Async task creation
- **`kConsumer`**: Async task processing

```cpp
// Server span (entry point)
auto server_span = tracing::maybe_start_span("cql.query.execute",
    opentelemetry::trace::SpanKind::kServer);

// Client span (outgoing RPC)
auto client_span = tracing::maybe_start_span("replica.write",
    opentelemetry::trace::SpanKind::kClient);
```

## Attribute Naming Conventions

Follow OpenTelemetry semantic conventions:

### Database Attributes

```cpp
span->set_attribute("db.system", "scylladb");
span->set_attribute("db.statement", query_string);
span->set_attribute("db.user", user_name);
span->set_attribute("db.name", keyspace);
span->set_attribute("db.operation", "SELECT");
```

### Network Attributes

```cpp
span->set_attribute("net.peer.name", replica_host);
span->set_attribute("net.peer.port", replica_port);
span->set_attribute("net.transport", "tcp");
```

### Custom Scylla Attributes

Use `scylla.` prefix for ScyllaDB-specific attributes:

```cpp
span->set_attribute("scylla.consistency_level", "QUORUM");
span->set_attribute("scylla.partition_count", 42);
span->set_attribute("scylla.shard", shard_id);
span->set_attribute("scylla.compaction.strategy", "STCS");
span->set_attribute("scylla.tablet.id", tablet_id);
```

## Events

Add events for significant milestones:

```cpp
span->add_event("cache.lookup");
span->add_event("cache.miss", "Key not found in cache");
span->add_event("compaction.started");
span->add_event("sstable.flush.completed");
```

## Error Handling

Always record exceptions and mark spans as errors:

```cpp
try {
    co_await risky_operation();
} catch (const timeout_exception& e) {
    if (span) {
        span->record_exception(e);
        span->set_error("Operation timed out");
        span->set_attribute("timeout.duration_ms", timeout_ms);
    }
    throw;
} catch (const std::exception& e) {
    if (span) {
        span->record_exception(e);
        span->set_error(fmt::format("Unexpected error: {}", e.what()));
    }
    throw;
}
```

## RPC Context Propagation

When making RPC calls, propagate the span context:

```cpp
// Sender side
future<> send_to_replica(const mutation& m, trace_state_ptr trace_state) {
    std::optional<otel_span_context> otel_ctx;

    if (trace_state) {
        auto& span = trace_state->otel_span();
        if (span && span->is_valid()) {
            otel_ctx = span->get_context();
        }
    }

    // Send context in RPC message
    message msg;
    if (otel_ctx) {
        msg.otel_context = otel_ctx->serialize();
    }

    co_await send_message(msg);
}

// Receiver side
future<> handle_replica_write(const message& msg) {
    trace_state_ptr trace_state;

    if (!msg.otel_context.empty()) {
        // Deserialize and create child span
        auto parent_ctx = otel_span_context::deserialize(msg.otel_context);

        auto span = tracing::maybe_start_child_span(
            "replica.handle_write",
            parent_ctx,
            opentelemetry::trace::SpanKind::kServer);

        if (span) {
            // Create trace_state and attach span
            trace_state = tracing::create_session(/*...*/);
            trace_state->otel_span() = std::move(*span);
        }
    }

    co_await process_write(trace_state);
}
```

## Best Practices

### DO:

✅ Use `maybe_start_span()` which returns `std::nullopt` when tracing is disabled
✅ Check if span is valid before adding attributes
✅ Use RAII pattern - spans auto-end when destroyed
✅ Add attributes that help debugging
✅ Record all exceptions
✅ Use semantic conventions for standard attributes
✅ Keep attribute cardinality low (avoid unique IDs)

### DON'T:

❌ Don't create spans unconditionally
❌ Don't forget to check `#ifdef SCYLLA_ENABLE_OTEL` for OTel types
❌ Don't add high-cardinality attributes (e.g., unique request IDs)
❌ Don't create too many spans (overhead)
❌ Don't use spans for metrics (use metrics framework)
❌ Don't assume tracing is always enabled

## Conditional Compilation

Always guard OpenTelemetry type usage:

```cpp
#include "tracing/otel_span.hh"

#ifdef SCYLLA_ENABLE_OTEL
#include <opentelemetry/trace/span_startoptions.h>
#endif

// Usage is fine without guards - the library handles it
auto span = tracing::maybe_start_span("operation",
    opentelemetry::trace::SpanKind::kInternal);
```

## Testing

### Unit Tests

```cpp
#include "tracing/otel_tracer.hh"

BOOST_AUTO_TEST_CASE(test_span_creation) {
    // Set up test tracer
    tracing::otel_config config;
    config.enabled = true;
    config.sampling_ratio = 1.0;  // 100% for testing

    auto tracer = std::make_unique<tracing::otel_tracer_provider>(config);
    tracer->start().get();
    tracing::set_global_otel_tracer(std::move(tracer));

    // Test span creation
    auto span = tracing::maybe_start_span("test.operation",
        opentelemetry::trace::SpanKind::kInternal);

    BOOST_REQUIRE(span.has_value());
    BOOST_REQUIRE(span->is_valid());

    span->set_attribute("test.attr", "value");
    span->end();
}
```

### Integration Tests

Create test fixtures with OpenTelemetry collector:

```cpp
class otel_test_fixture {
public:
    otel_test_fixture() {
        // Start in-memory collector
        _collector = start_test_collector();

        // Configure tracer
        tracing::otel_config config;
        config.enabled = true;
        config.exporter_endpoint = "localhost:14317";
        config.sampling_ratio = 1.0;

        init_tracing(config);
    }

    std::vector<span_data> get_collected_spans() {
        return _collector->get_spans();
    }

private:
    std::unique_ptr<test_collector> _collector;
};
```

## Performance Considerations

### Sampling Decision

Make sampling decision early:

```cpp
// Good: Early decision
if (should_trace()) {
    auto span = tracing::maybe_start_span("operation",
        opentelemetry::trace::SpanKind::kInternal);
    // ... expensive attribute gathering ...
}

// Bad: Always gather data
auto expensive_data = gather_debug_info();  // Always runs
if (span) {
    span->set_attribute("debug.info", expensive_data);
}
```

### Lazy Attribute Evaluation

```cpp
// Use lambda for expensive attributes
if (span) {
    if (logger.is_enabled(log_level::debug)) {
        span->set_attribute("debug.data",
            expensive_debug_computation());
    }
}
```

### Batch Operations

For loops, don't create span per iteration:

```cpp
// Good: One span for the operation
auto span = tracing::maybe_start_span("process_batch",
    opentelemetry::trace::SpanKind::kInternal);

size_t processed = 0;
for (auto& item : items) {
    process_item(item);
    ++processed;
}

if (span) {
    span->set_attribute("items.processed", processed);
}
```

## Debugging

### Enable Debug Logging

In `scylla.yaml`:

```yaml
logger:
  - name: otel_tracer
    level: trace
  - name: otel_span
    level: trace
```

### Check Span Creation

```cpp
auto span = tracing::maybe_start_span("test",
    opentelemetry::trace::SpanKind::kInternal);

if (!span) {
    tracing_logger.debug("Span not created - tracing may be disabled");
} else {
    tracing_logger.debug("Span created: {} / {}",
        span->get_context().trace_id_string(),
        span->get_context().span_id_string());
}
```

## Common Patterns

### Request Handler Pattern

```cpp
future<result> handle_request(request req, trace_state_ptr trace) {
    auto span = tracing::maybe_start_span("handle_request",
        opentelemetry::trace::SpanKind::kServer);

    if (span) {
        span->set_attribute("request.id", req.id);
        span->set_attribute("request.type", req.type);
    }

    try {
        auto result = co_await process_request(req, trace);

        if (span) {
            span->set_attribute("result.size", result.size());
        }

        co_return result;
    } catch (const std::exception& e) {
        if (span) {
            span->record_exception(e);
            span->set_error("Request failed");
        }
        throw;
    }
}
```

### Background Task Pattern

```cpp
future<> background_compaction(table_info table) {
    auto span = tracing::maybe_start_span("compaction.task",
        opentelemetry::trace::SpanKind::kInternal);

    if (span) {
        span->set_attribute("table.name", table.name);
        span->set_attribute("table.keyspace", table.keyspace);
        span->add_event("compaction.started");
    }

    auto start = std::chrono::steady_clock::now();

    co_await perform_compaction(table);

    if (span) {
        auto duration = std::chrono::steady_clock::now() - start;
        span->set_attribute("compaction.duration_ms",
            std::chrono::duration_cast<std::chrono::milliseconds>(duration).count());
        span->add_event("compaction.completed");
    }
}
```

## Resources

- [OpenTelemetry Tracing Documentation](./OPENTELEMETRY_TRACING.md)
- [RFC 0001: OpenTelemetry Distributed Tracing](../rfcs/0001-opentelemetry-distributed-tracing.md)
- [OpenTelemetry Semantic Conventions](https://opentelemetry.io/docs/specs/semconv/)

## Getting Help

- Check existing instrumentation examples in `cql3/` and `service/`
- Ask in #tracing channel
- Review RFC 0001 for design decisions
- Consult OpenTelemetry documentation for best practices
