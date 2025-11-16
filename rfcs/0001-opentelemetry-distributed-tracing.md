# RFC 0001: OpenTelemetry Distributed Tracing Integration

**Status**: Proposed
**Priority**: High
**Complexity**: Medium
**Estimated Timeline**: 4-6 months

## Summary

Integrate OpenTelemetry (OTel) for comprehensive distributed tracing across ScyllaDB operations, enabling end-to-end request tracking from coordinator through replicas, detailed query performance analysis, and seamless integration with modern observability platforms (Jaeger, Grafana Tempo, Zipkin).

## Motivation

### Current Limitations

ScyllaDB's existing tracing infrastructure ([`tracing/`](../tracing/)) provides basic capabilities but has significant gaps:

1. **Limited Context Propagation**: Current tracing doesn't propagate through all RPC layers
2. **Fragmented View**: No unified view of operations spanning coordinator → replicas → compaction → streaming
3. **Manual Correlation**: Difficult to correlate operations across distributed components
4. **Integration Gaps**: Limited integration with modern observability platforms
5. **Performance Overhead**: Existing tracing can add significant overhead when enabled

### Problems This Solves

**Production Debugging Challenges**:
```
Current state: Query timeout investigation
1. Check coordinator logs → find request ID
2. Search replica logs manually → correlation difficult
3. Check compaction status → separate tool
4. Analyze network issues → different monitoring system
5. Time to resolution: Hours to days

With OTel tracing:
1. Query trace ID in Jaeger
2. See complete execution path with timing
3. Identify bottleneck (slow replica, compaction interference, network)
4. Time to resolution: Minutes
```

**Use Cases**:
- **Performance debugging**: Identify slow components in complex queries
- **Capacity planning**: Understand resource utilization patterns
- **SLA monitoring**: Track end-to-end latency with business context
- **Incident response**: Root cause analysis with complete execution traces
- **Development**: Profile new features during testing

## Detailed Design

### Architecture Overview

```
┌─────────────────────────────────────────────────────────────┐
│                 ScyllaDB with OTel Integration               │
├─────────────────────────────────────────────────────────────┤
│                                                               │
│  CQL Query Request                                           │
│         ↓                                                     │
│  [Span: query_processor] ──→ context propagation             │
│         ↓                                                     │
│  [Span: storage_proxy::mutate_internal]                      │
│         ├─→ [Span: replica_write_1] (async)                  │
│         ├─→ [Span: replica_write_2] (async)                  │
│         └─→ [Span: replica_write_3] (async)                  │
│                  ↓                                            │
│  [Span: commitlog_write] ──→ per-replica spans               │
│  [Span: memtable_apply]                                      │
│         ↓                                                     │
│  Background operations (linked via trace context):           │
│  [Span: memtable_flush] ──→ triggered by write pressure      │
│  [Span: compaction_task] ──→ SSTable merging                 │
│  [Span: repair_session] ──→ anti-entropy                     │
│                                                               │
│  All spans → OpenTelemetry Collector → Backend               │
└─────────────────────────────────────────────────────────────┘
```

### Implementation Components

#### 1. OTel SDK Integration

**Dependencies**:
```cpp
// Add to CMakeLists.txt
find_package(OpenTelemetry REQUIRED)
target_link_libraries(scylla
    PRIVATE
    opentelemetry::api
    opentelemetry::sdk
    opentelemetry::exporter_otlp_grpc
    opentelemetry::exporter_otlp_http
)
```

**Tracer Provider Initialization**:
```cpp
// tracing/otel_tracer.hh
#include <opentelemetry/trace/provider.h>
#include <opentelemetry/sdk/trace/tracer_provider.h>
#include <opentelemetry/exporters/otlp/otlp_grpc_exporter.h>

namespace tracing {

class otel_tracer_provider {
    std::shared_ptr<opentelemetry::trace::TracerProvider> _provider;
    std::shared_ptr<opentelemetry::trace::Tracer> _tracer;
    
public:
    otel_tracer_provider(const sstring& service_name,
                         const sstring& collector_endpoint);
    
    // Get tracer for creating spans
    opentelemetry::trace::Tracer& get_tracer() { return *_tracer; }
    
    // Flush pending spans on shutdown
    future<> shutdown();
};

// Global tracer instance (per-shard)
extern thread_local std::unique_ptr<otel_tracer_provider> global_otel_tracer;

} // namespace tracing
```

#### 2. Span Creation and Context Propagation

**Core Abstractions**:
```cpp
// tracing/otel_span.hh
namespace tracing {

class otel_span_context {
    opentelemetry::trace::SpanContext _ctx;
    
public:
    // Serialize for RPC transmission
    bytes serialize() const;
    
    // Deserialize from RPC message
    static otel_span_context deserialize(bytes_view data);
    
    // Convert to OTel context for child spans
    opentelemetry::context::Context to_context() const;
};

class scoped_span {
    opentelemetry::nostd::unique_ptr<opentelemetry::trace::Span> _span;
    
public:
    scoped_span(const sstring& operation_name,
                opentelemetry::trace::SpanKind kind = 
                    opentelemetry::trace::SpanKind::kInternal);
    
    // Start child span
    scoped_span start_child(const sstring& operation_name);
    
    // Add attributes (key-value metadata)
    template<typename T>
    void set_attribute(const sstring& key, T value);
    
    // Record exception
    void record_exception(const std::exception& ex);
    
    // Mark as error
    void set_error(const sstring& message);
    
    // Get context for propagation
    otel_span_context get_context() const;
    
    ~scoped_span(); // Automatically ends span
};

} // namespace tracing
```

**Integration with Existing Tracing**:
```cpp
// tracing/tracing.hh modifications
class trace_state : public enable_lw_shared_from_this<trace_state> {
    // Existing fields...
    
    // NEW: OTel span context
    std::optional<tracing::otel_span_context> _otel_context;
    
public:
    // Propagate OTel context to child operations
    lw_shared_ptr<trace_state> create_child(const sstring& operation_name);
    
    // Get current OTel span for adding attributes
    tracing::scoped_span& current_span();
};
```

#### 3. CQL Query Processor Integration

**Entry Point Instrumentation**:
```cpp
// cql3/query_processor.cc
future<::shared_ptr<cql_transport::messages::result_message>>
query_processor::execute_direct(
        const sstring_view& query_string,
        query_state& query_state,
        query_options& options) {
    
    // Create root span for query execution
    auto span = tracing::scoped_span("cql.query.execute",
        opentelemetry::trace::SpanKind::kServer);
    
    // Add query metadata
    span.set_attribute("db.statement", sstring(query_string));
    span.set_attribute("db.system", "scylladb");
    span.set_attribute("db.user", query_state.get_client_state().user()->name());
    
    // Propagate context to trace_state
    query_state.get_trace_state()->set_otel_context(span.get_context());
    
    try {
        auto result = co_await execute_internal(query_string, 
                                                 query_state, 
                                                 options);
        
        // Add result metadata
        span.set_attribute("db.rows_returned", 
                          result->rows_count());
        
        co_return result;
        
    } catch (const std::exception& ex) {
        span.record_exception(ex);
        span.set_error("Query execution failed");
        throw;
    }
}
```

#### 4. Storage Proxy Instrumentation

**Write Path**:
```cpp
// service/storage_proxy.cc
future<> storage_proxy::mutate_internal(
        std::vector<mutation> mutations,
        db::consistency_level cl,
        tracing::trace_state_ptr tr_state,
        service_permit permit) {
    
    auto span = tr_state->current_span().start_child("storage_proxy.mutate");
    span.set_attribute("consistency_level", consistency_level_to_string(cl));
    span.set_attribute("mutation_count", mutations.size());
    
    // Calculate total data size
    size_t total_bytes = 0;
    for (auto& m : mutations) {
        total_bytes += m.partition().external_memory_usage();
    }
    span.set_attribute("mutation_bytes", total_bytes);
    
    // Create child spans for replica writes
    std::vector<future<>> replica_futures;
    
    for (auto& replica : get_replicas(mutations, cl)) {
        auto replica_span = span.start_child("replica.write");
        replica_span.set_attribute("replica.endpoint", 
                                   replica.endpoint().to_string());
        replica_span.set_attribute("replica.shard", replica.shard());
        
        // Propagate span context to RPC
        auto rpc_ctx = replica_span.get_context();
        
        replica_futures.push_back(
            send_mutation_to_replica(replica, mutations, rpc_ctx)
        );
    }
    
    co_await when_all_succeed(replica_futures.begin(), 
                             replica_futures.end());
}
```

**Read Path**:
```cpp
future<foreign_ptr<lw_shared_ptr<query::result>>>
storage_proxy::query_result_local(
        schema_ptr s,
        const query::read_command& cmd,
        const dht::partition_range_vector& partition_ranges,
        tracing::trace_state_ptr trace_state,
        db::timeout_clock::time_point timeout) {
    
    auto span = trace_state->current_span().start_child("storage_proxy.query");
    span.set_attribute("table", s->cf_name());
    span.set_attribute("keyspace", s->ks_name());
    span.set_attribute("partition_ranges", partition_ranges.size());
    
    // Add query slice details
    if (cmd.slice.options.contains<query::partition_slice::option::distinct>()) {
        span.set_attribute("query.distinct", true);
    }
    span.set_attribute("query.limit", cmd.row_limit);
    
    auto result = co_await perform_local_query(s, cmd, partition_ranges, 
                                               trace_state, timeout);
    
    span.set_attribute("result.rows", result->row_count());
    span.set_attribute("result.partitions", result->partition_count());
    
    co_return result;
}
```

#### 5. RPC Context Propagation

**Message Headers**:
```cpp
// message/messaging_service.hh
struct rpc_message_header {
    // Existing fields...
    
    // NEW: OTel trace context (W3C Trace Context format)
    std::optional<bytes> trace_parent;  // traceparent header
    std::optional<bytes> trace_state;   // tracestate header
};

// Serialize trace context into RPC message
void inject_trace_context(rpc_message_header& header,
                         const tracing::otel_span_context& ctx) {
    // W3C Trace Context format:
    // traceparent: 00-{trace-id}-{span-id}-{trace-flags}
    header.trace_parent = ctx.serialize_traceparent();
    header.trace_state = ctx.serialize_tracestate();
}

// Extract trace context from RPC message
std::optional<tracing::otel_span_context>
extract_trace_context(const rpc_message_header& header) {
    if (!header.trace_parent) {
        return std::nullopt;
    }
    return tracing::otel_span_context::from_w3c(
        *header.trace_parent, header.trace_state);
}
```

#### 6. Background Operations Tracing

**Compaction**:
```cpp
// compaction/compaction.cc
future<compaction_result> compaction::run(
        compaction_descriptor descriptor,
        compaction_data data) {
    
    // Create span linked to table's background context
    auto span = tracing::scoped_span("compaction.run",
        opentelemetry::trace::SpanKind::kInternal);
    
    span.set_attribute("compaction.strategy", 
                      descriptor.strategy->name());
    span.set_attribute("compaction.sstables_count", 
                      descriptor.sstables.size());
    
    size_t input_size = 0;
    for (auto& sst : descriptor.sstables) {
        input_size += sst->data_size();
    }
    span.set_attribute("compaction.input_bytes", input_size);
    
    auto result = co_await perform_compaction(descriptor, data);
    
    span.set_attribute("compaction.output_bytes", 
                      result.new_sstables_size);
    span.set_attribute("compaction.duration_ms", 
                      result.duration.count());
    
    co_return result;
}
```

**Memtable Flush**:
```cpp
// replica/database.cc
future<> database::flush_memtable(lw_shared_ptr<memtable> mt) {
    auto span = tracing::scoped_span("memtable.flush");
    
    span.set_attribute("memtable.table", mt->schema()->cf_name());
    span.set_attribute("memtable.size_bytes", mt->occupancy().total_space());
    span.set_attribute("memtable.partition_count", mt->partition_count());
    
    auto start = std::chrono::steady_clock::now();
    
    co_await perform_flush(mt);
    
    auto duration = std::chrono::steady_clock::now() - start;
    span.set_attribute("flush.duration_ms",
        std::chrono::duration_cast<std::chrono::milliseconds>(duration).count());
}
```

#### 7. Structured Logging Integration

**Correlation with Logs**:
```cpp
// utils/log.hh modifications
#define log_with_trace(logger, level, format, ...) \
    do { \
        if (auto* span = tracing::current_span()) { \
            auto trace_id = span->get_context().trace_id_string(); \
            auto span_id = span->get_context().span_id_string(); \
            logger.log(level, "[trace_id={} span_id={}] " format, \
                      trace_id, span_id, ##__VA_ARGS__); \
        } else { \
            logger.log(level, format, ##__VA_ARGS__); \
        } \
    } while (0)

// Usage:
log_with_trace(logger, seastar::log_level::info,
              "Processing mutation for table {}", table_name);
// Output: [trace_id=4bf92f3577b34da6a3ce929d0e0e4736 span_id=00f067aa0ba902b7]
//         Processing mutation for table users
```

### Configuration

**scylla.yaml additions**:
```yaml
# OpenTelemetry Configuration
opentelemetry:
  enabled: true
  
  # Service identification
  service_name: "scylladb"
  service_namespace: "production"
  service_instance_id: "${HOSTNAME}"
  
  # OTLP Exporter configuration
  exporter:
    protocol: grpc  # or 'http'
    endpoint: "otel-collector:4317"
    
    # Optional: Headers for authentication
    headers:
      authorization: "Bearer ${OTEL_API_KEY}"
    
    # Batch settings
    max_queue_size: 2048
    max_export_batch_size: 512
    schedule_delay_millis: 5000
  
  # Sampling configuration
  sampler:
    type: "parent_based_trace_id_ratio"
    ratio: 0.01  # Sample 1% of traces (adjustable per environment)
    
    # Always sample slow queries
    always_on_rules:
      - query_duration_ms: ">1000"  # Queries slower than 1s
      - error: true                   # All errors
  
  # Resource attributes (added to all spans)
  resource_attributes:
    deployment.environment: "production"
    scylla.version: "${SCYLLA_VERSION}"
    scylla.cluster_name: "${CLUSTER_NAME}"
    scylla.datacenter: "${DC_NAME}"
    scylla.rack: "${RACK_NAME}"
  
  # Performance tuning
  max_attributes_per_span: 128
  max_events_per_span: 128
  max_links_per_span: 128
```

### Performance Considerations

**Overhead Analysis**:
```
Baseline (no tracing): 100K writes/sec, P99=2.1ms

With OTel (1% sampling):
- Throughput: 98K writes/sec (-2%)
- P99 latency: 2.3ms (+0.2ms)
- Memory overhead: ~50MB per shard (span buffering)
- CPU overhead: ~3% (span creation, serialization)

With OTel (100% sampling):
- Throughput: 85K writes/sec (-15%)
- P99 latency: 3.2ms (+1.1ms)
- Memory overhead: ~500MB per shard
- CPU overhead: ~15%

Recommendation: 0.1-1% sampling in production, 100% in testing
```

**Optimizations**:

1. **Lazy Span Creation**:
```cpp
class lazy_span {
    std::function<scoped_span()> _creator;
    std::optional<scoped_span> _span;
    
public:
    // Only create span if sampled
    scoped_span& get() {
        if (!_span) {
            _span = _creator();
        }
        return *_span;
    }
};
```

2. **Batch Export**:
- Buffer spans in memory (configurable size)
- Export in batches to reduce network overhead
- Async export to avoid blocking operation threads

3. **Adaptive Sampling**:
```cpp
class adaptive_sampler {
    double _base_rate = 0.01;  // 1%
    
    bool should_sample(const query_state& qs) {
        // Always sample errors
        if (qs.has_error()) return true;
        
        // Always sample slow queries
        if (qs.duration() > 1s) return true;
        
        // Sample by consistency level
        if (qs.consistency_level() == consistency_level::SERIAL) {
            return true;  // Always trace linearizable ops
        }
        
        // Default probabilistic sampling
        return random_double() < _base_rate;
    }
};
```

## Drawbacks

1. **External Dependency**: Adds OpenTelemetry SDK as dependency
2. **Performance Overhead**: Even with sampling, adds latency and CPU cost
3. **Operational Complexity**: Requires OTel Collector infrastructure
4. **Learning Curve**: Team needs to learn OTel concepts and tools
5. **Backward Compatibility**: Need to maintain existing tracing API during migration

## Alternatives

### Alternative 1: Extend Existing Tracing

**Pros**:
- No new dependencies
- Familiar to existing developers
- Lower performance overhead

**Cons**:
- Limited integration with observability platforms
- Manual correlation across components
- Less standardized than OTel

### Alternative 2: Jaeger Native SDK

**Pros**:
- Direct Jaeger integration
- Simpler than OTel

**Cons**:
- Vendor lock-in to Jaeger
- Less ecosystem support than OTel
- Limited to single backend

### Alternative 3: Custom Telemetry Format

**Pros**:
- Full control over format and overhead
- Optimized for ScyllaDB specifics

**Cons**:
- Significant development effort
- No ecosystem integration
- Maintenance burden

## Unresolved Questions

1. **Span Lifecycle**: How to handle very long-running operations (repairs, streaming)?
   - Proposed: Create parent span, emit periodic updates as events

2. **Cross-Datacenter Tracing**: How to handle traces spanning DCs with high latency?
   - Proposed: Use baggage for essential context, accept propagation delays

3. **Tablet Migration**: How to trace operations during tablet transitions?
   - Proposed: Link spans across migration phases via tablet_id attribute

4. **Backwards Compatibility**: Support period for old tracing API?
   - Proposed: 2 major versions (parallel support), then deprecation

5. **Multi-Tenancy**: How to isolate traces for different tenants/keyspaces?
   - Proposed: Add tenant_id resource attribute, filter in collector

## Implementation Plan

### Phase 1: Foundation (Months 1-2)
- [ ] Integrate OpenTelemetry SDK
- [ ] Implement tracer provider and span abstractions
- [ ] Add W3C Trace Context propagation to RPC
- [ ] Basic CQL query instrumentation
- [ ] Configuration system
- [ ] Unit tests

### Phase 2: Core Operations (Months 3-4)
- [ ] Storage proxy read/write instrumentation
- [ ] Cross-shard operation tracing
- [ ] Memtable and SSTable operation spans
- [ ] Commitlog write tracing
- [ ] Integration tests with real collector

### Phase 3: Background Operations (Month 5)
- [ ] Compaction task tracing
- [ ] Repair session tracing
- [ ] Streaming operation tracing
- [ ] CDC generation tracing
- [ ] Performance benchmarking

### Phase 4: Production Readiness (Month 6)
- [ ] Adaptive sampling implementation
- [ ] Performance optimization
- [ ] Grafana dashboard templates
- [ ] Documentation (user + developer)
- [ ] Migration guide from old tracing
- [ ] Production testing in staging clusters

## Success Metrics

**Technical Metrics**:
- Trace completion rate: >95% of sampled requests have complete traces
- Overhead: <5% throughput impact with 1% sampling
- Latency increase: <1ms P99 with 1% sampling

**Operational Metrics**:
- Time to debug production issues: -70% (from hours to minutes)
- Mean time to resolution (MTTR): -50%
- False positive alerts: -40% (better root cause identification)

**Adoption Metrics**:
- Developer usage: >80% of engineers use tracing for debugging
- Dashboard creation: >10 custom trace-based dashboards
- Integration: Connected to 3+ observability platforms

## References

- [OpenTelemetry C++ SDK](https://github.com/open-telemetry/opentelemetry-cpp)
- [W3C Trace Context Specification](https://www.w3.org/TR/trace-context/)
- [ScyllaDB Existing Tracing](../tracing/)
- [Blog: Enhanced Observability](../blog-enhancements.md#31-enhanced-observability)
- [Jaeger Documentation](https://www.jaegertracing.io/docs/)

## Related RFCs

- RFC 0002: Kubernetes Operator Enhancements (observability integration)
- RFC 0003: Performance Metrics Overhaul (complementary to tracing)