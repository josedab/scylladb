# OpenTelemetry Distributed Tracing in ScyllaDB

## Overview

This implementation adds comprehensive distributed tracing support to ScyllaDB using the OpenTelemetry standard. It enables end-to-end request tracking from coordinator through replicas, detailed query performance analysis, and seamless integration with modern observability platforms.

## Features

### Phase 1: Foundation (Implemented)

- ✅ OpenTelemetry SDK integration with optional dependency
- ✅ Tracer provider and span abstractions
- ✅ Integration with existing trace_state infrastructure
- ✅ Configuration system via scylla.yaml
- ✅ W3C Trace Context format support for RPC propagation

### Future Phases (RFC 0001)

- Phase 2: CQL query processor and storage proxy instrumentation
- Phase 3: Background operations tracing (compaction, memtable flush, repair)
- Phase 4: Production optimizations and monitoring dashboards

## Architecture

The OpenTelemetry integration follows a layered architecture:

```
┌─────────────────────────────────────────────────────────────┐
│                 ScyllaDB with OTel Integration               │
├─────────────────────────────────────────────────────────────┤
│                                                               │
│  CQL Query Request                                           │
│         ↓                                                     │
│  [trace_state + otel_span] ──→ context propagation           │
│         ↓                                                     │
│  [storage_proxy operations]                                  │
│         ├─→ [replica_write_1] (async)                        │
│         ├─→ [replica_write_2] (async)                        │
│         └─→ [replica_write_3] (async)                        │
│                                                               │
│  All spans → OpenTelemetry Collector → Backend               │
└─────────────────────────────────────────────────────────────┘
```

## Components

### 1. Tracer Provider (`tracing/otel_tracer.hh/cc`)

Manages the lifecycle of the OpenTelemetry tracer provider:

- Initializes OpenTelemetry SDK
- Configures OTLP exporters (gRPC or HTTP)
- Sets up sampling strategies
- Provides per-shard tracer instances

### 2. Span Abstractions (`tracing/otel_span.hh/cc`)

RAII wrappers for OpenTelemetry spans:

- `otel_span_context`: Encapsulates span context for RPC transmission
- `scoped_span`: Automatic span lifecycle management
- W3C Trace Context serialization/deserialization

### 3. Trace State Integration (`tracing/trace_state.hh`)

Extends existing trace infrastructure:

- Optional `scoped_span` for active tracing sessions
- Parent context propagation
- Seamless integration with existing tracing APIs

## Building with OpenTelemetry Support

### Prerequisites

Install OpenTelemetry C++ SDK:

```bash
# Ubuntu/Debian
sudo apt-get install libopentelemetry-dev

# Or build from source
git clone https://github.com/open-telemetry/opentelemetry-cpp
cd opentelemetry-cpp
mkdir build && cd build
cmake -DCMAKE_BUILD_TYPE=Release \
      -DWITH_OTLP_GRPC=ON \
      -DWITH_OTLP_HTTP=ON \
      -DBUILD_TESTING=OFF \
      ..
make -j$(nproc)
sudo make install
```

### Build ScyllaDB with OpenTelemetry

```bash
# Configure with OpenTelemetry enabled
./configure.py --mode=release --enable-dpdk=no

# Build with OpenTelemetry support
cmake -DSCYLLA_ENABLE_OPENTELEMETRY=ON .
ninja

# Or using the build script
./build.sh --enable-otel
```

## Configuration

### Basic Configuration

Add to `scylla.yaml`:

```yaml
opentelemetry:
  enabled: true
  service_name: "scylladb"
  service_namespace: "production"
  service_instance_id: "${HOSTNAME}"

  exporter:
    protocol: "grpc"
    endpoint: "localhost:4317"
    max_queue_size: 2048
    max_export_batch_size: 512
    schedule_delay_millis: 5000

  sampler:
    ratio: 0.01  # 1% sampling
```

### Advanced Configuration

```yaml
opentelemetry:
  enabled: true
  service_name: "scylladb"
  service_namespace: "production"
  service_instance_id: "scylla-node-1"

  exporter:
    protocol: "grpc"
    endpoint: "otel-collector.monitoring.svc:4317"

    # Optional authentication
    headers:
      authorization: "Bearer ${OTEL_API_KEY}"

  sampler:
    # Sample 0.1% in production
    ratio: 0.001

  # Resource attributes appear on all spans
  resource_attributes:
    deployment.environment: "production"
    scylla.cluster_name: "prod-cluster"
    scylla.datacenter: "us-east-1"
    scylla.rack: "rack1"

  # Performance tuning
  max_attributes_per_span: 128
  max_events_per_span: 128
  max_links_per_span: 128
```

## Setting Up OpenTelemetry Collector

### Docker Compose Example

```yaml
version: '3'
services:
  otel-collector:
    image: otel/opentelemetry-collector-contrib:latest
    command: ["--config=/etc/otel-collector-config.yaml"]
    volumes:
      - ./otel-collector-config.yaml:/etc/otel-collector-config.yaml
    ports:
      - "4317:4317"   # OTLP gRPC
      - "4318:4318"   # OTLP HTTP
      - "8888:8888"   # Metrics endpoint

  jaeger:
    image: jaegertracing/all-in-one:latest
    ports:
      - "16686:16686" # Jaeger UI
      - "14250:14250" # gRPC
```

### Collector Configuration

```yaml
# otel-collector-config.yaml
receivers:
  otlp:
    protocols:
      grpc:
        endpoint: 0.0.0.0:4317
      http:
        endpoint: 0.0.0.0:4318

processors:
  batch:
    timeout: 10s
    send_batch_size: 1024

exporters:
  jaeger:
    endpoint: jaeger:14250
    tls:
      insecure: true

service:
  pipelines:
    traces:
      receivers: [otlp]
      processors: [batch]
      exporters: [jaeger]
```

## Usage Examples

### Programmatic Span Creation

```cpp
#include "tracing/otel_span.hh"

// Create a span (automatically ends when scope exits)
auto span = tracing::maybe_start_span("my.operation",
    opentelemetry::trace::SpanKind::kInternal);

if (span) {
    // Add attributes
    span->set_attribute("user.id", user_id);
    span->set_attribute("query.type", "SELECT");
    span->set_attribute("rows.returned", 42);

    // Add events
    span->add_event("cache.miss", "Cache lookup failed");

    // Record exceptions
    try {
        // ... operation ...
    } catch (const std::exception& e) {
        span->record_exception(e);
        throw;
    }
}
// Span automatically ends here
```

### Integration with Trace State

```cpp
// In query processing
void process_query(trace_state_ptr trace_state) {
    if (trace_state) {
        auto& otel_span = trace_state->otel_span();
        if (otel_span) {
            otel_span->set_attribute("keyspace", ks_name);
            otel_span->set_attribute("table", cf_name);
        }
    }
}
```

## Viewing Traces

### Jaeger UI

1. Navigate to http://localhost:16686
2. Select "scylladb" service
3. Search for traces by:
   - Time range
   - Service name
   - Operation name
   - Tags (e.g., `db.statement="SELECT * FROM users"`)

### Grafana Tempo

1. Configure Grafana datasource pointing to Tempo
2. Use TraceQL queries:
   ```
   {resource.service.name="scylladb"}
   | duration > 1s
   ```

## Performance Considerations

### Sampling Strategies

- **Development**: `ratio: 1.0` (100% - all requests traced)
- **Staging**: `ratio: 0.1` (10% - good coverage)
- **Production**: `ratio: 0.01` (1% - low overhead)
- **High-volume production**: `ratio: 0.001` (0.1%)

### Overhead Analysis

Based on RFC benchmarks:

| Sampling Rate | Throughput Impact | P99 Latency Impact | Memory Overhead |
|---------------|-------------------|-------------------|-----------------|
| 1% (0.01)     | -2%               | +0.2ms            | ~50MB/shard     |
| 100% (1.0)    | -15%              | +1.1ms            | ~500MB/shard    |

### Optimization Tips

1. **Use adaptive sampling**: Sample 100% of errors and slow queries
2. **Batch export**: Default settings batch spans to reduce network overhead
3. **Limit attributes**: Keep span attributes focused on debugging value
4. **Monitor collector**: Ensure collector can handle the load

## Troubleshooting

### Common Issues

#### OpenTelemetry not available at compile time

```
Error: OpenTelemetry support not compiled in
```

**Solution**: Rebuild with `-DSCYLLA_ENABLE_OPENTELEMETRY=ON`

#### Cannot connect to collector

```
Failed to export spans: Connection refused
```

**Solutions**:
- Verify collector is running: `docker ps | grep otel-collector`
- Check endpoint configuration in `scylla.yaml`
- Verify network connectivity: `telnet otel-collector 4317`

#### No traces appearing in backend

1. Check ScyllaDB logs for OpenTelemetry initialization
2. Verify sampling ratio isn't too low
3. Check collector logs for errors
4. Verify collector configuration exports to backend

### Debug Logging

Enable debug logging in `scylla.yaml`:

```yaml
logger:
  - name: otel_tracer
    level: debug
  - name: otel_span
    level: debug
```

## Semantic Conventions

The implementation follows OpenTelemetry semantic conventions:

### Database Operations

- `db.system`: "scylladb"
- `db.statement`: CQL query text
- `db.user`: Client user name
- `db.name`: Keyspace name
- `db.operation`: Operation type (SELECT, INSERT, etc.)

### Network Attributes

- `net.peer.name`: Replica hostname
- `net.peer.port`: Replica port
- `net.peer.shard`: Target shard ID

### Custom Attributes

- `scylla.consistency_level`: Query consistency level
- `scylla.mutation_count`: Number of mutations
- `scylla.partition_count`: Number of partitions
- `scylla.compaction.strategy`: Compaction strategy name

## References

- [RFC 0001: OpenTelemetry Distributed Tracing](../rfcs/0001-opentelemetry-distributed-tracing.md)
- [OpenTelemetry C++ SDK](https://github.com/open-telemetry/opentelemetry-cpp)
- [W3C Trace Context Specification](https://www.w3.org/TR/trace-context/)
- [OpenTelemetry Semantic Conventions](https://opentelemetry.io/docs/specs/semconv/)

## Future Enhancements

See RFC 0001 for the complete roadmap:

- **Phase 2**: CQL query processor and storage proxy instrumentation
- **Phase 3**: Background operations tracing (compaction, repair, streaming)
- **Phase 4**: Adaptive sampling, Grafana dashboards, production hardening

## Contributing

When adding new instrumentation:

1. Use `maybe_start_span()` to respect tracing configuration
2. Add relevant semantic convention attributes
3. Record exceptions with `record_exception()`
4. Keep attribute cardinality low (avoid unique IDs as attribute values)
5. Document custom attributes in this file

## License

Copyright (C) 2025-present ScyllaDB

SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.0 and Apache-2.0)
