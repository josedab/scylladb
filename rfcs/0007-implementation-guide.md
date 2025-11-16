# RFC 0007: Multi-Tenancy and Resource Isolation - Implementation Guide

## Overview

This document provides implementation guidance for RFC 0007: Multi-Tenancy and Resource Isolation. The implementation is organized into modular components that can be integrated into ScyllaDB progressively.

## Implementation Status

**Phase 1: Foundation** ✅ COMPLETED
- Tenant registry and metadata structures
- System tables for tenant data
- Configuration framework
- Core controllers (CPU, Memory, I/O, Storage, Compaction)
- Metering and billing service

## Component Overview

### 1. Tenant Registry (`auth/tenant.hh`, `auth/tenant.cc`)

**Purpose**: Core tenant metadata and registry management

**Key Classes**:
- `tenant_id`: UUID-based tenant identifier
- `tenant_tier`: Resource quotas and priority settings
- `tenant`: Individual tenant with usage tracking
- `tenant_registry`: Central registry for all tenants

**Usage Example**:
```cpp
#include "auth/tenant.hh"

// Create tenant tier
auth::tenant_tier premium_tier;
premium_tier.name = "premium";
premium_tier.quotas.cpu_shares = 500;
premium_tier.quotas.memory_bytes = 16ULL * 1024 * 1024 * 1024; // 16GB
premium_tier.quotas.storage_bytes = 500ULL * 1024 * 1024 * 1024; // 500GB
premium_tier.priority = 8;

// Register tenant
auth::tenant_registry registry;
auth::tenant_id id{utils::UUID_gen::get_time_UUID()};
co_await registry.register_tenant(id, "acme-corp", premium_tier);

// Check quota
auto tenant = registry.get_tenant(id);
if (tenant->can_allocate_memory(1024 * 1024)) {
    tenant->account_memory(1024 * 1024);
}
```

### 2. CPU Isolation Controller (`service/tenant_cpu_controller.hh`)

**Purpose**: Per-tenant CPU scheduling and isolation

**Key Features**:
- Dedicated scheduling group per tenant
- Share-based CPU allocation
- CPU time tracking
- Operation counting

**Usage Example**:
```cpp
#include "service/tenant_cpu_controller.hh"

service::tenant_cpu_controller cpu_controller;

// Register tenant with 500 CPU shares
co_await cpu_controller.register_tenant(tenant_id, 500);

// Execute operation in tenant's scheduling group
co_await cpu_controller.with_tenant_scheduling(tenant_id, [&] {
    // This code runs in the tenant's scheduling group
    co_await process_query();
});

// Get statistics
auto stats = cpu_controller.get_stats(tenant_id);
fmt::print("CPU time: {}ns, Operations: {}\n",
           stats.cpu_time_ns, stats.operations);
```

### 3. Memory Isolation Controller (`replica/tenant_memory_controller.hh`)

**Purpose**: Per-tenant memory pools and quota enforcement

**Key Features**:
- Hard memory limits per tenant
- Category-based tracking (memtable, cache, query, compaction, streaming)
- Admission control via semaphores
- Read/write permits

**Usage Example**:
```cpp
#include "replica/tenant_memory_controller.hh"

replica::tenant_memory_controller memory_controller;

// Register tenant with 16GB limit
co_await memory_controller.register_tenant(
    tenant_id,
    16ULL * 1024 * 1024 * 1024, // 16GB limit
    100, // max read concurrency
    100  // max write concurrency
);

// Try to allocate memory
if (memory_controller.try_allocate(
    tenant_id,
    1024 * 1024, // 1MB
    replica::memory_category::query)) {

    // Memory allocated successfully
    // ... perform operation ...

    // Deallocate when done
    memory_controller.deallocate(
        tenant_id,
        1024 * 1024,
        replica::memory_category::query);
}

// Get read permit (for admission control)
auto permit = co_await memory_controller.obtain_read_permit(
    tenant_id, timeout);
```

### 4. I/O Isolation Controller (`service/tenant_io_controller.hh`)

**Purpose**: Per-tenant I/O rate limiting

**Key Features**:
- IOPS limits (read/write)
- Bandwidth limits (read/write)
- Token bucket algorithm for rate limiting
- Dynamic limit updates

**Usage Example**:
```cpp
#include "service/tenant_io_controller.hh"

service::tenant_io_controller io_controller;

// Register tenant with I/O limits
co_await io_controller.register_tenant(
    tenant_id,
    10000,  // read IOPS limit
    10000,  // write IOPS limit
    500 * 1024 * 1024,  // read bandwidth: 500 MB/s
    500 * 1024 * 1024   // write bandwidth: 500 MB/s
);

// Throttle read operation
co_await io_controller.throttle_read(tenant_id, bytes_to_read);

// Perform I/O
co_await read_data();

// Throttle write operation
co_await io_controller.throttle_write(tenant_id, bytes_to_write);
co_await write_data();
```

### 5. Storage Quotas Controller (`replica/tenant_storage_controller.hh`)

**Purpose**: Per-tenant storage quota enforcement

**Key Features**:
- Hard storage limits
- Per-keyspace usage tracking
- Allocation/deallocation accounting

**Usage Example**:
```cpp
#include "replica/tenant_storage_controller.hh"

replica::tenant_storage_controller storage_controller;

// Register tenant with 500GB quota
co_await storage_controller.register_tenant(
    tenant_id,
    500ULL * 1024 * 1024 * 1024);

// Check if write is allowed
if (storage_controller.can_write(tenant_id, sstable_size)) {
    // Account for new SSTable
    co_await storage_controller.account_allocation(
        tenant_id, sstable_size, "my_keyspace");
}

// When SSTable is deleted (e.g., after compaction)
co_await storage_controller.account_deallocation(
    tenant_id, old_sstable_size, "my_keyspace");

// Get usage stats
auto stats = storage_controller.get_stats(tenant_id);
fmt::print("Used: {} / {} bytes\n",
           stats.used_bytes, stats.quota_bytes);
```

### 6. Compaction Isolation Manager (`compaction/tenant_compaction_manager.hh`)

**Purpose**: Per-tenant compaction queuing and scheduling

**Key Features**:
- Separate compaction queue per tenant
- Priority-based scheduling
- Concurrent compaction limits
- Fair scheduling across tenants

**Usage Example**:
```cpp
#include "compaction/tenant_compaction_manager.hh"

compaction::tenant_compaction_manager compaction_manager;

// Register tenant with priority 8, max 2 concurrent compactions
co_await compaction_manager.register_tenant(tenant_id, 8, 2);

// Schedule compaction task
co_await compaction_manager.schedule_compaction(tenant_id, task_ptr);

// Fair scheduling - get next compaction from highest priority tenant
co_await compaction_manager.schedule_next_compaction();

// Mark task as completed
co_await compaction_manager.mark_task_completed(tenant_id);
```

### 7. Metering and Billing Service (`service/tenant_metering.hh`)

**Purpose**: Usage tracking and cost calculation

**Key Features**:
- Configurable pricing model
- Usage snapshot creation
- Cost calculation with breakdown
- Report generation

**Usage Example**:
```cpp
#include "service/tenant_metering.hh"

service::tenant_metering_service metering;

// Set pricing model
service::tenant_metering_service::pricing pricing;
pricing.cpu_cost_per_core_hour = 0.05;
pricing.memory_cost_per_gb_hour = 0.01;
pricing.storage_cost_per_gb_month = 0.10;
metering.set_pricing(pricing);

// Create usage snapshot
auto snapshot = metering.create_snapshot(
    tenant_id,
    cpu_time_ns,
    memory_byte_seconds,
    storage_byte_seconds,
    read_operations,
    write_operations,
    bytes_read,
    bytes_written
);

// Calculate cost
auto cost_breakdown = metering.calculate_cost_breakdown(snapshot);
fmt::print("Total cost: ${:.4f}\n", cost_breakdown.total_cost);
fmt::print("  CPU: ${:.4f}\n", cost_breakdown.cpu_cost);
fmt::print("  Memory: ${:.4f}\n", cost_breakdown.memory_cost);
fmt::print("  Storage: ${:.4f}\n", cost_breakdown.storage_cost);

// Store snapshot (would write to system.tenant_usage_history)
co_await metering.store_snapshot(snapshot);

// Generate report
auto report = co_await metering.generate_report(
    tenant_id, start_time, end_time);
```

## System Tables

The following system tables are defined in `db/system_tenant_tables.cql`:

1. **system.tenants**: Main tenant metadata and quotas
2. **system.tenant_usage_history**: Time-series usage data
3. **system.tenant_roles**: Tenant to role mapping
4. **system.tenant_keyspaces**: Tenant to keyspace mapping
5. **system.keyspace_tenants**: Reverse index for quick lookup
6. **system.tenant_service_levels**: Tenant to service level mapping
7. **system.tenant_billing_events**: Audit trail for billing events

## Configuration

Multi-tenancy configuration is defined in `conf/scylla-multi-tenancy.yaml`:

```yaml
# Enable multi-tenancy
multi_tenancy_enabled: true

# Define tiers
multi_tenancy_tiers:
  standard:
    cpu_shares: 100
    memory_mb: 2048
    storage_gb: 50
    # ... more quotas ...

# Enable metering
multi_tenancy_metering:
  enabled: true
  collection_interval_seconds: 60

# Enable isolation
multi_tenancy_isolation:
  cpu_isolation_enabled: true
  memory_isolation_enabled: true
  io_isolation_enabled: true
```

## Integration Points

To fully integrate multi-tenancy into ScyllaDB, the following integration points need to be addressed:

### 1. Authentication Layer
- Add `tenant_id` field to `service::client_state` (service/client_state.hh)
- Add `tenant_id` field to `auth::authenticated_user` (auth/authenticated_user.hh)
- Extract tenant ID from username or authentication headers

### 2. Query Path
- Pass tenant context through query execution pipeline
- Apply resource controllers at key points:
  - CPU: Execute queries in tenant scheduling group
  - Memory: Check quotas before allocating memory
  - I/O: Throttle reads/writes per tenant
  - Storage: Validate quota before writing SSTables

### 3. Connection Handling
- Modify `transport/server.cc::update_scheduling_group()` to use tenant CPU controller
- Track tenant connections and enforce limits

### 4. Compaction
- Use tenant compaction manager for scheduling
- Ensure compactions don't cross tenant boundaries

### 5. Configuration Parsing
- Add multi-tenancy config options to `db/config.hh`
- Parse `scylla-multi-tenancy.yaml`

### 6. System Keyspace
- Create system tables on startup
- Implement tenant CRUD operations

## Next Steps

### Phase 2: Integration (Months 4-7)
- [ ] Integrate tenant registry with auth service
- [ ] Add tenant context to client_state and query_state
- [ ] Integrate CPU controller with connection handling
- [ ] Integrate memory controller with query execution
- [ ] Integrate I/O controller with read/write paths
- [ ] Integrate storage controller with SSTable management
- [ ] Integration tests

### Phase 3: Advanced Features (Months 8-10)
- [ ] Integrate compaction manager with compaction subsystem
- [ ] Implement tenant-aware cache partitioning
- [ ] Add connection limits enforcement
- [ ] Comprehensive testing

### Phase 4: Metering and Operations (Months 11-14)
- [ ] Integrate metering service with periodic collection
- [ ] Implement usage report generation
- [ ] Add tenant management CQL commands
- [ ] Production validation

## Testing Strategy

### Unit Tests
Each controller should have unit tests covering:
- Registration/unregistration
- Quota enforcement
- Statistics collection
- Edge cases (unknown tenant, quota exceeded, etc.)

### Integration Tests
- Multi-tenant query execution
- Resource isolation verification
- Noisy neighbor scenarios
- Failover and recovery

### Performance Tests
- Overhead measurement
- Scalability testing (100s-1000s of tenants)
- Quota enforcement accuracy

## Documentation

Additional documentation to create:
- User guide for multi-tenancy setup
- Administrator guide for tenant management
- Monitoring and observability guide
- Troubleshooting guide

## References

- RFC 0007: Multi-Tenancy and Resource Isolation
- ScyllaDB Service Levels: service/qos/
- Seastar Scheduling Groups: seastar/core/scheduling.hh
