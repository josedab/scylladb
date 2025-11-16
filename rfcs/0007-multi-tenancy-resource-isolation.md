# RFC 0007: Multi-Tenancy and Resource Isolation

**Status**: Proposed
**Priority**: Medium
**Complexity**: High
**Estimated Timeline**: 10-14 months

## Summary

Implement comprehensive multi-tenancy support with strong tenant isolation including per-tenant resource quotas (CPU, memory, I/O, storage), priority-based scheduling, cost allocation and chargeback capabilities, enabling SaaS deployments where multiple customers share ScyllaDB infrastructure safely.

## Motivation

### Current Multi-Tenancy Limitations

ScyllaDB's existing service levels ([`service/qos/`](../service/qos/)) provide basic QoS but lack comprehensive multi-tenancy features:

1. **No Hard Quotas**: Cannot enforce strict resource limits per tenant
2. **Limited Isolation**: Noisy neighbor problems (one tenant impacts others)
3. **No Cost Allocation**: Cannot track resource usage per tenant for billing
4. **Shared Resources**: Compaction, cache, memory pools shared globally
5. **Security Gaps**: No tenant-level encryption or access control

**Market Opportunity**:
```
Database-as-a-Service (DBaaS) market: $25B (2024)
SaaS requirements:
- Strong tenant isolation
- Predictable performance per tenant
- Usage-based billing
- Self-service provisioning

ScyllaDB blockers for SaaS:
- Resource quotas not enforced
- Performance interference between tenants
- No built-in metering
```

### Problems This Solves

**Scenario 1: SaaS Platform with 1000 Tenants**
```
Current approach (separate cluster per tenant):
- Infrastructure: 1000 clusters × 3 nodes = 3000 nodes
- Utilization: 10-20% average (massive waste)
- Cost: $500K/month
- Operations: 1000 clusters to manage

With multi-tenancy:
- Infrastructure: 1 cluster × 100 nodes = 100 nodes
- Utilization: 70-80% (efficient)
- Cost: $50K/month
- Operations: 1 cluster to manage

Savings: $450K/month (90%)
```

**Scenario 2: Noisy Neighbor Problem**
```
Current: Tenant A runs expensive query
- Impact: All tenants see latency spike
- SLA violation: Affects all customers
- Resolution: Manual intervention

With isolation:
- Impact: Only Tenant A affected
- SLA: Other tenants unaffected
- Resolution: Automatic throttling
```

## Detailed Design

### Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│              Multi-Tenancy Architecture                          │
├─────────────────────────────────────────────────────────────────┤
│                                                                   │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │                   Tenant Registry                            │ │
│  │  • Tenant metadata (ID, name, tier, quotas)                 │ │
│  │  • Resource allocation tracking                              │ │
│  │  • Billing/metering integration                              │ │
│  └────────────────────┬────────────────────────────────────────┘ │
│                       │                                           │
│  ┌────────────────────▼────────────────────────────────────────┐ │
│  │              Resource Controllers                            │ │
│  ├──────────────────────────────────────────────────────────────┤ │
│  │                                                               │ │
│  │  CPU Controller                                              │ │
│  │  • Per-tenant scheduling groups                              │ │
│  │  • Share-based allocation                                    │ │
│  │  • Priority enforcement                                       │ │
│  │                                                               │ │
│  │  Memory Controller                                           │ │
│  │  • Per-tenant memory pools                                   │ │
│  │  • Quota enforcement                                         │ │
│  │  • OOM isolation                                             │ │
│  │                                                               │ │
│  │  I/O Controller                                              │ │
│  │  • Per-tenant I/O priorities                                 │ │
│  │  • Bandwidth allocation                                      │ │
│  │  • IOPS throttling                                           │ │
│  │                                                               │ │
│  │  Storage Controller                                          │ │
│  │  • Per-tenant storage quotas                                 │ │
│  │  • Usage tracking                                            │ │
│  │  • Compaction isolation                                      │ │
│  └──────────────────────────────────────────────────────────────┘ │
│                                                                   │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │              Metering & Billing                              │ │
│  │  • Real-time resource usage tracking                         │ │
│  │  • Cost calculation (compute, storage, I/O)                  │ │
│  │  • Usage reports and alerts                                  │ │
│  └─────────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────┘
```

### 1. Tenant Registry and Metadata

**Tenant configuration storage**:
```cpp
// auth/tenant.hh

namespace auth {

struct tenant_id {
    utils::UUID id;
    
    bool operator==(const tenant_id& other) const {
        return id == other.id;
    }
};

struct tenant_tier {
    sstring name;  // e.g., "free", "standard", "premium", "enterprise"
    
    // Resource quotas
    struct quotas {
        // CPU (shares, not hard limit to allow bursting)
        uint32_t cpu_shares = 100;
        
        // Memory (hard limit)
        uint64_t memory_bytes = 1024 * 1024 * 1024;  // 1GB default
        
        // Storage (hard limit)
        uint64_t storage_bytes = 10ULL * 1024 * 1024 * 1024;  // 10GB
        
        // I/O limits
        uint32_t read_iops = 1000;
        uint32_t write_iops = 1000;
        uint64_t read_bandwidth_bytes_per_sec = 10 * 1024 * 1024;  // 10MB/s
        uint64_t write_bandwidth_bytes_per_sec = 10 * 1024 * 1024;
        
        // Connection limits
        uint32_t max_connections = 100;
        
        // Query limits
        uint32_t max_concurrent_queries = 50;
        std::chrono::milliseconds query_timeout = 30s;
    } quotas;
    
    // Priority (higher = more resources during contention)
    uint8_t priority = 5;  // 1-10 scale
};

class tenant {
    tenant_id _id;
    sstring _name;
    tenant_tier _tier;
    
    // Current resource usage
    struct usage {
        std::atomic<uint64_t> memory_bytes{0};
        std::atomic<uint64_t> storage_bytes{0};
        std::atomic<uint64_t> total_reads{0};
        std::atomic<uint64_t> total_writes{0};
        std::atomic<uint32_t> active_connections{0};
    } _usage;
    
public:
    tenant_id id() const { return _id; }
    const tenant_tier& tier() const { return _tier; }
    
    // Check if operation allowed under quota
    bool can_allocate_memory(uint64_t bytes) const {
        return _usage.memory_bytes.load() + bytes <= 
               _tier.quotas.memory_bytes;
    }
    
    bool can_allocate_storage(uint64_t bytes) const {
        return _usage.storage_bytes.load() + bytes <=
               _tier.quotas.storage_bytes;
    }
    
    // Update usage
    void account_memory(int64_t delta) {
        _usage.memory_bytes.fetch_add(delta);
    }
    
    void account_storage(int64_t delta) {
        _usage.storage_bytes.fetch_add(delta);
    }
};

class tenant_registry {
    std::unordered_map<tenant_id, lw_shared_ptr<tenant>> _tenants;
    
public:
    // Register new tenant
    future<> register_tenant(
        tenant_id id,
        sstring name,
        tenant_tier tier);
    
    // Look up tenant
    lw_shared_ptr<tenant> get_tenant(tenant_id id);
    
    // List all tenants
    std::vector<lw_shared_ptr<tenant>> all_tenants() const;
};

} // namespace auth
```

**System table for tenant metadata**:
```cql
-- Auto-created by ScyllaDB
CREATE TABLE system.tenants (
    tenant_id uuid PRIMARY KEY,
    tenant_name text,
    tier_name text,
    
    -- Quotas
    cpu_shares int,
    memory_bytes bigint,
    storage_bytes bigint,
    read_iops int,
    write_iops int,
    
    -- Current usage
    current_memory_bytes bigint,
    current_storage_bytes bigint,
    
    -- Billing
    created_at timestamp,
    billing_enabled boolean,
    
    -- Metadata
    metadata map<text, text>
);

-- Usage tracking
CREATE TABLE system.tenant_usage_history (
    tenant_id uuid,
    bucket_time timestamp,  -- Hour boundary
    
    -- Aggregated metrics
    total_reads bigint,
    total_writes bigint,
    bytes_read bigint,
    bytes_written bigint,
    
    -- Peak usage
    peak_memory_bytes bigint,
    peak_storage_bytes bigint,
    peak_connections int,
    
    PRIMARY KEY (tenant_id, bucket_time)
) WITH CLUSTERING ORDER BY (bucket_time DESC)
  AND default_time_to_live = 7776000;  -- 90 days
```

### 2. CPU Isolation via Scheduling Groups

**Per-tenant scheduling groups**:
```cpp
// service/tenant_cpu_controller.hh

class tenant_cpu_controller {
    struct tenant_scheduling_context {
        tenant_id tenant;
        seastar::scheduling_group sg;
        uint32_t shares;
        
        // Statistics
        std::atomic<uint64_t> cpu_time_ns{0};
        std::atomic<uint64_t> operations{0};
    };
    
    std::unordered_map<tenant_id, tenant_scheduling_context> _contexts;
    
public:
    // Create scheduling group for tenant
    future<> register_tenant(
        tenant_id id,
        uint32_t shares) {
        
        auto sg = co_await seastar::create_scheduling_group(
            format("tenant_{}", id.id),
            static_cast<float>(shares));
        
        _contexts[id] = tenant_scheduling_context{
            .tenant = id,
            .sg = sg,
            .shares = shares,
        };
    }
    
    // Execute operation in tenant's scheduling group
    template<typename Func>
    auto with_tenant_scheduling(tenant_id id, Func&& func) {
        auto it = _contexts.find(id);
        if (it == _contexts.end()) {
            throw std::runtime_error(
                format("Unknown tenant: {}", id.id));
        }
        
        auto& ctx = it->second;
        
        // Switch to tenant's scheduling group
        return seastar::with_scheduling_group(ctx.sg, [&ctx, func = std::move(func)] () mutable {
            // Track CPU time
            auto start = std::chrono::steady_clock::now();
            
            auto result = func();
            
            auto elapsed = std::chrono::steady_clock::now() - start;
            ctx.cpu_time_ns.fetch_add(
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    elapsed).count());
            ctx.operations.fetch_add(1);
            
            return result;
        });
    }
    
    // Update shares dynamically
    future<> update_shares(tenant_id id, uint32_t new_shares) {
        auto it = _contexts.find(id);
        if (it == _contexts.end()) {
            co_return;
        }
        
        it->second.shares = new_shares;
        co_await it->second.sg.set_shares(static_cast<float>(new_shares));
    }
};

} // namespace service
```

### 3. Memory Isolation

**Per-tenant memory pools**:
```cpp
// replica/tenant_memory_controller.hh

class tenant_memory_controller {
    struct tenant_memory_pool {
        tenant_id tenant;
        
        // Quota
        uint64_t limit_bytes;
        
        // Current usage
        std::atomic<uint64_t> allocated_bytes{0};
        
        // Breakdown
        std::atomic<uint64_t> memtable_bytes{0};
        std::atomic<uint64_t> cache_bytes{0};
        std::atomic<uint64_t> query_bytes{0};
        
        // Semaphores for admission control
        seastar::semaphore read_semaphore;
        seastar::semaphore write_semaphore;
    };
    
    std::unordered_map<tenant_id, tenant_memory_pool> _pools;
    
public:
    // Allocate memory for tenant
    bool try_allocate(
        tenant_id id,
        uint64_t bytes,
        memory_category category) {
        
        auto it = _pools.find(id);
        if (it == _pools.end()) {
            return false;
        }
        
        auto& pool = it->second;
        
        // Check quota
        auto current = pool.allocated_bytes.load();
        if (current + bytes > pool.limit_bytes) {
            // Quota exceeded
            log.warn("Tenant {} exceeded memory quota: {} + {} > {}",
                     id.id, current, bytes, pool.limit_bytes);
            return false;
        }
        
        // Account allocation
        pool.allocated_bytes.fetch_add(bytes);
        
        switch (category) {
        case memory_category::memtable:
            pool.memtable_bytes.fetch_add(bytes);
            break;
        case memory_category::cache:
            pool.cache_bytes.fetch_add(bytes);
            break;
        case memory_category::query:
            pool.query_bytes.fetch_add(bytes);
            break;
        }
        
        return true;
    }
    
    // Deallocate memory
    void deallocate(
        tenant_id id,
        uint64_t bytes,
        memory_category category) {
        
        auto it = _pools.find(id);
        if (it == _pools.end()) {
            return;
        }
        
        auto& pool = it->second;
        pool.allocated_bytes.fetch_sub(bytes);
        
        switch (category) {
        case memory_category::memtable:
            pool.memtable_bytes.fetch_sub(bytes);
            break;
        case memory_category::cache:
            pool.cache_bytes.fetch_sub(bytes);
            break;
        case memory_category::query:
            pool.query_bytes.fetch_sub(bytes);
            break;
        }
    }
    
    // Obtain query permit with tenant quota check
    future<reader_permit> obtain_reader_permit(
        tenant_id id,
        table& tbl,
        const char* op_name,
        db::timeout_clock::time_point timeout) {
        
        auto it = _pools.find(id);
        if (it == _pools.end()) {
            throw std::runtime_error("Unknown tenant");
        }
        
        auto& pool = it->second;
        
        // Acquire semaphore (limits concurrent queries)
        auto units = co_await pool.read_semaphore.wait(
            1, timeout);
        
        // Estimate memory cost
        auto estimated_cost = tbl.estimate_read_memory_cost();
        
        // Check if can allocate
        if (!try_allocate(id, estimated_cost, 
                         memory_category::query)) {
            // Quota exceeded, reject query
            throw std::runtime_error("Tenant memory quota exceeded");
        }
        
        // Create permit with deallocator
        co_return reader_permit(
            tbl.schema(),
            op_name,
            estimated_cost,
            [this, id, estimated_cost] {
                deallocate(id, estimated_cost, 
                          memory_category::query);
            });
    }
};

enum class memory_category {
    memtable,
    cache,
    query,
    compaction,
    streaming,
};

} // namespace replica
```

### 4. I/O Isolation

**Per-tenant I/O scheduling**:
```cpp
// service/tenant_io_controller.hh

class tenant_io_controller {
    struct tenant_io_context {
        tenant_id tenant;
        
        // I/O quotas
        uint32_t read_iops_limit;
        uint32_t write_iops_limit;
        uint64_t read_bw_limit_bytes_per_sec;
        uint64_t write_bw_limit_bytes_per_sec;
        
        // Token bucket for rate limiting
        struct token_bucket {
            std::atomic<double> tokens{0};
            double rate;  // Tokens per second
            double capacity;  // Max tokens
            std::chrono::steady_clock::time_point last_update;
            
            bool try_consume(double amount) {
                auto now = std::chrono::steady_clock::now();
                auto elapsed = std::chrono::duration_cast<
                    std::chrono::milliseconds>(
                        now - last_update).count() / 1000.0;
                
                // Refill tokens
                auto new_tokens = std::min(
                    tokens.load() + (rate * elapsed),
                    capacity);
                tokens.store(new_tokens);
                last_update = now;
                
                // Try to consume
                if (new_tokens >= amount) {
                    tokens.fetch_sub(amount);
                    return true;
                }
                return false;
            }
        };
        
        token_bucket read_iops_bucket;
        token_bucket write_iops_bucket;
        token_bucket read_bw_bucket;
        token_bucket write_bw_bucket;
    };
    
    std::unordered_map<tenant_id, tenant_io_context> _contexts;
    
public:
    // Throttle I/O operation
    future<> throttle_read(
        tenant_id id,
        uint64_t bytes) {
        
        auto& ctx = _contexts[id];
        
        // Check IOPS limit
        while (!ctx.read_iops_bucket.try_consume(1.0)) {
            // Rate limited, wait
            co_await seastar::sleep(1ms);
        }
        
        // Check bandwidth limit
        while (!ctx.read_bw_bucket.try_consume(
            static_cast<double>(bytes))) {
            co_await seastar::sleep(1ms);
        }
    }
    
    future<> throttle_write(
        tenant_id id,
        uint64_t bytes) {
        
        auto& ctx = _contexts[id];
        
        while (!ctx.write_iops_bucket.try_consume(1.0)) {
            co_await seastar::sleep(1ms);
        }
        
        while (!ctx.write_bw_bucket.try_consume(
            static_cast<double>(bytes))) {
            co_await seastar::sleep(1ms);
        }
    }
};

} // namespace service
```

### 5. Storage Quotas and Isolation

**Per-tenant storage tracking**:
```cpp
// replica/tenant_storage_controller.hh

class tenant_storage_controller {
    struct tenant_storage {
        tenant_id tenant;
        uint64_t quota_bytes;
        std::atomic<uint64_t> used_bytes{0};
        
        // Per-keyspace usage
        std::unordered_map<sstring, uint64_t> keyspace_usage;
    };
    
    std::unordered_map<tenant_id, tenant_storage> _storage;
    
public:
    // Check if write allowed
    bool can_write(
        tenant_id id,
        uint64_t bytes) {
        
        auto it = _storage.find(id);
        if (it == _storage.end()) {
            return false;
        }
        
        auto& ts = it->second;
        return ts.used_bytes.load() + bytes <= ts.quota_bytes;
    }
    
    // Account for SSTable write
    future<> account_sstable_write(
        tenant_id id,
        shared_sstable sst) {
        
        auto size = sst->bytes_on_disk();
        
        auto it = _storage.find(id);
        if (it == _storage.end()) {
            throw std::runtime_error("Unknown tenant");
        }
        
        auto& ts = it->second;
        
        if (!can_write(id, size)) {
            throw std::runtime_error(
                format("Tenant {} storage quota exceeded", id.id));
        }
        
        ts.used_bytes.fetch_add(size);
        
        auto ks = sst->get_schema()->ks_name();
        ts.keyspace_usage[ks] += size;
        
        co_return;
    }
    
    // Account for SSTable deletion (compaction output)
    future<> account_sstable_deletion(
        tenant_id id,
        shared_sstable sst) {
        
        auto size = sst->bytes_on_disk();
        
        auto it = _storage.find(id);
        if (it != _storage.end()) {
            it->second.used_bytes.fetch_sub(size);
            
            auto ks = sst->get_schema()->ks_name();
            it->second.keyspace_usage[ks] -= size;
        }
        
        co_return;
    }
};

} // namespace replica
```

### 6. Compaction Isolation

**Per-tenant compaction queues**:
```cpp
// compaction/tenant_compaction_manager.hh

class tenant_compaction_manager {
    struct tenant_compaction_queue {
        tenant_id tenant;
        
        // Separate queue per tenant
        std::vector<compaction_task_executor*> pending_tasks;
        
        // Resource allocation
        uint32_t max_concurrent_compactions = 2;
        uint32_t active_compactions = 0;
        
        // Priority
        uint8_t priority;
    };
    
    std::unordered_map<tenant_id, tenant_compaction_queue> _queues;
    
public:
    // Schedule compaction for tenant
    future<> schedule_compaction(
        tenant_id id,
        compaction_task_executor* task) {
        
        auto& queue = _queues[id];
        queue.pending_tasks.push_back(task);
        
        // Try to start task if capacity available
        co_await try_start_next_task(id);
    }
    
private:
    future<> try_start_next_task(tenant_id id) {
        auto& queue = _queues[id];
        
        if (queue.active_compactions >= 
            queue.max_concurrent_compactions) {
            co_return;  // At capacity
        }
        
        if (queue.pending_tasks.empty()) {
            co_return;  // Nothing to do
        }
        
        // Select highest priority task
        auto task = queue.pending_tasks.front();
        queue.pending_tasks.erase(queue.pending_tasks.begin());
        
        queue.active_compactions++;
        
        // Execute task
        co_await task->perform().finally([&queue] {
            queue.active_compactions--;
        });
        
        // Try to start another
        co_await try_start_next_task(id);
    }
    
    // Fair scheduling across tenants
    future<> schedule_next_compaction() {
        // Priority-based round-robin
        
        std::vector<tenant_id> candidates;
        for (auto& [id, queue] : _queues) {
            if (!queue.pending_tasks.empty() &&
                queue.active_compactions < 
                queue.max_concurrent_compactions) {
                candidates.push_back(id);
            }
        }
        
        if (candidates.empty()) {
            co_return;
        }
        
        // Sort by priority
        std::sort(candidates.begin(), candidates.end(),
            [this](const tenant_id& a, const tenant_id& b) {
                return _queues[a].priority > _queues[b].priority;
            });
        
        // Start task for highest priority tenant
        co_await try_start_next_task(candidates[0]);
    }
};

} // namespace compaction
```

### 7. Metering and Billing

**Usage tracking and cost calculation**:
```cpp
// service/tenant_metering.hh

class tenant_metering_service {
    struct usage_snapshot {
        tenant_id tenant;
        std::chrono::system_clock::time_point timestamp;
        
        // Resource usage
        uint64_t cpu_time_ns;
        uint64_t memory_byte_seconds;  // Integral of memory over time
        uint64_t storage_byte_seconds;
        uint64_t read_operations;
        uint64_t write_operations;
        uint64_t bytes_read;
        uint64_t bytes_written;
    };
    
    // Pricing model
    struct pricing {
        double cpu_cost_per_core_hour = 0.05;           // $0.05 per core-hour
        double memory_cost_per_gb_hour = 0.01;          // $0.01 per GB-hour
        double storage_cost_per_gb_month = 0.10;        // $0.10 per GB-month
        double read_cost_per_million = 0.001;           // $0.001 per 1M reads
        double write_cost_per_million = 0.002;          // $0.002 per 1M writes
        double network_cost_per_gb = 0.01;              // $0.01 per GB
    };
    
    pricing _pricing;
    
public:
    // Calculate cost for usage snapshot
    double calculate_cost(const usage_snapshot& snapshot) const {
        double total_cost = 0.0;
        
        // CPU cost
        auto cpu_hours = snapshot.cpu_time_ns / 
                        (3600.0 * 1e9);  // ns to hours
        total_cost += cpu_hours * _pricing.cpu_cost_per_core_hour;
        
        // Memory cost
        auto memory_gb_hours = snapshot.memory_byte_seconds /
                              (1024.0 * 1024.0 * 1024.0 * 3600.0);
        total_cost += memory_gb_hours * _pricing.memory_cost_per_gb_hour;
        
        // Storage cost (prorated to hourly)
        auto storage_gb_hours = snapshot.storage_byte_seconds /
                               (1024.0 * 1024.0 * 1024.0 * 3600.0);
        auto storage_gb_month = storage_gb_hours * 730.0;  // Avg hours/month
        total_cost += storage_gb_month * _pricing.storage_cost_per_gb_month;
        
        // Operation costs
        total_cost += (snapshot.read_operations / 1e6) * 
                     _pricing.read_cost_per_million;
        total_cost += (snapshot.write_operations / 1e6) * 
                     _pricing.write_cost_per_million;
        
        // Network costs
        auto network_gb = (snapshot.bytes_read + snapshot.bytes_written) /
                         (1024.0 * 1024.0 * 1024.0);
        total_cost += network_gb * _pricing.network_cost_per_gb;
        
        return total_cost;
    }
    
    // Generate usage report
    future<usage_report> generate_report(
        tenant_id id,
        std::chrono::system_clock::time_point start,
        std::chrono::system_clock::time_point end) {
        
        // Query usage history
        auto query = format(
            "SELECT * FROM system.tenant_usage_history "
            "WHERE tenant_id = ? AND bucket_time >= ? AND bucket_time < ?");
        
        auto results = co_await execute_internal(query, {id, start, end});
        
        usage_report report{
            .tenant = id,
            .period_start = start,
            .period_end = end,
        };
        
        for (auto& row : results) {
            usage_snapshot snapshot{
                .tenant = id,
                .timestamp = row.get_timestamp("bucket_time"),
                .read_operations = row.get_bigint("total_reads"),
                .write_operations = row.get_bigint("total_writes"),
                .bytes_read = row.get_bigint("bytes_read"),
                .bytes_written = row.get_bigint("bytes_written"),
            };
            
            report.snapshots.push_back(snapshot);
            report.total_cost += calculate_cost(snapshot);
        }
        
        co_return report;
    }
};

struct usage_report {
    tenant_id tenant;
    std::chrono::system_clock::time_point period_start;
    std::chrono::system_clock::time_point period_end;
    
    std::vector<usage_snapshot> snapshots;
    double total_cost;
    
    // Breakdown by resource
    double cpu_cost;
    double memory_cost;
    double storage_cost;
    double operation_cost;
    double network_cost;
};

} // namespace service
```

## Configuration

**Enable multi-tenancy**:
```yaml
# scylla.yaml
multi_tenancy:
  enabled: true
  
  # Default tier for unknown tenants
  default_tier: standard
  
  # Tier definitions
  tiers:
    free:
      cpu_shares: 50
      memory_mb: 512
      storage_gb: 5
      read_iops: 100
      write_iops: 100
      max_connections: 10
    
    standard:
      cpu_shares: 100
      memory_mb: 2048
      storage_gb: 50
      read_iops: 1000
      write_iops: 1000
      max_connections: 100
    
    premium:
      cpu_shares: 500
      memory_mb: 16384
      storage_gb: 500
      read_iops: 10000
      write_iops: 10000
      max_connections: 1000
    
    enterprise:
      cpu_shares: 2000
      memory_mb: 65536
      storage_gb: 5000
      read_iops: 100000
      write_iops: 100000
      max_connections: 10000
  
  # Metering
  metering:
    enabled: true
    collection_interval_seconds: 60
    aggregation_interval_hours: 1
  
  # Billing integration
  billing:
    enabled: false
    export_format: json
    export_path: /var/lib/scylla/billing/
```

**Tenant management via CQL**:
```cql
-- Create tenant
INSERT INTO system.tenants (
    tenant_id,
    tenant_name,
    tier_name,
    cpu_shares,
    memory_bytes,
    storage_bytes
) VALUES (
    uuid(),
    'acme-corp',
    'premium',
    500,
    17179869184,  -- 16GB
    536870912000  -- 500GB
);

-- Update tenant tier
UPDATE system.tenants 
SET tier_name = 'enterprise',
    cpu_shares = 2000,
    memory_bytes = 68719476736  -- 64GB
WHERE tenant_id = ?;

-- Get tenant usage
SELECT * FROM system.tenant_usage_history
WHERE tenant_id = ?
  AND bucket_time >= ?
  AND bucket_time < ?;
```

## Performance Impact

### Overhead Analysis

```
Baseline (no multi-tenancy):
- Throughput: 100K ops/sec/shard
- P99 latency: 2.1ms
- Memory overhead: 0
- CPU overhead: 0

With multi-tenancy (100 tenants):
- Throughput: 98K ops/sec/shard (-2%)
- P99 latency: 2.3ms (+0.2ms)
- Memory overhead: ~50MB per shard (tenant metadata)
- CPU overhead: ~3% (quota checking, metering)

Acceptable trade-off for SaaS economics
```

## Drawbacks

1. **Complexity**: Significant engineering effort across all subsystems
2. **Performance Overhead**: Quota checks add latency
3. **Operational Burden**: Managing many tenants
4. **Testing**: Complex interaction scenarios
5. **Security**: Additional attack surface

## Alternatives

### Alternative 1: Separate Clusters Per Tenant

**Pros**: Perfect isolation
**Cons**: Massive resource waste, operational nightmare

### Alternative 2: Keyspace-Based Isolation

**Pros**: Simple, uses existing features
**Cons**: No hard quotas, shared resources

## Unresolved Questions

1. **Tenant Discovery**: How do clients specify tenant ID?
2. **Cross-Tenant Queries**: Should we allow joins across tenants?
3. **Backup/Restore**: Per-tenant or cluster-wide?
4. **Monitoring**: Separate dashboards per tenant?

## Implementation Plan

### Phase 1: Foundation (Months 1-3)
- [ ] Tenant registry implementation
- [ ] System tables for metadata
- [ ] Basic quota checking
- [ ] Unit tests

### Phase 2: Resource Controllers (Months 4-7)
- [ ] CPU scheduling groups
- [ ] Memory pools
- [ ] I/O throttling
- [ ] Storage quotas
- [ ] Integration tests

### Phase 3: Isolation (Months 8-10)
- [ ] Compaction isolation
- [ ] Cache partitioning
- [ ] Connection limits
- [ ] Testing

### Phase 4: Metering (Months 11-14)
- [ ] Usage tracking
- [ ] Cost calculation
- [ ] Reporting API
- [ ] Billing integration
- [ ] Production validation

## Success Metrics

- **Isolation**: >99.9% of tenant operations unaffected by others
- **Resource Utilization**: 70-80% (vs. 10-20% with separate clusters)
- **Cost Reduction**: 80-90% for SaaS providers
- **Quota Enforcement**: 100% accuracy

## References

- [Service Levels](../service/qos/)
- [Blog: Multi-Tenancy](../blog-series-outline.md#proposal-9-multi-tenancy-and-resource-isolation)
- [Kubernetes Multi-Tenancy](https://kubernetes.io/docs/concepts/security/multi-tenancy/)

## Related RFCs

- RFC 0001: OpenTelemetry (per-tenant tracing)
- RFC 0002: Kubernetes Operator (tenant isolation in K8s)