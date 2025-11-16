# RFC 0004: Tiered Storage with Cloud Object Store Integration

**Status**: Proposed
**Priority**: Medium
**Complexity**: High
**Estimated Timeline**: 9-12 months

## Summary

Implement tiered storage architecture that automatically migrates cold data to cloud object stores (S3, GCS, Azure Blob) while keeping hot data on local SSDs, enabling cost reduction of 70-80% for archival workloads while maintaining transparent access through ScyllaDB's existing API.

## Motivation

### Current Storage Limitations

ScyllaDB currently stores all data on local SSDs, leading to:

1. **High Storage Costs**: All data (hot and cold) on expensive SSD storage
2. **Capacity Limits**: Cluster size limited by node disk capacity
3. **Inefficient Resource Use**: Cold data consuming fast storage unnecessarily
4. **Scaling Costs**: Adding capacity requires adding entire nodes

**Cost Analysis**:
```
1TB dataset with 7-day retention (active) + 2-year archival:

Current approach (all on SSD):
- Active data: 1TB × $0.10/GB/month = $100/month
- Archival data: 100TB × $0.10/GB/month = $10,000/month
- Total: $10,100/month

With tiered storage:
- Active data (SSD): 1TB × $0.10/GB/month = $100/month
- Archival data (S3 Glacier): 100TB × $0.004/GB/month = $400/month
- Total: $500/month

Savings: $9,600/month (95% reduction)
```

### Problems This Solves

**Scenario 1: Time-Series Archival**
```
Use case: IoT platform storing 2 years of sensor data
- Last 7 days: Actively queried (hot)
- 8-30 days: Occasionally queried (warm)
- 30+ days: Rarely queried (cold)

Current: 730 days × 1TB/day = 730TB on SSD
With tiering: 7TB hot (SSD) + 723TB cold (S3)

Cost: $73,000/month → $2,892/month (96% savings)
```

**Scenario 2: Compliance/Audit Logs**
```
Use case: Financial records retention (7 years)
- Writes: Once (immutable)
- Reads: <0.1% per year (audits only)

Current: All 2.5PB on SSD cluster
With tiering: 2.5PB on S3 Infrequent Access

Cost: $250,000/month → $10,000/month (96% savings)
```

## Detailed Design

### Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│              Tiered Storage Architecture                         │
├─────────────────────────────────────────────────────────────────┤
│                                                                   │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │                    Query Layer                               │ │
│  │  (Transparent - no application changes needed)              │ │
│  └───────────────────────┬─────────────────────────────────────┘ │
│                          │                                         │
│  ┌───────────────────────▼─────────────────────────────────────┐ │
│  │           Storage Abstraction Layer                          │ │
│  │  • Route reads to appropriate tier                           │ │
│  │  • Cache frequently accessed cold data                       │ │
│  │  • Coordinate tiering transitions                            │ │
│  └───────┬───────────────────────────────┬─────────────────────┘ │
│          │                               │                         │
│  ┌───────▼────────┐             ┌────────▼───────────┐            │
│  │   Hot Tier     │             │    Cold Tier       │            │
│  │   (Local SSD)  │             │  (Cloud Storage)   │            │
│  ├────────────────┤             ├────────────────────┤            │
│  │ • Recent data  │             │ • S3/GCS/Azure     │            │
│  │ • Fast access  │             │ • Compressed       │            │
│  │ • Row cache    │             │ • Immutable        │            │
│  │ • Full index   │             │ • Cost-optimized   │            │
│  └────────────────┘             └────────────────────┘            │
│                                                                    │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │              Tiering Policy Engine                           │ │
│  │  • Time-based: age > N days → cold tier                     │ │
│  │  • Access-based: read frequency < threshold → cold tier     │ │
│  │  • Size-based: large partitions → cold tier                 │ │
│  │  • Manual: user-defined rules                                │ │
│  └─────────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────┘
```

### 1. Storage Backend Abstraction

**Pluggable storage interface**:
```cpp
// sstables/storage_backend.hh

namespace sstables {

// Abstract storage backend interface
class storage_backend {
public:
    virtual ~storage_backend() = default;
    
    // Read operations
    virtual future<temporary_buffer<char>> read(
        const sstring& path,
        uint64_t offset,
        uint64_t length) = 0;
    
    virtual future<file> open_file(
        const sstring& path,
        open_flags flags) = 0;
    
    // Write operations
    virtual future<> write(
        const sstring& path,
        const temporary_buffer<char>& data) = 0;
    
    virtual future<> write_file(
        const sstring& path,
        file source) = 0;
    
    // Metadata operations
    virtual future<bool> exists(const sstring& path) = 0;
    virtual future<uint64_t> size(const sstring& path) = 0;
    virtual future<> remove(const sstring& path) = 0;
    
    // Lifecycle
    virtual future<> sync() = 0;
    virtual future<> close() = 0;
    
    // Tier identification
    virtual storage_tier tier() const = 0;
};

enum class storage_tier {
    hot,   // Local SSD
    warm,  // Local HDD or remote SSD
    cold,  // Cloud object storage
};

} // namespace sstables
```

### 2. SSTable with Tier Awareness

**Extended SSTable class**:
```cpp
// sstables/sstables.hh modifications

class sstable : public enable_lw_shared_from_this<sstable> {
    // Existing fields...
    
    // NEW: Storage backend and tier info
    std::shared_ptr<storage_backend> _storage;
    storage_tier _tier;
    
    // NEW: Cold tier metadata
    struct cold_tier_metadata {
        sstring cloud_bucket;
        sstring object_key_prefix;
        std::chrono::system_clock::time_point migrated_at;
        uint64_t original_local_size;  // Before compression
    };
    std::optional<cold_tier_metadata> _cold_metadata;
    
public:
    // Check if SSTable is on cold tier
    bool is_cold() const {
        return _tier == storage_tier::cold;
    }
    
    // Migrate SSTable to cold tier
    future<> migrate_to_cold_tier(
        std::shared_ptr<storage_backend> cold_backend);
    
    // Read from appropriate tier (transparent to callers)
    future<temporary_buffer<char>> read_component(
        component_type component,
        uint64_t offset,
        uint64_t length);
};
```

### 3. Tiering Policy Engine

**Configurable policies**:
```cpp
// sstables/tiering_policy.hh

namespace sstables {

class tiering_policy {
public:
    virtual ~tiering_policy() = default;
    
    // Determine if SSTable should be on cold tier
    virtual bool should_tier_to_cold(
        const shared_sstable& sst) const = 0;
};

// Time-based policy
class time_based_tiering_policy : public tiering_policy {
    std::chrono::hours _age_threshold;
    
public:
    time_based_tiering_policy(std::chrono::hours threshold)
        : _age_threshold(threshold) {}
    
    bool should_tier_to_cold(
        const shared_sstable& sst) const override {
        
        auto max_timestamp = sst->get_stats_metadata().max_timestamp;
        auto age = std::chrono::system_clock::now() - 
                  timestamp_to_time_point(max_timestamp);
        
        return age > _age_threshold;
    }
};

// Access frequency-based policy
class access_frequency_tiering_policy : public tiering_policy {
    double _cold_threshold_reads_per_day;
    
public:
    bool should_tier_to_cold(
        const shared_sstable& sst) const override {
        
        auto metrics = sst->get_access_metrics();
        auto reads_per_day = metrics.read_count / 
                             metrics.days_since_creation;
        
        return reads_per_day < _cold_threshold_reads_per_day;
    }
};

} // namespace sstables
```

### 4. Cloud Storage Client

**S3 implementation**:
```cpp
// sstables/cloud/s3_backend.hh

#include <aws/s3/S3Client.h>

class s3_storage_backend : public storage_backend {
    std::unique_ptr<Aws::S3::S3Client> _s3_client;
    sstring _bucket;
    
public:
    future<temporary_buffer<char>> read(
        const sstring& path,
        uint64_t offset,
        uint64_t length) override {
        
        Aws::S3::Model::GetObjectRequest request;
        request.SetBucket(_bucket.c_str());
        request.SetKey(path.c_str());
        
        // HTTP Range header
        auto range = format("bytes={}-{}", offset, offset + length - 1);
        request.SetRange(range.c_str());
        
        auto outcome = co_await execute_async([&] {
            return _s3_client->GetObject(request);
        });
        
        if (!outcome.IsSuccess()) {
            throw std::runtime_error(
                format("S3 GetObject failed: {}",
                      outcome.GetError().GetMessage()));
        }
        
        // Read stream into buffer
        auto& stream = outcome.GetResult().GetBody();
        temporary_buffer<char> buffer(length);
        stream.read(buffer.get_write(), length);
        
        co_return buffer;
    }
    
    storage_tier tier() const override {
        return storage_tier::cold;
    }
};
```

### 5. Cold Tier Cache

**LRU cache for cloud data**:
```cpp
// sstables/cold_tier_cache.hh

class cold_tier_cache {
    struct cached_component {
        sstring key;
        temporary_buffer<char> data;
        std::chrono::steady_clock::time_point last_access;
        size_t access_count;
    };
    
    std::unordered_map<sstring, cached_component> _cache;
    size_t _max_size_bytes;
    size_t _current_size_bytes = 0;
    
public:
    future<std::optional<temporary_buffer<char>>> get(
        const sstring& sstable_name,
        component_type component);
    
    future<> put(
        const sstring& sstable_name,
        component_type component,
        temporary_buffer<char> data);
    
private:
    void evict_lru();
};
```

## Configuration

**scylla.yaml with tiering**:
```yaml
# Tiered Storage Configuration
tiered_storage:
  enabled: true
  
  # Cloud provider
  cloud:
    provider: s3  # or 'gcs', 'azure'
    
    s3:
      region: us-east-1
      bucket: scylladb-cold-tier
      storage_class: GLACIER_IR  # Instant Retrieval
  
  # Tiering policy
  policy:
    time_based:
      enabled: true
      age_threshold_days: 30
    
    access_frequency:
      enabled: true
      reads_per_day_threshold: 0.1
  
  # Migration settings
  migration:
    max_concurrent: 2
    max_bandwidth_mb_s: 100
    schedule: "0 2 * * *"  # 2 AM daily
  
  # Cold tier cache
  cache:
    enabled: true
    size_mb: 10240  # 10GB cache
    ttl_seconds: 3600
```

## Performance Impact

### Cost Comparison

```
1TB active + 100TB archival, 3-year retention:

All SSD:
- Storage: 101TB × $0.10/GB/month × 36 months = $363,600
- Total: $363,600

Tiered (SSD + S3 Glacier IR):
- Hot tier: 1TB × $0.10/GB/month × 36 months = $3,600
- Cold tier: 100TB × $0.0045/GB/month × 36 months = $16,200
- Retrieval: ~$1,000
- Total: $20,800

Savings: $342,800 (94%)
```

## Drawbacks

1. **Read Latency**: Cold tier reads 30-100x slower than SSD
2. **Complexity**: Additional failure modes, cloud dependencies
3. **Cloud Costs**: Egress fees can be expensive
4. **Data Locality**: Multi-region deployments complex

## Alternatives

### Alternative 1: Compression-Only Optimization

**Pros**: Simpler, no cloud dependency
**Cons**: Limited savings (2-5x vs. 20-100x with cloud)

### Alternative 2: Separate Cold Cluster

**Pros**: Familiar operations
**Cons**: Operational overhead, manual data movement

## Unresolved Questions

1. **Consistency**: How to handle cloud tier outages?
2. **Migration**: Can we migrate data back to hot tier automatically?
3. **Compaction**: Should we compact cold tier SSTables?
4. **Multi-DC**: How to tier in multi-datacenter deployments?

## Implementation Plan

### Phase 1: Storage Abstraction (Months 1-3)
- [ ] Design storage backend interface
- [ ] Implement local backend (existing behavior)
- [ ] Add tier metadata to SSTables
- [ ] Unit tests

### Phase 2: Cloud Backend (Months 4-6)
- [ ] S3 client implementation
- [ ] GCS client implementation
- [ ] Azure client implementation
- [ ] Integration tests

### Phase 3: Tiering Engine (Months 7-9)
- [ ] Policy engine implementation
- [ ] Background migration scheduler
- [ ] Rate limiting
- [ ] Monitoring metrics

### Phase 4: Production Features (Months 10-12)
- [ ] Cold tier cache
- [ ] Error handling and retry logic
- [ ] Documentation
- [ ] Production validation

## Success Metrics

- **Cost Reduction**: 70-80% for archival workloads
- **Read Latency**: <100ms P99 for cold tier (with cache)
- **Migration Throughput**: >100 MB/s
- **Availability**: >99.9% (with cache)

## References

- [AWS S3 Storage Classes](https://aws.amazon.com/s3/storage-classes/)
- [Google Cloud Storage Tiers](https://cloud.google.com/storage/docs/storage-classes/)
- [Blog: Tiered Storage](../blog-series-outline.md#proposal-4-tiered-storage-with-cloud-object-store-integration)

## Related RFCs

- RFC 0002: Kubernetes Operator (cloud integration)
- RFC 0005: Time-Series Optimizations (natural fit for tiering)