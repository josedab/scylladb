# RFC 0012: Enhanced CDC with Exactly-Once Semantics

**Status**: Proposed
**Priority**: Medium
**Complexity**: High
**Estimated Timeline**: 8-10 months

## Summary

Enhance ScyllaDB's Change Data Capture ([`cdc/log.hh`](../cdc/log.hh:90)) with exactly-once delivery semantics, transactional CDC log writes, improved integration with streaming platforms (Kafka, Pulsar), and enhanced schema evolution handling for reliable event-driven architectures.

## Motivation

### Current CDC Limitations

While ScyllaDB's CDC implementation is performant, it has semantic gaps:

1. **At-Least-Once Delivery**: CDC entries may be duplicated during retries
2. **No Transactional Guarantees**: Multi-row transactions produce multiple CDC entries
3. **Schema Evolution Challenges**: Column additions/removals require manual consumer updates
4. **Limited Filtering**: Cannot filter CDC events at source
5. **Ordering Guarantees**: Only per-partition ordering, not cross-partition

**Real-World Impact**:
```
Banking transaction processing:
- Requirement: Exactly-once processing of transfers
- Current: Application-side deduplication required
- Risk: Duplicate transfers if dedup fails

With exactly-once CDC:
- Guarantee: Each change appears once in stream
- Result: Simplified application logic, zero risk
```

### Problems This Solves

**Scenario 1: Duplicate Detection**
```
Current CDC consumption:
1. Read CDC entry (transfer $1000)
2. Process in consumer
3. Consumer crashes before checkpoint
4. Restart: Re-read same entry
5. Process again (duplicate transfer!)
6. Mitigation: Application deduplication (complex)

With exactly-once:
1. Read CDC entry with sequence number
2. Consumer tracks processed sequences
3. Idempotent processing guaranteed
4. No duplicates possible
```

## Detailed Design

### 1. Exactly-Once Semantics

**Add sequence numbers to CDC entries**:
```cpp
// cdc/exactly_once.hh

namespace cdc {

struct cdc_entry_metadata {
    utils::UUID entry_id;          // Globally unique entry ID
    uint64_t partition_sequence;   // Monotonic per-partition
    uint64_t global_sequence;      // Cluster-wide (Raft-coordinated)
    
    // Idempotency token
    std::optional<bytes> idempotency_token;
};

class exactly_once_cdc_writer {
public:
    future<> write_cdc_entry_idempotent(
        const mutation& base_mutation,
        const cdc_entry_metadata& metadata) {
        
        // Check if already written
        if (co_await is_duplicate(metadata.entry_id)) {
            log.debug("Skipping duplicate CDC entry {}", 
                     metadata.entry_id);
            co_return;
        }
        
        // Write CDC log entry with metadata
        auto cdc_mutation = generate_cdc_mutation(
            base_mutation, metadata);
        
        // Atomic write with deduplication table
        co_await write_with_dedup_tracking(cdc_mutation, metadata);
    }
    
private:
    future<bool> is_duplicate(utils::UUID entry_id) {
        // Check deduplication table
        auto query = format(
            "SELECT entry_id FROM system.cdc_deduplication "
            "WHERE entry_id = ?");
        
        auto result = co_await execute_internal(query, {entry_id});
        co_return !result.empty();
    }
};

} // namespace cdc
```

**System table for deduplication**:
```cql
-- Auto-created by ScyllaDB
CREATE TABLE system.cdc_deduplication (
    entry_id uuid PRIMARY KEY,
    written_at timestamp,
    stream_id blob,
    partition_key blob
) WITH default_time_to_live = 604800;  -- 7 days (configurable)
```

### 2. Transactional CDC

**Batch CDC entries for transactions**:
```cpp
// cdc/transactional_cdc.hh

class transactional_cdc_writer {
public:
    future<> write_transaction_cdc(
        const std::vector<mutation>& mutations,
        const transaction_id& txn_id) {
        
        // Generate transaction marker
        auto txn_start = make_transaction_marker(
            txn_id, 
            transaction_marker_type::begin);
        
        std::vector<mutation> cdc_mutations;
        cdc_mutations.push_back(txn_start);
        
        // Generate CDC entries for all mutations
        for (auto& m : mutations) {
            auto cdc_entry = generate_cdc_mutation(m);
            cdc_mutations.push_back(cdc_entry);
        }
        
        // Transaction end marker
        auto txn_end = make_transaction_marker(
            txn_id,
            transaction_marker_type::commit);
        cdc_mutations.push_back(txn_end);
        
        // Write all atomically
        co_await apply_mutations_atomic(cdc_mutations);
    }
};
```

### 3. Schema Evolution Support

**Schema version tracking in CDC**:
```cql
-- Enhanced CDC log schema
CREATE TABLE users_scylla_cdc_log (
    stream_id blob,
    time timeuuid,
    batch_seq_no int,
    
    -- NEW: Schema version tracking
    schema_version uuid,  -- Links to system_schema.tables
    
    -- Metadata
    operation tinyint,
    ttl bigint,
    
    -- Dynamic columns based on schema version
    -- ...
    
    PRIMARY KEY (stream_id, time, batch_seq_no)
);
```

## Configuration

```yaml
# scylla.yaml
cdc:
  # Exactly-once semantics
  exactly_once:
    enabled: true
    deduplication_window_days: 7
  
  # Transactional CDC
  transactional:
    enabled: true
    batch_markers: true
  
  # Schema evolution
  schema_tracking:
    enabled: true
    include_version_in_log: true
```

## Performance Impact

```
Overhead of exactly-once:
- Write latency: +0.5ms (dedup table check)
- Storage: +5% (deduplication table)
- Benefit: Simplified consumer logic, zero duplicates
```

## Implementation Plan

### Phase 1: Exactly-Once (Months 1-3)
- [ ] Sequence number generation
- [ ] Deduplication table
- [ ] Idempotent writes

### Phase 2: Transactional CDC (Months 4-6)
- [ ] Transaction markers
- [ ] Atomic batch writes
- [ ] Consumer library updates

### Phase 3: Schema Evolution (Months 7-10)
- [ ] Version tracking
- [ ] Backward compatibility
- [ ] Migration tools

## Success Metrics

- **Duplicate Rate**: 0%
- **Overhead**: <10% write latency
- **Consumer Simplification**: 50% less code

## References

- [CDC Implementation](../cdc/log.hh)
- [Blog: CDC Enhancements](../blog-part-5-change-data-capture.md)

## Related RFCs

- RFC 0011: Backup and Recovery (CDC for replication)