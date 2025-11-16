# RFC 0011: Advanced Backup and Point-in-Time Recovery

**Status**: Proposed
**Priority**: Long-term
**Complexity**: Very High
**Estimated Timeline**: 12-15 months

## Summary

Implement enterprise-grade backup and recovery capabilities including continuous incremental backup to cloud storage, point-in-time recovery (PITR) with timestamp-based restoration, cross-cluster asynchronous replication for disaster recovery, and consistent snapshot coordination via Raft.

## Motivation

### Current Backup Limitations

ScyllaDB's existing backup mechanisms ([`db/snapshot/backup_task.hh`](../db/snapshot/backup_task.hh:1)) are limited:

1. **Manual Snapshots**: No continuous backup, point-in-time gaps
2. **Full Backups Only**: No incremental backup support
3. **No PITR**: Cannot restore to specific timestamp
4. **Limited DR**: No built-in cross-cluster replication
5. **Inconsistent Snapshots**: Coordinating snapshots across nodes is manual

**Enterprise Requirements Gap**:
```
Financial services compliance:
- RPO (Recovery Point Objective): <5 minutes
- RTO (Recovery Time Objective): <1 hour
- Audit requirement: 7-year retention with PITR

Current ScyllaDB backup:
- RPO: 24 hours (daily snapshots)
- RTO: 4-8 hours (restore + rebuild)
- PITR: Not available
- Compliance: Not met
```

### Problems This Solves

**Scenario 1: Accidental Data Deletion**
```
Incident: Developer runs DELETE query without WHERE clause
- Time: 2024-01-15 14:35:22
- Impact: 10 million rows deleted
- Recovery needed: Restore to 14:35:21

Current approach:
- Latest backup: Yesterday 00:00
- Data loss: All changes in last 38.5 hours
- Recovery: Impossible

With PITR:
- Restore to: 2024-01-15 14:35:21
- Data loss: 1 second of changes
- Recovery: 15 minutes
```

**Scenario 2: Disaster Recovery**
```
Event: Primary datacenter failure
- Cause: Regional cloud outage
- Duration: 6 hours
- Business impact: Service down

Current: Manual failover to backup cluster
- Detection: 15 minutes (manual monitoring)
- Restore: 4 hours (from backups)
- Data loss: Last 24 hours
- Total downtime: 4+ hours

With async replication:
- Detection: Automatic (health checks)
- Failover: 5 minutes (automatic)
- Data loss: <5 minutes (replication lag)
- Total downtime: 5 minutes
```

## Detailed Design

### Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│           Advanced Backup & Recovery Architecture                │
├─────────────────────────────────────────────────────────────────┤
│                                                                   │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │              Continuous Backup System                        │ │
│  ├──────────────────────────────────────────────────────────────┤ │
│  │                                                               │ │
│  │  Primary Cluster                                             │ │
│  │    ↓                                                          │ │
│  │  [Commitlog Archival] ──→ S3/GCS (continuous)               │ │
│  │    • Every segment uploaded on rotation                      │ │
│  │    • Encryption at rest                                      │ │
│  │                                                               │ │
│  │  [SSTable Snapshots] ──→ S3/GCS (incremental)               │ │
│  │    • Hourly incremental backups                              │ │
│  │    • Deduplication via content hashing                       │ │
│  │                                                               │ │
│  │  [Metadata Snapshots] ──→ S3/GCS (Raft-coordinated)         │ │
│  │    • Schema versions                                         │ │
│  │    • Topology state                                          │ │
│  │    • Tablet mappings                                         │ │
│  └──────────────────────────────────────────────────────────────┘ │
│                                                                   │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │           Point-in-Time Recovery Engine                      │ │
│  ├──────────────────────────────────────────────────────────────┤ │
│  │  1. Select base snapshot (before target time)                │ │
│  │  2. Restore SSTables from snapshot                           │ │
│  │  3. Replay commitlog segments (snapshot → target time)       │ │
│  │  4. Apply schema at target timestamp                         │ │
│  │  5. Rebuild indexes and views                                │ │
│  └──────────────────────────────────────────────────────────────┘ │
│                                                                   │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │          Cross-Cluster Replication (CDC-based)               │ │
│  ├──────────────────────────────────────────────────────────────┤ │
│  │  Primary ──[CDC]──→ Kafka ──[Consumer]──→ Replica           │ │
│  │    • Asynchronous replication                                │ │
│  │    • Configurable lag tolerance                              │ │
│  │    • Conflict resolution (last-write-wins)                   │ │
│  └──────────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────┘
```

### 1. Continuous Commitlog Archival

**Upload commitlog segments to cloud storage**:
```cpp
// db/commitlog/commitlog_archiver.hh

namespace db {

class commitlog_archiver {
    std::shared_ptr<cloud_storage_client> _storage;
    sstring _archive_bucket;
    
    struct segment_archive {
        segment_id_type segment_id;
        sstring cloud_path;
        std::chrono::system_clock::time_point archived_at;
    };
    
    std::vector<segment_archive> _archived_segments;
    
public:
    // Archive segment when it's closed
    future<> archive_segment(segment_id_type id, const sstring& path) {
        log.info("Archiving commitlog segment {} to cloud storage", id);
        
        auto start = std::chrono::steady_clock::now();
        
        // Read segment file
        auto segment_file = co_await open_file_dma(path, open_flags::ro);
        auto size = co_await segment_file.size();
        
        // Upload to cloud storage with encryption
        auto cloud_path = format("commitlog/{}/{}.log", 
                                date_string(), id);
        
        co_await _storage->upload_file(
            _archive_bucket,
            cloud_path,
            segment_file,
            encryption_enabled{true});
        
        auto duration = std::chrono::steady_clock::now() - start;
        
        log.info("Archived segment {} ({} bytes) in {}ms",
                 id, size, 
                 std::chrono::duration_cast<std::chrono::milliseconds>(
                     duration).count());
        
        // Track archived segment
        _archived_segments.push_back(segment_archive{
            .segment_id = id,
            .cloud_path = cloud_path,
            .archived_at = std::chrono::system_clock::now(),
        });
    }
    
    // Restore segments for PITR
    future<std::vector<sstring>> restore_segments_for_pitr(
        std::chrono::system_clock::time_point target_time) {
        
        std::vector<sstring> restored_paths;
        
        // Find all segments needed for recovery
        for (auto& archive : _archived_segments) {
            if (archive.archived_at <= target_time) {
                // Download from cloud storage
                auto local_path = format("/tmp/restore/{}.log",
                                        archive.segment_id);
                
                co_await _storage->download_file(
                    _archive_bucket,
                    archive.cloud_path,
                    local_path);
                
                restored_paths.push_back(local_path);
            }
        }
        
        co_return restored_paths;
    }
};

} // namespace db
```

### 2. Incremental SSTable Backup

**Deduplication via content addressing**:
```cpp
// db/snapshot/incremental_backup.hh

class incremental_backup_manager {
    struct sstable_hash {
        bytes sha256;
        uint64_t size_bytes;
    };
    
    // Manifest of backed up SSTables
    std::unordered_map<sstables::generation_type, sstable_hash> 
        _backup_manifest;
    
public:
    future<> backup_sstable_incremental(shared_sstable sst) {
        auto generation = sst->generation();
        
        // Check if already backed up
        if (_backup_manifest.contains(generation)) {
            auto& existing = _backup_manifest[generation];
            
            // Verify hash matches (detect corruption)
            auto current_hash = co_await compute_sha256(sst);
            if (current_hash == existing.sha256) {
                log.debug("SSTable {} already backed up, skipping",
                         generation);
                co_return;
            }
        }
        
        // Compute content hash
        auto hash = co_await compute_sha256(sst);
        
        // Upload to cloud storage with hash-based path
        auto cloud_path = format("sstables/{}/{}/{}",
                                hash_prefix(hash),
                                sst->get_schema()->ks_name(),
                                sst->get_filename());
        
        co_await upload_sstable_components(sst, cloud_path);
        
        // Update manifest
        _backup_manifest[generation] = sstable_hash{
            .sha256 = hash,
            .size_bytes = sst->bytes_on_disk(),
        };
        
        // Persist manifest
        co_await save_backup_manifest();
    }
    
private:
    future<bytes> compute_sha256(shared_sstable sst) {
        // Compute hash of data component
        auto data_file = sst->data_file();
        
        crypto::sha256_hasher hasher;
        
        constexpr size_t CHUNK_SIZE = 1024 * 1024;  // 1MB chunks
        uint64_t offset = 0;
        auto size = co_await data_file.size();
        
        while (offset < size) {
            auto chunk_size = std::min(CHUNK_SIZE, size - offset);
            auto chunk = co_await data_file.dma_read<char>(
                offset, chunk_size);
            
            hasher.update(chunk.get(), chunk.size());
            offset += chunk_size;
        }
        
        co_return hasher.finalize();
    }
};
```

### 3. Point-in-Time Recovery

**PITR coordinator**:
```cpp
// db/snapshot/pitr_coordinator.hh

class pitr_coordinator {
    replica::database& _db;
    commitlog_archiver& _cl_archiver;
    incremental_backup_manager& _backup_mgr;
    
public:
    future<> restore_to_timestamp(
        std::chrono::system_clock::time_point target_time) {
        
        log.info("Starting PITR to timestamp {}",
                 format_timestamp(target_time));
        
        // Phase 1: Find base snapshot before target time
        auto snapshot = co_await find_latest_snapshot_before(target_time);
        
        log.info("Using base snapshot from {}",
                 format_timestamp(snapshot.timestamp));
        
        // Phase 2: Restore SSTables from snapshot
        co_await restore_sstables_from_snapshot(snapshot);
        
        // Phase 3: Restore schema at target time
        co_await restore_schema_at_timestamp(target_time);
        
        // Phase 4: Replay commitlog to target time
        auto segments = co_await _cl_archiver.restore_segments_for_pitr(
            target_time);
        
        co_await replay_commitlog_segments(
            segments, 
            snapshot.timestamp,
            target_time);
        
        // Phase 5: Rebuild indexes and materialized views
        co_await rebuild_secondary_structures();
        
        log.info("PITR completed successfully");
    }
    
private:
    future<> replay_commitlog_segments(
        const std::vector<sstring>& segment_paths,
        std::chrono::system_clock::time_point start_time,
        std::chrono::system_clock::time_point end_time) {
        
        // Replay each segment
        for (auto& path : segment_paths) {
            auto segment = co_await commitlog_segment::read_from_file(path);
            
            // Replay entries within time window
            co_await segment.replay([&](const commitlog_entry& entry) {
                auto entry_time = entry.timestamp();
                
                if (entry_time >= start_time && entry_time <= end_time) {
                    // Apply mutation
                    return _db.apply(entry.mutation());
                }
                
                return make_ready_future<>();
            });
        }
    }
};
```

### 4. Cross-Cluster Replication

**CDC-based async replication**:
```cpp
// replication/async_replicator.hh

class async_cluster_replicator {
    service::storage_proxy& _source_proxy;
    cdc::cdc_service& _cdc_service;
    
    struct replication_target {
        sstring cluster_name;
        std::vector<inet_address> contact_points;
        std::unique_ptr<cql3::query_processor> remote_processor;
    };
    
    std::vector<replication_target> _targets;
    
public:
    future<> replicate_changes() {
        // Consume CDC streams
        auto streams = co_await _cdc_service.get_streams();
        
        for (auto& stream : streams) {
            co_await replicate_stream(stream);
        }
    }
    
private:
    future<> replicate_stream(const cdc_stream& stream) {
        // Read CDC log
        auto query = format(
            "SELECT * FROM {}_scylla_cdc_log "
            "WHERE stream_id = ? AND time > ?",
            stream.table_name);
        
        auto results = co_await execute_cdc_query(query, {
            stream.stream_id,
            stream.last_replicated_time
        });
        
        // Apply to target clusters
        for (auto& target : _targets) {
            co_await apply_to_target(target, results);
        }
    }
};
```

## Configuration

```yaml
# scylla.yaml
backup:
  enabled: true
  
  # Continuous backup
  continuous:
    enabled: true
    
    # Commitlog archival
    commitlog_archival:
      enabled: true
      destination: s3://my-bucket/backups/commitlog/
      compression: lz4
      encryption: true
    
    # SSTable incremental backup
    sstable_backup:
      enabled: true
      destination: s3://my-bucket/backups/sstables/
      schedule: "0 * * * *"  # Hourly
      incremental: true
  
  # Point-in-time recovery
  pitr:
    enabled: true
    retention_days: 7  # How far back PITR is available
  
  # Cross-cluster replication
  async_replication:
    enabled: false
    targets:
      - cluster_name: dr-cluster
        contact_points:
          - 10.1.0.1
          - 10.1.0.2
        lag_tolerance_seconds: 300  # 5 minutes
```

## Performance Impact

```
Backup overhead:
- Commitlog archival: <5% write throughput impact
- Incremental SSTable backup: Background, minimal impact
- Total overhead: <10% additional I/O

Recovery time:
- Traditional full restore: 4-8 hours
- PITR restore: 15-60 minutes (depending on replay window)
- Improvement: 4-32x faster
```

## Implementation Plan

### Phase 1: Commitlog Archival (Months 1-3)
- [ ] Cloud storage integration
- [ ] Segment upload automation
- [ ] Encryption support

### Phase 2: Incremental Backup (Months 4-6)
- [ ] Deduplication system
- [ ] Manifest management
- [ ] Scheduled backups

### Phase 3: PITR (Months 7-10)
- [ ] Snapshot coordination
- [ ] Replay engine
- [ ] Schema restoration

### Phase 4: Replication (Months 11-15)
- [ ] CDC-based replication
- [ ] Conflict resolution
- [ ] Failover automation

## Success Metrics

- **RPO**: <5 minutes
- **RTO**: <1 hour
- **Backup Overhead**: <10%
- **Restore Success Rate**: >99.9%

## References

- [Commitlog Implementation](../db/commitlog/commitlog.hh)
- [Blog: Backup and PITR](../blog-series-outline.md#proposal-10-advanced-backup-and-point-in-time-recovery)

## Related RFCs

- RFC 0004: Tiered Storage (backup to cloud)
- RFC 0003: Raft Consensus (snapshot coordination)