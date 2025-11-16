/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include <unordered_map>
#include <chrono>
#include <seastar/core/future.hh>
#include <seastar/core/sstring.hh>
#include "sstables/sstables.hh"
#include "sstables/generation_type.hh"
#include "utils/chunked_vector.hh"
#include "utils/UUID.hh"

namespace sstables {
class object_storage_client;
}

namespace db {

class config;

namespace snapshot {

/**
 * Incremental backup manager - implements content-addressed SSTable backups.
 *
 * This component performs incremental backups of SSTables to cloud storage
 * using content-based deduplication. SSTables are hashed (SHA-256) and stored
 * using their content hash, preventing duplicate uploads of identical data.
 *
 * The backup manifest tracks which SSTables have been backed up, their hashes,
 * and metadata needed for restoration. This enables efficient incremental
 * backups where only new or modified SSTables are uploaded.
 */
class incremental_backup_manager {
public:
    struct config {
        bool enabled = false;
        sstring destination_bucket;
        sstring destination_prefix;
        sstring schedule_cron;  // Cron expression for backup schedule
        bool incremental = true;

        static config from_db_config(const db::config&);
    };

    struct sstable_hash {
        bytes sha256;
        uint64_t size_bytes;
        std::chrono::system_clock::time_point backed_up_at;

        bool operator==(const sstable_hash&) const noexcept = default;
    };

    struct backup_snapshot {
        utils::UUID snapshot_id;
        std::chrono::system_clock::time_point timestamp;
        sstring keyspace_name;
        sstring table_name;
        std::unordered_map<sstables::generation_type, sstable_hash> sstables;
    };

private:
    config _config;
    shared_ptr<sstables::object_storage_client> _storage;

    // Manifest of backed up SSTables (generation -> hash)
    std::unordered_map<sstables::generation_type, sstable_hash> _backup_manifest;

    // Snapshots for PITR
    utils::chunked_vector<backup_snapshot> _snapshots;

    sstring make_hash_prefix(const bytes& hash) const;
    sstring make_sstable_cloud_path(const bytes& hash, const sstring& keyspace, const sstring& filename) const;

    future<bytes> compute_sha256(shared_sstable sst);
    future<> upload_sstable_components(shared_sstable sst, const sstring& cloud_path_base);

public:
    explicit incremental_backup_manager(config cfg, shared_ptr<sstables::object_storage_client> storage);

    /**
     * Perform incremental backup of an SSTable.
     *
     * This method checks if the SSTable has already been backed up by computing
     * its SHA-256 hash and comparing with the manifest. If not backed up, or if
     * the hash has changed, it uploads all SSTable components to cloud storage.
     *
     * @param sst The SSTable to backup
     * @return A future that completes when the backup is finished
     */
    future<> backup_sstable_incremental(shared_sstable sst);

    /**
     * Create a coordinated snapshot for PITR.
     *
     * This method creates a snapshot of all SSTables for a table at a specific
     * point in time, allowing for consistent PITR across the cluster.
     *
     * @param keyspace_name The keyspace name
     * @param table_name The table name
     * @param sstables Vector of SSTables to include in the snapshot
     * @return A future that completes when the snapshot is created
     */
    future<utils::UUID> create_snapshot(
        const sstring& keyspace_name,
        const sstring& table_name,
        const std::vector<shared_sstable>& sstables);

    /**
     * Restore SSTables from a snapshot.
     *
     * This method downloads all SSTables associated with a snapshot to enable
     * restoration to a specific point in time.
     *
     * @param snapshot_id The snapshot ID to restore
     * @param destination_dir Local directory to restore SSTables to
     * @return A future that completes when restoration is finished
     */
    future<> restore_from_snapshot(
        const utils::UUID& snapshot_id,
        const sstring& destination_dir);

    /**
     * Find the latest snapshot before a given timestamp.
     *
     * This is used by the PITR coordinator to determine the base snapshot
     * for restoration.
     *
     * @param target_time The target recovery time
     * @return The snapshot ID and metadata
     */
    future<std::optional<backup_snapshot>> find_latest_snapshot_before(
        std::chrono::system_clock::time_point target_time);

    /**
     * Get the backup manifest.
     *
     * @return The current backup manifest mapping generations to hashes
     */
    const std::unordered_map<sstables::generation_type, sstable_hash>& get_manifest() const {
        return _backup_manifest;
    }

    /**
     * Load the backup manifest from cloud storage.
     *
     * @return A future that completes when the manifest is loaded
     */
    future<> load_manifest();

    /**
     * Save the backup manifest to cloud storage.
     *
     * @return A future that completes when the manifest is saved
     */
    future<> save_manifest();

    /**
     * Clean up old snapshots based on retention policy.
     *
     * @param retention_days Number of days to retain snapshots
     * @return A future that completes when cleanup is finished
     */
    future<> cleanup_old_snapshots(int retention_days);

    bool is_enabled() const {
        return _config.enabled;
    }
};

} // namespace snapshot
} // namespace db
