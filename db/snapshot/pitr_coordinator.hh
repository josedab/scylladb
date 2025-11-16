/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include <chrono>
#include <seastar/core/future.hh>
#include <seastar/core/sstring.hh>
#include "utils/UUID.hh"

namespace replica {
class database;
}

namespace db {

class commitlog_archiver;
class commitlog_replayer;

namespace snapshot {

class incremental_backup_manager;

/**
 * PITR (Point-In-Time Recovery) coordinator.
 *
 * This component orchestrates the entire PITR process, coordinating between
 * the incremental backup manager and commitlog archiver to restore the
 * database to a specific point in time.
 *
 * The PITR process follows these steps:
 * 1. Find the latest snapshot before the target time
 * 2. Restore SSTables from that snapshot
 * 3. Restore schema at the target timestamp
 * 4. Download and replay commitlog segments from snapshot time to target time
 * 5. Rebuild secondary indexes and materialized views
 */
class pitr_coordinator {
public:
    struct config {
        bool enabled = false;
        int retention_days = 7;  // How far back PITR is available

        static config from_db_config(const db::config&);
    };

    struct restore_result {
        utils::UUID snapshot_id;
        std::chrono::system_clock::time_point snapshot_time;
        std::chrono::system_clock::time_point target_time;
        size_t segments_replayed;
        size_t mutations_applied;
        std::chrono::milliseconds duration;
    };

private:
    config _config;
    replica::database& _db;
    commitlog_archiver& _cl_archiver;
    incremental_backup_manager& _backup_mgr;

    future<> restore_sstables_from_snapshot(
        const utils::UUID& snapshot_id,
        const sstring& keyspace,
        const sstring& table);

    future<> restore_schema_at_timestamp(
        std::chrono::system_clock::time_point target_time);

    future<size_t> replay_commitlog_segments(
        const std::vector<sstring>& segment_paths,
        std::chrono::system_clock::time_point start_time,
        std::chrono::system_clock::time_point end_time);

    future<> rebuild_secondary_structures();

public:
    pitr_coordinator(
        config cfg,
        replica::database& db,
        commitlog_archiver& cl_archiver,
        incremental_backup_manager& backup_mgr);

    /**
     * Restore the database to a specific point in time.
     *
     * This is the main entry point for PITR. It coordinates the entire
     * restoration process:
     * 1. Finding and restoring the base snapshot
     * 2. Replaying commitlog segments
     * 3. Rebuilding secondary structures
     *
     * @param target_time The timestamp to restore to
     * @return Metadata about the restore operation
     */
    future<restore_result> restore_to_timestamp(
        std::chrono::system_clock::time_point target_time);

    /**
     * Restore a specific keyspace.table to a point in time.
     *
     * This performs a targeted PITR for a single table rather than the
     * entire database.
     *
     * @param keyspace_name The keyspace to restore
     * @param table_name The table to restore
     * @param target_time The timestamp to restore to
     * @return Metadata about the restore operation
     */
    future<restore_result> restore_table_to_timestamp(
        const sstring& keyspace_name,
        const sstring& table_name,
        std::chrono::system_clock::time_point target_time);

    /**
     * Validate that PITR is possible for a given timestamp.
     *
     * This checks:
     * - A base snapshot exists before the target time
     * - All necessary commitlog segments are available
     * - The target time is within the retention window
     *
     * @param target_time The timestamp to validate
     * @return true if PITR is possible, false otherwise
     */
    future<bool> validate_pitr_possible(
        std::chrono::system_clock::time_point target_time);

    /**
     * Get the earliest timestamp that can be restored to.
     *
     * This is determined by the oldest available snapshot and commitlog
     * segments, bounded by the retention policy.
     *
     * @return The earliest restorable timestamp
     */
    future<std::chrono::system_clock::time_point> get_earliest_restorable_time();

    /**
     * Get the latest timestamp that can be restored to.
     *
     * This is typically the current time, or the timestamp of the most
     * recent archived commitlog segment.
     *
     * @return The latest restorable timestamp
     */
    future<std::chrono::system_clock::time_point> get_latest_restorable_time();

    bool is_enabled() const {
        return _config.enabled;
    }
};

} // namespace snapshot
} // namespace db
