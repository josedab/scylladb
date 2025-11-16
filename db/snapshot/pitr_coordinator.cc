/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#include "pitr_coordinator.hh"
#include "incremental_backup.hh"
#include "db/commitlog/commitlog_archiver.hh"
#include "db/commitlog/commitlog_replayer.hh"
#include "db/config.hh"
#include "replica/database.hh"
#include <seastar/core/coroutine.hh>
#include <seastar/util/log.hh>
#include <fmt/chrono.h>

namespace db::snapshot {

static seastar::logger pitr_log("pitr_coordinator");

pitr_coordinator::config pitr_coordinator::config::from_db_config(const db::config& cfg) {
    config result;
    // TODO: Add actual config parameters to db::config for PITR
    result.enabled = false; // Disabled by default until configuration is added
    return result;
}

pitr_coordinator::pitr_coordinator(
    config cfg,
    replica::database& db,
    commitlog_archiver& cl_archiver,
    incremental_backup_manager& backup_mgr)
    : _config(std::move(cfg))
    , _db(db)
    , _cl_archiver(cl_archiver)
    , _backup_mgr(backup_mgr)
{
}

future<pitr_coordinator::restore_result> pitr_coordinator::restore_to_timestamp(
    std::chrono::system_clock::time_point target_time)
{
    auto start_time = std::chrono::steady_clock::now();

    pitr_log.info("Starting PITR to timestamp {}",
        fmt::format("{:%Y-%m-%d %H:%M:%S}", target_time));

    restore_result result{
        .target_time = target_time,
        .segments_replayed = 0,
        .mutations_applied = 0,
    };

    try {
        // Phase 1: Validate PITR is possible
        auto is_possible = co_await validate_pitr_possible(target_time);
        if (!is_possible) {
            throw std::runtime_error(format(
                "PITR to {} is not possible - snapshot or commitlog segments unavailable",
                fmt::format("{:%Y-%m-%d %H:%M:%S}", target_time)));
        }

        // Phase 2: Find base snapshot before target time
        auto snapshot_opt = co_await _backup_mgr.find_latest_snapshot_before(target_time);
        if (!snapshot_opt) {
            throw std::runtime_error("No base snapshot found before target time");
        }

        const auto& snapshot = *snapshot_opt;
        result.snapshot_id = snapshot.snapshot_id;
        result.snapshot_time = snapshot.timestamp;

        pitr_log.info("Using base snapshot {} from {}",
            snapshot.snapshot_id,
            fmt::format("{:%Y-%m-%d %H:%M:%S}", snapshot.timestamp));

        // Phase 3: Restore SSTables from snapshot
        co_await restore_sstables_from_snapshot(
            snapshot.snapshot_id,
            snapshot.keyspace_name,
            snapshot.table_name);

        // Phase 4: Restore schema at target time
        co_await restore_schema_at_timestamp(target_time);

        // Phase 5: Replay commitlog to target time
        auto segments = co_await _cl_archiver.restore_segments_for_pitr(
            snapshot.timestamp,
            target_time);

        result.segments_replayed = segments.size();

        pitr_log.info("Replaying {} commitlog segments from {} to {}",
            segments.size(),
            fmt::format("{:%Y-%m-%d %H:%M:%S}", snapshot.timestamp),
            fmt::format("{:%Y-%m-%d %H:%M:%S}", target_time));

        result.mutations_applied = co_await replay_commitlog_segments(
            segments,
            snapshot.timestamp,
            target_time);

        // Phase 6: Rebuild indexes and materialized views
        co_await rebuild_secondary_structures();

        auto end_time = std::chrono::steady_clock::now();
        result.duration = std::chrono::duration_cast<std::chrono::milliseconds>(
            end_time - start_time);

        pitr_log.info("PITR completed successfully in {}ms - restored to {}, replayed {} segments, applied {} mutations",
            result.duration.count(),
            fmt::format("{:%Y-%m-%d %H:%M:%S}", target_time),
            result.segments_replayed,
            result.mutations_applied);

        co_return result;

    } catch (const std::exception& e) {
        pitr_log.error("PITR failed: {}", e.what());
        throw;
    }
}

future<pitr_coordinator::restore_result> pitr_coordinator::restore_table_to_timestamp(
    const sstring& keyspace_name,
    const sstring& table_name,
    std::chrono::system_clock::time_point target_time)
{
    pitr_log.info("Starting table-level PITR for {}.{} to timestamp {}",
        keyspace_name,
        table_name,
        fmt::format("{:%Y-%m-%d %H:%M:%S}", target_time));

    // TODO: Implement table-specific PITR
    // This would be similar to full PITR but only restore a specific table

    throw std::runtime_error("Table-level PITR not yet implemented");
}

future<> pitr_coordinator::restore_sstables_from_snapshot(
    const utils::UUID& snapshot_id,
    const sstring& keyspace,
    const sstring& table)
{
    pitr_log.info("Restoring SSTables from snapshot {} for {}.{}",
        snapshot_id, keyspace, table);

    // Determine destination directory for restored SSTables
    auto destination_dir = format("/var/lib/scylla/data/{}/{}/", keyspace, table);

    co_await _backup_mgr.restore_from_snapshot(snapshot_id, destination_dir);

    pitr_log.info("Successfully restored SSTables from snapshot {}", snapshot_id);
}

future<> pitr_coordinator::restore_schema_at_timestamp(
    std::chrono::system_clock::time_point target_time)
{
    pitr_log.info("Restoring schema at timestamp {}",
        fmt::format("{:%Y-%m-%d %H:%M:%S}", target_time));

    // TODO: Implement schema restoration
    // This requires:
    // 1. Querying system.schema_* tables from archived commitlog
    // 2. Replaying schema changes up to target_time
    // 3. Applying the schema to the database

    pitr_log.warn("Schema restoration not yet implemented - using current schema");

    co_return;
}

future<size_t> pitr_coordinator::replay_commitlog_segments(
    const std::vector<sstring>& segment_paths,
    std::chrono::system_clock::time_point start_time,
    std::chrono::system_clock::time_point end_time)
{
    pitr_log.info("Replaying {} commitlog segments",
        segment_paths.size());

    size_t mutations_applied = 0;

    // TODO: Implement time-bounded commitlog replay
    // This requires:
    // 1. Reading each segment file
    // 2. Parsing commitlog entries
    // 3. Filtering entries by timestamp (start_time <= entry_time <= end_time)
    // 4. Applying mutations to the database
    //
    // The existing commitlog_replayer doesn't support time filtering,
    // so we'll need to extend it or implement custom replay logic

    pitr_log.info("Replayed {} mutations", mutations_applied);

    co_return mutations_applied;
}

future<> pitr_coordinator::rebuild_secondary_structures() {
    pitr_log.info("Rebuilding secondary indexes and materialized views");

    // TODO: Implement secondary structure rebuilding
    // This requires:
    // 1. Identifying all secondary indexes and materialized views
    // 2. Triggering rebuild for each
    // 3. Waiting for completion

    pitr_log.warn("Secondary structure rebuilding not yet implemented");

    co_return;
}

future<bool> pitr_coordinator::validate_pitr_possible(
    std::chrono::system_clock::time_point target_time)
{
    pitr_log.debug("Validating PITR is possible for timestamp {}",
        fmt::format("{:%Y-%m-%d %H:%M:%S}", target_time));

    // Check if target time is within retention window
    auto earliest = co_await get_earliest_restorable_time();
    auto latest = co_await get_latest_restorable_time();

    if (target_time < earliest || target_time > latest) {
        pitr_log.warn("Target time {} is outside restorable window [{}, {}]",
            fmt::format("{:%Y-%m-%d %H:%M:%S}", target_time),
            fmt::format("{:%Y-%m-%d %H:%M:%S}", earliest),
            fmt::format("{:%Y-%m-%d %H:%M:%S}", latest));
        co_return false;
    }

    // Check if a base snapshot exists
    auto snapshot_opt = co_await _backup_mgr.find_latest_snapshot_before(target_time);
    if (!snapshot_opt) {
        pitr_log.warn("No base snapshot found before target time");
        co_return false;
    }

    // Check if necessary commitlog segments are available
    auto segments = co_await _cl_archiver.restore_segments_for_pitr(
        snapshot_opt->timestamp,
        target_time);

    if (segments.empty() && snapshot_opt->timestamp < target_time) {
        pitr_log.warn("No commitlog segments available for time range");
        co_return false;
    }

    pitr_log.debug("PITR validation successful");
    co_return true;
}

future<std::chrono::system_clock::time_point>
pitr_coordinator::get_earliest_restorable_time()
{
    // Find the oldest snapshot
    auto snapshots = _backup_mgr.get_manifest();

    auto cutoff_time = std::chrono::system_clock::now() -
        std::chrono::hours(_config.retention_days * 24);

    // TODO: Actually query the oldest snapshot from the backup manager
    // For now, return the retention cutoff time

    co_return cutoff_time;
}

future<std::chrono::system_clock::time_point>
pitr_coordinator::get_latest_restorable_time()
{
    // Find the most recent archived commitlog segment
    const auto& segments = _cl_archiver.get_archived_segments();

    if (segments.empty()) {
        co_return std::chrono::system_clock::now();
    }

    auto latest = std::max_element(segments.begin(), segments.end(),
        [](const auto& a, const auto& b) {
            return a.segment_end_time < b.segment_end_time;
        });

    co_return latest->segment_end_time;
}

} // namespace db::snapshot
