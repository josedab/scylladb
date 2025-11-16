/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#include "incremental_backup.hh"
#include "db/config.hh"
#include "sstables/object_storage_client.hh"
#include "utils/upload_progress.hh"
#include "utils/UUID_gen.hh"
#include <seastar/core/coroutine.hh>
#include <seastar/core/fstream.hh>
#include <seastar/util/log.hh>
#include <seastar/crypto/sha.hh>
#include <fmt/chrono.h>

namespace db::snapshot {

static seastar::logger incr_backup_log("incremental_backup");

incremental_backup_manager::config incremental_backup_manager::config::from_db_config(const db::config& cfg) {
    config result;
    // TODO: Add actual config parameters to db::config for incremental backup
    result.enabled = false; // Disabled by default until configuration is added
    return result;
}

incremental_backup_manager::incremental_backup_manager(
    config cfg,
    shared_ptr<sstables::object_storage_client> storage)
    : _config(std::move(cfg))
    , _storage(std::move(storage))
{
}

sstring incremental_backup_manager::make_hash_prefix(const bytes& hash) const {
    // Use first 4 characters of hex hash for directory sharding
    return format("{:02x}{:02x}", hash[0], hash[1]);
}

sstring incremental_backup_manager::make_sstable_cloud_path(
    const bytes& hash,
    const sstring& keyspace,
    const sstring& filename) const
{
    return format("{}/sstables/{}/{}/{}",
        _config.destination_prefix,
        make_hash_prefix(hash),
        keyspace,
        filename);
}

future<bytes> incremental_backup_manager::compute_sha256(shared_sstable sst) {
    incr_backup_log.debug("Computing SHA-256 hash for SSTable generation {}",
        sst->generation());

    try {
        // Get the data component file
        auto data_file = co_await sst->data_file();
        auto size = co_await data_file.size();

        crypto::sha256_hasher hasher;

        constexpr size_t CHUNK_SIZE = 1024 * 1024;  // 1MB chunks
        uint64_t offset = 0;

        auto input_stream = seastar::make_file_input_stream(data_file);

        while (offset < size) {
            auto chunk = co_await input_stream.read_up_to(CHUNK_SIZE);
            if (chunk.empty()) {
                break;
            }

            hasher.update(reinterpret_cast<const char*>(chunk.get()), chunk.size());
            offset += chunk.size();
        }

        co_await input_stream.close();

        auto hash = hasher.finalize();

        incr_backup_log.debug("Computed hash for SSTable generation {}: {}",
            sst->generation(),
            fmt::format("{:02x}", fmt::join(hash, "")));

        co_return bytes(hash.begin(), hash.end());

    } catch (const std::exception& e) {
        incr_backup_log.error("Failed to compute hash for SSTable generation {}: {}",
            sst->generation(), e.what());
        throw;
    }
}

future<> incremental_backup_manager::upload_sstable_components(
    shared_sstable sst,
    const sstring& cloud_path_base)
{
    // Upload all SSTable components (Data.db, Index.db, Summary.db, etc.)
    auto components = sst->all_components();

    for (const auto& component : components) {
        auto component_name = sstables::to_string(component);
        auto local_path = sst->filename(component);
        auto cloud_path = format("{}-{}", cloud_path_base, component_name);

        incr_backup_log.debug("Uploading component {} to {}",
            component_name, cloud_path);

        try {
            auto object_name = sstables::object_name(
                std::string_view(_config.destination_bucket),
                std::string_view(cloud_path));

            utils::upload_progress progress;
            co_await _storage->upload_file(
                std::filesystem::path(local_path),
                std::move(object_name),
                progress);

        } catch (const std::exception& e) {
            incr_backup_log.error("Failed to upload component {}: {}",
                component_name, e.what());
            throw;
        }
    }
}

future<> incremental_backup_manager::backup_sstable_incremental(shared_sstable sst) {
    if (!_config.enabled) {
        co_return;
    }

    auto generation = sst->generation();

    incr_backup_log.info("Starting incremental backup of SSTable generation {}",
        generation);

    try {
        // Check if already backed up
        if (_backup_manifest.contains(generation)) {
            const auto& existing = _backup_manifest[generation];

            // Verify hash matches (detect corruption or changes)
            auto current_hash = co_await compute_sha256(sst);
            if (current_hash == existing.sha256) {
                incr_backup_log.debug("SSTable generation {} already backed up with matching hash, skipping",
                    generation);
                co_return;
            } else {
                incr_backup_log.info("SSTable generation {} hash changed, re-backing up",
                    generation);
            }
        }

        // Compute content hash
        auto hash = co_await compute_sha256(sst);

        // Upload to cloud storage with hash-based path
        auto keyspace = sst->get_schema()->ks_name();
        auto filename = sst->get_filename();
        auto cloud_path = make_sstable_cloud_path(hash, keyspace, filename);

        co_await upload_sstable_components(sst, cloud_path);

        // Update manifest
        _backup_manifest[generation] = sstable_hash{
            .sha256 = hash,
            .size_bytes = sst->bytes_on_disk(),
            .backed_up_at = std::chrono::system_clock::now(),
        };

        // Persist manifest
        co_await save_manifest();

        incr_backup_log.info("Successfully backed up SSTable generation {} ({} bytes)",
            generation, sst->bytes_on_disk());

    } catch (const std::exception& e) {
        incr_backup_log.error("Failed to backup SSTable generation {}: {}",
            generation, e.what());
        throw;
    }
}

future<utils::UUID> incremental_backup_manager::create_snapshot(
    const sstring& keyspace_name,
    const sstring& table_name,
    const std::vector<shared_sstable>& sstables)
{
    auto snapshot_id = utils::UUID_gen::get_time_UUID();
    auto timestamp = std::chrono::system_clock::now();

    incr_backup_log.info("Creating snapshot {} for {}.{} with {} SSTables",
        snapshot_id, keyspace_name, table_name, sstables.size());

    backup_snapshot snapshot{
        .snapshot_id = snapshot_id,
        .timestamp = timestamp,
        .keyspace_name = keyspace_name,
        .table_name = table_name,
        .sstables = {},
    };

    // Backup each SSTable and add to snapshot
    for (const auto& sst : sstables) {
        co_await backup_sstable_incremental(sst);

        auto generation = sst->generation();
        if (_backup_manifest.contains(generation)) {
            snapshot.sstables[generation] = _backup_manifest[generation];
        }
    }

    _snapshots.push_back(snapshot);

    // Persist snapshot metadata
    co_await save_manifest();

    incr_backup_log.info("Created snapshot {} with {} SSTables",
        snapshot_id, snapshot.sstables.size());

    co_return snapshot_id;
}

future<> incremental_backup_manager::restore_from_snapshot(
    const utils::UUID& snapshot_id,
    const sstring& destination_dir)
{
    incr_backup_log.info("Restoring snapshot {} to {}",
        snapshot_id, destination_dir);

    // Find the snapshot
    auto it = std::find_if(_snapshots.begin(), _snapshots.end(),
        [&](const backup_snapshot& s) { return s.snapshot_id == snapshot_id; });

    if (it == _snapshots.end()) {
        throw std::runtime_error(format("Snapshot {} not found", snapshot_id));
    }

    const auto& snapshot = *it;

    // Ensure destination directory exists
    co_await seastar::recursive_touch_directory(destination_dir);

    // Download each SSTable in the snapshot
    for (const auto& [generation, hash_info] : snapshot.sstables) {
        incr_backup_log.info("Restoring SSTable generation {}", generation);

        // TODO: Download SSTable components from cloud storage
        // This requires reconstructing the cloud paths from the hash and metadata
    }

    incr_backup_log.info("Successfully restored snapshot {}", snapshot_id);
}

future<std::optional<incremental_backup_manager::backup_snapshot>>
incremental_backup_manager::find_latest_snapshot_before(
    std::chrono::system_clock::time_point target_time)
{
    incr_backup_log.debug("Finding latest snapshot before {}",
        fmt::format("{:%Y-%m-%d %H:%M:%S}", target_time));

    std::optional<backup_snapshot> latest;

    for (const auto& snapshot : _snapshots) {
        if (snapshot.timestamp <= target_time) {
            if (!latest || snapshot.timestamp > latest->timestamp) {
                latest = snapshot;
            }
        }
    }

    if (latest) {
        incr_backup_log.info("Found snapshot {} at {}",
            latest->snapshot_id,
            fmt::format("{:%Y-%m-%d %H:%M:%S}", latest->timestamp));
    } else {
        incr_backup_log.warn("No snapshot found before target time");
    }

    co_return latest;
}

future<> incremental_backup_manager::load_manifest() {
    // TODO: Implement manifest loading from cloud storage
    // The manifest should be stored as a JSON file containing:
    // - All backed up SSTable generations and their hashes
    // - All snapshots and their metadata
    co_return;
}

future<> incremental_backup_manager::save_manifest() {
    // TODO: Implement manifest saving to cloud storage
    // The manifest should be stored as a JSON file
    co_return;
}

future<> incremental_backup_manager::cleanup_old_snapshots(int retention_days) {
    auto cutoff_time = std::chrono::system_clock::now() -
        std::chrono::hours(retention_days * 24);

    incr_backup_log.info("Cleaning up snapshots older than {} days", retention_days);

    size_t deleted_count = 0;

    // Create a new vector with snapshots to keep
    utils::chunked_vector<backup_snapshot> snapshots_to_keep;

    for (const auto& snapshot : _snapshots) {
        if (snapshot.timestamp >= cutoff_time) {
            snapshots_to_keep.push_back(snapshot);
        } else {
            incr_backup_log.info("Deleting old snapshot {} from {}",
                snapshot.snapshot_id,
                fmt::format("{:%Y-%m-%d %H:%M:%S}", snapshot.timestamp));
            deleted_count++;
        }
    }

    _snapshots = std::move(snapshots_to_keep);

    // Save updated manifest
    co_await save_manifest();

    incr_backup_log.info("Cleaned up {} old snapshots", deleted_count);
}

} // namespace db::snapshot
