/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#include "commitlog_archiver.hh"
#include "db/config.hh"
#include "sstables/object_storage_client.hh"
#include "utils/upload_progress.hh"
#include <seastar/core/coroutine.hh>
#include <seastar/core/fstream.hh>
#include <seastar/util/log.hh>
#include <fmt/chrono.h>

namespace db {

static seastar::logger cl_archiver_log("commitlog_archiver");

commitlog_archiver::config commitlog_archiver::config::from_db_config(const db::config& cfg) {
    config result;
    // TODO: Add actual config parameters to db::config for commitlog archival
    result.enabled = false; // Disabled by default until configuration is added
    return result;
}

commitlog_archiver::commitlog_archiver(config cfg, shared_ptr<sstables::object_storage_client> storage)
    : _config(std::move(cfg))
    , _storage(std::move(storage))
{
}

sstring commitlog_archiver::make_date_string() const {
    auto now = std::chrono::system_clock::now();
    auto time_t = std::chrono::system_clock::to_time_t(now);
    auto tm = *std::localtime(&time_t);
    return format("{:04d}-{:02d}-{:02d}",
        tm.tm_year + 1900,
        tm.tm_mon + 1,
        tm.tm_mday);
}

sstring commitlog_archiver::make_cloud_path(segment_id_type id) const {
    return format("{}/commitlog/{}/{}.log",
        _config.destination_prefix,
        make_date_string(),
        id);
}

future<> commitlog_archiver::archive_segment(
    segment_id_type id,
    const sstring& path,
    std::chrono::system_clock::time_point start_time,
    std::chrono::system_clock::time_point end_time)
{
    if (!_config.enabled) {
        co_return;
    }

    auto start = std::chrono::steady_clock::now();

    cl_archiver_log.info("Archiving commitlog segment {} to cloud storage", id);

    try {
        // Get file size
        auto file_stat = co_await seastar::file_stat(path);
        auto size = file_stat.size;

        // Create cloud path
        auto cloud_path = make_cloud_path(id);
        auto object_name = sstables::object_name(
            std::string_view(_config.destination_bucket),
            std::string_view(cloud_path));

        // Upload to cloud storage
        utils::upload_progress progress;
        co_await _storage->upload_file(
            std::filesystem::path(path),
            std::move(object_name),
            progress);

        auto duration = std::chrono::steady_clock::now() - start;
        auto duration_ms = std::chrono::duration_cast<std::chrono::milliseconds>(duration).count();

        cl_archiver_log.info("Archived segment {} ({} bytes) in {}ms",
            id, size, duration_ms);

        // Track archived segment
        _archived_segments.push_back(segment_archive{
            .segment_id = id,
            .cloud_path = cloud_path,
            .archived_at = std::chrono::system_clock::now(),
            .segment_start_time = start_time,
            .segment_end_time = end_time,
            .size_bytes = size,
        });

        // Save updated manifest
        co_await save_manifest();

    } catch (const std::exception& e) {
        cl_archiver_log.error("Failed to archive segment {}: {}", id, e.what());
        throw;
    }
}

future<std::vector<sstring>> commitlog_archiver::restore_segments_for_pitr(
    std::chrono::system_clock::time_point base_time,
    std::chrono::system_clock::time_point target_time)
{
    cl_archiver_log.info("Restoring commitlog segments for PITR (base={}, target={})",
        fmt::format("{:%Y-%m-%d %H:%M:%S}", base_time),
        fmt::format("{:%Y-%m-%d %H:%M:%S}", target_time));

    std::vector<sstring> restored_paths;

    for (const auto& archive : _archived_segments) {
        // Include segments that overlap with the time range [base_time, target_time]
        bool overlaps = (archive.segment_start_time <= target_time) &&
                       (archive.segment_end_time >= base_time);

        if (overlaps) {
            // Download from cloud storage
            auto local_path = format("/tmp/pitr_restore/{}.log", archive.segment_id);

            cl_archiver_log.info("Downloading segment {} from {}",
                archive.segment_id, archive.cloud_path);

            try {
                // Ensure directory exists
                co_await seastar::recursive_touch_directory("/tmp/pitr_restore");

                // Create object name
                auto object_name = sstables::object_name(
                    std::string_view(_config.destination_bucket),
                    std::string_view(archive.cloud_path));

                // Download the segment
                auto source = _storage->make_download_source(std::move(object_name));
                auto output_file = co_await seastar::open_file_dma(
                    local_path,
                    seastar::open_flags::create | seastar::open_flags::wo);

                co_await seastar::copy(source, output_file.output_stream(0));
                co_await output_file.close();

                restored_paths.push_back(local_path);

                cl_archiver_log.info("Downloaded segment {} to {}",
                    archive.segment_id, local_path);

            } catch (const std::exception& e) {
                cl_archiver_log.error("Failed to download segment {}: {}",
                    archive.segment_id, e.what());
                throw;
            }
        }
    }

    cl_archiver_log.info("Restored {} segments for PITR", restored_paths.size());
    co_return restored_paths;
}

future<> commitlog_archiver::load_manifest() {
    // TODO: Implement manifest loading from cloud storage
    // The manifest should be stored as a JSON file containing all segment metadata
    co_return;
}

future<> commitlog_archiver::save_manifest() {
    // TODO: Implement manifest saving to cloud storage
    // The manifest should be stored as a JSON file containing all segment metadata
    co_return;
}

future<> commitlog_archiver::cleanup_old_segments(int retention_days) {
    auto cutoff_time = std::chrono::system_clock::now() -
        std::chrono::hours(retention_days * 24);

    cl_archiver_log.info("Cleaning up archived segments older than {} days", retention_days);

    size_t deleted_count = 0;

    // Create a new vector with segments to keep
    utils::chunked_vector<segment_archive> segments_to_keep;

    for (const auto& archive : _archived_segments) {
        if (archive.archived_at >= cutoff_time) {
            segments_to_keep.push_back(archive);
        } else {
            // Delete from cloud storage
            try {
                auto object_name = sstables::object_name(
                    std::string_view(_config.destination_bucket),
                    std::string_view(archive.cloud_path));

                co_await _storage->delete_object(std::move(object_name));
                deleted_count++;

                cl_archiver_log.debug("Deleted old segment {} from {}",
                    archive.segment_id, archive.cloud_path);

            } catch (const std::exception& e) {
                cl_archiver_log.warn("Failed to delete old segment {}: {}",
                    archive.segment_id, e.what());
                // Continue with cleanup even if some deletions fail
            }
        }
    }

    _archived_segments = std::move(segments_to_keep);

    // Save updated manifest
    co_await save_manifest();

    cl_archiver_log.info("Cleaned up {} old archived segments", deleted_count);
}

} // namespace db
