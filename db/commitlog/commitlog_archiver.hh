/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include <chrono>
#include <vector>
#include <memory>
#include <seastar/core/future.hh>
#include <seastar/core/sstring.hh>
#include <seastar/core/file.hh>
#include "commitlog_types.hh"
#include "utils/chunked_vector.hh"

namespace sstables {
class object_storage_client;
}

namespace utils {
class upload_progress;
}

namespace db {

/**
 * Commitlog archiver - implements continuous commitlog backup to cloud storage.
 *
 * This component archives closed commitlog segments to cloud storage (S3/GCS)
 * to enable point-in-time recovery (PITR). When a commitlog segment is closed
 * and rotated, it is automatically uploaded to the configured cloud storage
 * destination with encryption.
 *
 * The archiver maintains a manifest of all archived segments with their
 * timestamps, allowing the PITR coordinator to determine which segments
 * need to be downloaded and replayed for a given target timestamp.
 */
class commitlog_archiver {
public:
    struct config {
        bool enabled = false;
        sstring destination_bucket;
        sstring destination_prefix;
        bool compression_enabled = true;
        bool encryption_enabled = true;

        static config from_db_config(const db::config&);
    };

    struct segment_archive {
        segment_id_type segment_id;
        sstring cloud_path;
        std::chrono::system_clock::time_point archived_at;
        std::chrono::system_clock::time_point segment_start_time;
        std::chrono::system_clock::time_point segment_end_time;
        uint64_t size_bytes;

        bool operator==(const segment_archive&) const noexcept = default;
    };

private:
    config _config;
    shared_ptr<sstables::object_storage_client> _storage;
    utils::chunked_vector<segment_archive> _archived_segments;

    sstring make_date_string() const;
    sstring make_cloud_path(segment_id_type id) const;

public:
    explicit commitlog_archiver(config cfg, shared_ptr<sstables::object_storage_client> storage);

    /**
     * Archive a commitlog segment to cloud storage.
     *
     * This method is called when a commitlog segment is closed and rotated.
     * It uploads the segment file to cloud storage with optional compression
     * and encryption.
     *
     * @param id The segment ID
     * @param path The local filesystem path to the segment file
     * @param start_time The timestamp of the first entry in the segment
     * @param end_time The timestamp of the last entry in the segment
     * @return A future that completes when the upload is finished
     */
    future<> archive_segment(
        segment_id_type id,
        const sstring& path,
        std::chrono::system_clock::time_point start_time,
        std::chrono::system_clock::time_point end_time);

    /**
     * Restore commitlog segments needed for PITR.
     *
     * This method downloads all commitlog segments that contain entries
     * between the base snapshot time and the target recovery time.
     *
     * @param base_time The timestamp of the base snapshot
     * @param target_time The target recovery timestamp
     * @return A vector of local filesystem paths to the restored segments
     */
    future<std::vector<sstring>> restore_segments_for_pitr(
        std::chrono::system_clock::time_point base_time,
        std::chrono::system_clock::time_point target_time);

    /**
     * Get the list of all archived segments.
     *
     * @return A vector of segment archive metadata
     */
    const utils::chunked_vector<segment_archive>& get_archived_segments() const {
        return _archived_segments;
    }

    /**
     * Load the archive manifest from cloud storage.
     *
     * This method downloads and parses the manifest file that contains
     * metadata about all archived segments.
     *
     * @return A future that completes when the manifest is loaded
     */
    future<> load_manifest();

    /**
     * Save the archive manifest to cloud storage.
     *
     * This method serializes and uploads the manifest file that contains
     * metadata about all archived segments.
     *
     * @return A future that completes when the manifest is saved
     */
    future<> save_manifest();

    /**
     * Clean up old archived segments based on retention policy.
     *
     * @param retention_days Number of days to retain archived segments
     * @return A future that completes when cleanup is finished
     */
    future<> cleanup_old_segments(int retention_days);

    bool is_enabled() const {
        return _config.enabled;
    }
};

} // namespace db
