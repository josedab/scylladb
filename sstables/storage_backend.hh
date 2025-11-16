/*
 * Copyright (C) 2025-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include <seastar/core/future.hh>
#include <seastar/core/sstring.hh>
#include <seastar/core/file.hh>
#include <seastar/core/temporary_buffer.hh>
#include <memory>

namespace sstables {

/**
 * Storage tier enumeration
 *
 * Represents the different tiers of storage available for SSTable data.
 * - hot: Local SSD storage, fastest access, highest cost
 * - warm: Local HDD or remote SSD, moderate access speed and cost
 * - cold: Cloud object storage (S3/GCS/Azure), slowest access, lowest cost
 */
enum class storage_tier {
    hot,   // Local SSD
    warm,  // Local HDD or remote SSD
    cold,  // Cloud object storage
};

/**
 * Abstract storage backend interface
 *
 * Provides a pluggable abstraction for different storage backends
 * allowing SSTables to be stored on local disk, cloud object stores,
 * or other storage systems.
 */
class storage_backend {
public:
    virtual ~storage_backend() = default;

    /**
     * Read data from storage
     *
     * @param path The path/key of the object to read
     * @param offset Byte offset within the object
     * @param length Number of bytes to read
     * @return Buffer containing the requested data
     */
    virtual future<temporary_buffer<char>> read(
        const sstring& path,
        uint64_t offset,
        uint64_t length) = 0;

    /**
     * Open a file for reading or writing
     *
     * @param path The path/key of the file
     * @param flags Open flags (read/write/create etc.)
     * @return Opened file handle
     */
    virtual future<file> open_file(
        const sstring& path,
        open_flags flags) = 0;

    /**
     * Write data to storage
     *
     * @param path The path/key where data should be written
     * @param data Buffer containing data to write
     */
    virtual future<> write(
        const sstring& path,
        const temporary_buffer<char>& data) = 0;

    /**
     * Upload/write an entire file to storage
     *
     * @param path The destination path/key
     * @param source The source file to upload
     */
    virtual future<> write_file(
        const sstring& path,
        file source) = 0;

    /**
     * Check if an object exists in storage
     *
     * @param path The path/key to check
     * @return true if the object exists, false otherwise
     */
    virtual future<bool> exists(const sstring& path) = 0;

    /**
     * Get the size of an object
     *
     * @param path The path/key of the object
     * @return Size in bytes
     */
    virtual future<uint64_t> size(const sstring& path) = 0;

    /**
     * Remove an object from storage
     *
     * @param path The path/key to remove
     */
    virtual future<> remove(const sstring& path) = 0;

    /**
     * Synchronize all pending writes to durable storage
     */
    virtual future<> sync() = 0;

    /**
     * Close and cleanup the storage backend
     */
    virtual future<> close() = 0;

    /**
     * Get the storage tier of this backend
     *
     * @return The storage tier (hot/warm/cold)
     */
    virtual storage_tier tier() const = 0;

    /**
     * Get a human-readable description of this storage backend
     *
     * @return Description string (e.g., "Local SSD", "S3 us-east-1")
     */
    virtual sstring description() const = 0;
};

/**
 * Statistics for storage backend operations
 */
struct storage_backend_stats {
    uint64_t read_count = 0;
    uint64_t write_count = 0;
    uint64_t read_bytes = 0;
    uint64_t write_bytes = 0;
    uint64_t error_count = 0;
    std::chrono::milliseconds total_read_latency{0};
    std::chrono::milliseconds total_write_latency{0};

    double avg_read_latency_ms() const {
        return read_count > 0 ?
            static_cast<double>(total_read_latency.count()) / read_count : 0.0;
    }

    double avg_write_latency_ms() const {
        return write_count > 0 ?
            static_cast<double>(total_write_latency.count()) / write_count : 0.0;
    }
};

} // namespace sstables
