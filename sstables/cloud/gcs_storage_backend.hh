/*
 * Copyright (C) 2025-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include "sstables/storage_backend.hh"
#include <seastar/core/future.hh>
#include <seastar/core/sstring.hh>

namespace sstables {
namespace cloud {

/**
 * Google Cloud Storage backend configuration
 */
struct gcs_config {
    sstring project_id;
    sstring bucket;
    sstring service_account_key;  // Path to JSON key file or key content
    sstring storage_class = "ARCHIVE";  // STANDARD, NEARLINE, COLDLINE, ARCHIVE
    uint32_t max_concurrent_requests = 100;
    uint32_t timeout_ms = 30000;
};

/**
 * Google Cloud Storage backend
 *
 * Implements storage_backend interface for Google Cloud Storage.
 * Provides cost-effective cold tier storage with various storage
 * classes optimized for different access patterns.
 *
 * Note: This is a simplified implementation. Production use would require
 * the Google Cloud C++ SDK.
 */
class gcs_storage_backend : public storage_backend {
private:
    gcs_config _config;
    sstring _key_prefix;
    storage_backend_stats _stats;
    seastar::semaphore _request_limiter;

    /**
     * Build GCS object name with prefix
     */
    sstring build_object_name(const sstring& path) const {
        if (_key_prefix.empty()) {
            return path;
        }
        return _key_prefix + "/" + path;
    }

    /**
     * Build GCS API endpoint URL
     */
    sstring build_url(const sstring& object_name) const {
        return format("https://storage.googleapis.com/storage/v1/b/{}/o/{}",
                     _config.bucket,
                     object_name);
    }

    /**
     * Get OAuth2 access token
     * This is a placeholder - real implementation would use GCS auth
     */
    future<sstring> get_access_token() const {
        // TODO: Implement proper OAuth2 authentication with service account
        co_return "";
    }

public:
    /**
     * Create a GCS storage backend
     *
     * @param config GCS configuration
     * @param key_prefix Optional prefix for all object names
     */
    gcs_storage_backend(gcs_config config, sstring key_prefix = "")
        : _config(std::move(config))
        , _key_prefix(std::move(key_prefix))
        , _request_limiter(_config.max_concurrent_requests) {
    }

    future<temporary_buffer<char>> read(
        const sstring& path,
        uint64_t offset,
        uint64_t length) override {

        auto start_time = std::chrono::steady_clock::now();

        try {
            auto permit = co_await seastar::get_units(_request_limiter, 1);

            auto object_name = build_object_name(path);
            auto url = build_url(object_name);

            // GCS supports Range reads via HTTP Range header
            // Similar to S3 implementation but using GCS API

            // NOTE: This is a simplified implementation
            // Production would use Google Cloud C++ SDK

            // For now, throw to indicate this needs proper implementation
            throw std::runtime_error(
                "GCS storage backend requires Google Cloud C++ SDK integration");

            // Placeholder for proper implementation:
            // 1. Get OAuth2 access token
            // 2. Make HTTP GET request with Range header
            // 3. Parse response and return data

        } catch (...) {
            _stats.error_count++;
            throw;
        }
    }

    future<file> open_file(
        const sstring& path,
        open_flags flags) override {

        throw std::runtime_error(
            "open_file not supported for GCS backend - use read/write methods");
    }

    future<> write(
        const sstring& path,
        const temporary_buffer<char>& data) override {

        auto start_time = std::chrono::steady_clock::now();

        try {
            auto permit = co_await seastar::get_units(_request_limiter, 1);

            auto object_name = build_object_name(path);

            // GCS upload using JSON API or XML API
            // NOTE: This is a simplified implementation
            // Production would use Google Cloud C++ SDK

            throw std::runtime_error(
                "GCS storage backend requires Google Cloud C++ SDK integration");

        } catch (...) {
            _stats.error_count++;
            throw;
        }
    }

    future<> write_file(
        const sstring& path,
        file source) override {

        // For large files, should use GCS resumable upload
        auto size = co_await source.size();
        temporary_buffer<char> buffer(size);

        auto bytes_read = co_await source.dma_read(0, buffer.get_write(), size);
        buffer.trim(bytes_read);

        co_await write(path, buffer);
    }

    future<bool> exists(const sstring& path) override {
        try {
            auto permit = co_await seastar::get_units(_request_limiter, 1);

            auto object_name = build_object_name(path);

            // GCS GetObject metadata request
            throw std::runtime_error(
                "GCS storage backend requires Google Cloud C++ SDK integration");

        } catch (...) {
            co_return false;
        }
    }

    future<uint64_t> size(const sstring& path) override {
        auto permit = co_await seastar::get_units(_request_limiter, 1);

        auto object_name = build_object_name(path);

        throw std::runtime_error(
            "GCS storage backend requires Google Cloud C++ SDK integration");
    }

    future<> remove(const sstring& path) override {
        auto permit = co_await seastar::get_units(_request_limiter, 1);

        auto object_name = build_object_name(path);

        throw std::runtime_error(
            "GCS storage backend requires Google Cloud C++ SDK integration");
    }

    future<> sync() override {
        // GCS writes are immediately durable
        co_return;
    }

    future<> close() override {
        co_return;
    }

    storage_tier tier() const override {
        return storage_tier::cold;
    }

    sstring description() const override {
        return format("Google Cloud Storage ({}, {}, {})",
                     _config.project_id,
                     _config.bucket,
                     _config.storage_class);
    }

    const storage_backend_stats& stats() const {
        return _stats;
    }
};

} // namespace cloud
} // namespace sstables
