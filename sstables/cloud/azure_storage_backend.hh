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
 * Azure Blob Storage backend configuration
 */
struct azure_config {
    sstring account_name;
    sstring account_key;
    sstring container_name;
    sstring access_tier = "Archive";  // Hot, Cool, Archive
    sstring endpoint_suffix = "core.windows.net";
    uint32_t max_concurrent_requests = 100;
    uint32_t timeout_ms = 30000;
    bool use_https = true;
};

/**
 * Azure Blob Storage backend
 *
 * Implements storage_backend interface for Microsoft Azure Blob Storage.
 * Provides cost-effective cold tier storage with various access tiers
 * optimized for different usage patterns.
 *
 * Note: This is a simplified implementation. Production use would require
 * the Azure Storage SDK for C++.
 */
class azure_storage_backend : public storage_backend {
private:
    azure_config _config;
    sstring _blob_prefix;
    storage_backend_stats _stats;
    seastar::semaphore _request_limiter;

    /**
     * Build blob name with prefix
     */
    sstring build_blob_name(const sstring& path) const {
        if (_blob_prefix.empty()) {
            return path;
        }
        return _blob_prefix + "/" + path;
    }

    /**
     * Build Azure Blob Storage endpoint URL
     */
    sstring build_url(const sstring& blob_name) const {
        return format("{}://{}.blob.{}/{}/{}",
                     _config.use_https ? "https" : "http",
                     _config.account_name,
                     _config.endpoint_suffix,
                     _config.container_name,
                     blob_name);
    }

    /**
     * Generate Azure Shared Key authentication header
     * This is a placeholder - real implementation would use Azure SDK
     */
    sstring generate_auth_header(const sstring& method,
                                 const sstring& blob_name,
                                 const std::map<sstring, sstring>& headers) const {
        // TODO: Implement proper Azure Shared Key signature
        return "";
    }

public:
    /**
     * Create an Azure Blob Storage backend
     *
     * @param config Azure configuration
     * @param blob_prefix Optional prefix for all blob names
     */
    azure_storage_backend(azure_config config, sstring blob_prefix = "")
        : _config(std::move(config))
        , _blob_prefix(std::move(blob_prefix))
        , _request_limiter(_config.max_concurrent_requests) {
    }

    future<temporary_buffer<char>> read(
        const sstring& path,
        uint64_t offset,
        uint64_t length) override {

        auto start_time = std::chrono::steady_clock::now();

        try {
            auto permit = co_await seastar::get_units(_request_limiter, 1);

            auto blob_name = build_blob_name(path);
            auto url = build_url(blob_name);

            // Azure Blob Get with Range header
            // NOTE: This is a simplified implementation
            // Production would use Azure Storage SDK for C++

            throw std::runtime_error(
                "Azure storage backend requires Azure Storage SDK integration");

        } catch (...) {
            _stats.error_count++;
            throw;
        }
    }

    future<file> open_file(
        const sstring& path,
        open_flags flags) override {

        throw std::runtime_error(
            "open_file not supported for Azure backend - use read/write methods");
    }

    future<> write(
        const sstring& path,
        const temporary_buffer<char>& data) override {

        auto start_time = std::chrono::steady_clock::now();

        try {
            auto permit = co_await seastar::get_units(_request_limiter, 1);

            auto blob_name = build_blob_name(path);

            // Azure Blob Put
            // NOTE: This is a simplified implementation
            // Production would use Azure Storage SDK for C++

            throw std::runtime_error(
                "Azure storage backend requires Azure Storage SDK integration");

        } catch (...) {
            _stats.error_count++;
            throw;
        }
    }

    future<> write_file(
        const sstring& path,
        file source) override {

        // For large files, should use Azure Block Blob with block upload
        auto size = co_await source.size();
        temporary_buffer<char> buffer(size);

        auto bytes_read = co_await source.dma_read(0, buffer.get_write(), size);
        buffer.trim(bytes_read);

        co_await write(path, buffer);
    }

    future<bool> exists(const sstring& path) override {
        try {
            auto permit = co_await seastar::get_units(_request_limiter, 1);

            auto blob_name = build_blob_name(path);

            throw std::runtime_error(
                "Azure storage backend requires Azure Storage SDK integration");

        } catch (...) {
            co_return false;
        }
    }

    future<uint64_t> size(const sstring& path) override {
        auto permit = co_await seastar::get_units(_request_limiter, 1);

        auto blob_name = build_blob_name(path);

        throw std::runtime_error(
            "Azure storage backend requires Azure Storage SDK integration");
    }

    future<> remove(const sstring& path) override {
        auto permit = co_await seastar::get_units(_request_limiter, 1);

        auto blob_name = build_blob_name(path);

        throw std::runtime_error(
            "Azure storage backend requires Azure Storage SDK integration");
    }

    future<> sync() override {
        // Azure writes are immediately durable
        co_return;
    }

    future<> close() override {
        co_return;
    }

    storage_tier tier() const override {
        return storage_tier::cold;
    }

    sstring description() const override {
        return format("Azure Blob Storage ({}, {}, {})",
                     _config.account_name,
                     _config.container_name,
                     _config.access_tier);
    }

    const storage_backend_stats& stats() const {
        return _stats;
    }
};

} // namespace cloud
} // namespace sstables
