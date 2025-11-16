/*
 * Copyright (C) 2025-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include "sstables/storage_backend.hh"
#include <seastar/core/file.hh>
#include <seastar/core/reactor.hh>
#include <filesystem>

namespace sstables {

/**
 * Local filesystem storage backend
 *
 * Implements storage_backend interface for local disk storage (SSD/HDD).
 * This is the default storage backend for hot tier data.
 */
class local_storage_backend : public storage_backend {
private:
    std::filesystem::path _base_directory;
    storage_tier _tier;
    storage_backend_stats _stats;

public:
    /**
     * Create a local storage backend
     *
     * @param base_directory Base directory for storing files
     * @param tier The storage tier (hot or warm for local storage)
     */
    local_storage_backend(std::filesystem::path base_directory,
                         storage_tier tier = storage_tier::hot)
        : _base_directory(std::move(base_directory))
        , _tier(tier) {
        if (_tier == storage_tier::cold) {
            throw std::invalid_argument("Local storage cannot be cold tier");
        }
    }

    future<temporary_buffer<char>> read(
        const sstring& path,
        uint64_t offset,
        uint64_t length) override {

        auto start_time = std::chrono::steady_clock::now();

        try {
            auto full_path = _base_directory / std::string(path);
            auto f = co_await open_file_dma(full_path.native(),
                                           open_flags::ro);

            temporary_buffer<char> buffer(length);
            auto bytes_read = co_await f.dma_read(offset,
                                                 buffer.get_write(),
                                                 length);

            buffer.trim(bytes_read);
            co_await f.close();

            _stats.read_count++;
            _stats.read_bytes += bytes_read;

            auto end_time = std::chrono::steady_clock::now();
            auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(
                end_time - start_time);
            _stats.total_read_latency += duration;

            co_return std::move(buffer);

        } catch (...) {
            _stats.error_count++;
            throw;
        }
    }

    future<file> open_file(
        const sstring& path,
        open_flags flags) override {

        auto full_path = _base_directory / std::string(path);
        co_return co_await open_file_dma(full_path.native(), flags);
    }

    future<> write(
        const sstring& path,
        const temporary_buffer<char>& data) override {

        auto start_time = std::chrono::steady_clock::now();

        try {
            auto full_path = _base_directory / std::string(path);

            // Ensure parent directory exists
            auto parent = full_path.parent_path();
            if (!parent.empty() && !std::filesystem::exists(parent)) {
                std::filesystem::create_directories(parent);
            }

            auto f = co_await open_file_dma(full_path.native(),
                                           open_flags::wo |
                                           open_flags::create |
                                           open_flags::truncate);

            co_await f.dma_write(0, data.get(), data.size());
            co_await f.flush();
            co_await f.close();

            _stats.write_count++;
            _stats.write_bytes += data.size();

            auto end_time = std::chrono::steady_clock::now();
            auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(
                end_time - start_time);
            _stats.total_write_latency += duration;

        } catch (...) {
            _stats.error_count++;
            throw;
        }
    }

    future<> write_file(
        const sstring& path,
        file source) override {

        auto start_time = std::chrono::steady_clock::now();

        try {
            auto full_path = _base_directory / std::string(path);

            // Ensure parent directory exists
            auto parent = full_path.parent_path();
            if (!parent.empty() && !std::filesystem::exists(parent)) {
                std::filesystem::create_directories(parent);
            }

            auto dest = co_await open_file_dma(full_path.native(),
                                              open_flags::wo |
                                              open_flags::create |
                                              open_flags::truncate);

            // Copy file in chunks
            constexpr size_t chunk_size = 1024 * 1024; // 1MB chunks
            uint64_t offset = 0;
            uint64_t total_bytes = 0;

            while (true) {
                temporary_buffer<char> buffer(chunk_size);
                auto bytes_read = co_await source.dma_read(offset,
                                                          buffer.get_write(),
                                                          chunk_size);

                if (bytes_read == 0) {
                    break;
                }

                co_await dest.dma_write(offset, buffer.get(), bytes_read);
                offset += bytes_read;
                total_bytes += bytes_read;
            }

            co_await dest.flush();
            co_await dest.close();

            _stats.write_count++;
            _stats.write_bytes += total_bytes;

            auto end_time = std::chrono::steady_clock::now();
            auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(
                end_time - start_time);
            _stats.total_write_latency += duration;

        } catch (...) {
            _stats.error_count++;
            throw;
        }
    }

    future<bool> exists(const sstring& path) override {
        auto full_path = _base_directory / std::string(path);
        co_return std::filesystem::exists(full_path);
    }

    future<uint64_t> size(const sstring& path) override {
        auto full_path = _base_directory / std::string(path);

        if (!std::filesystem::exists(full_path)) {
            throw std::runtime_error(
                format("File does not exist: {}", full_path.native()));
        }

        co_return std::filesystem::file_size(full_path);
    }

    future<> remove(const sstring& path) override {
        auto full_path = _base_directory / std::string(path);

        if (std::filesystem::exists(full_path)) {
            std::filesystem::remove(full_path);
        }

        co_return;
    }

    future<> sync() override {
        // For local filesystem, sync is handled by individual file operations
        co_return;
    }

    future<> close() override {
        // No cleanup needed for local filesystem
        co_return;
    }

    storage_tier tier() const override {
        return _tier;
    }

    sstring description() const override {
        return format("Local {} ({})",
                     _tier == storage_tier::hot ? "SSD" : "HDD",
                     _base_directory.native());
    }

    const storage_backend_stats& stats() const {
        return _stats;
    }
};

} // namespace sstables
