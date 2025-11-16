/*
 * Copyright (C) 2025-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include "sstables/storage_backend.hh"
#include "sstables/tiering_policy.hh"
#include "sstables/cold_tier_cache.hh"
#include "sstables/shared_sstable.hh"
#include <seastar/core/future.hh>
#include <seastar/core/timer.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/semaphore.hh>
#include <memory>
#include <vector>
#include <chrono>

namespace sstables {

/**
 * Tiering manager configuration
 */
struct tiering_manager_config {
    bool enabled = false;
    size_t max_concurrent_migrations = 2;
    size_t max_bandwidth_bytes_per_sec = 100ULL * 1024 * 1024;  // 100 MB/s
    std::chrono::seconds migration_interval = std::chrono::hours(24);
    bool auto_migration_enabled = true;
};

/**
 * Statistics for tiering operations
 */
struct tiering_stats {
    uint64_t migrations_completed = 0;
    uint64_t migrations_failed = 0;
    uint64_t bytes_migrated = 0;
    uint64_t sstables_on_hot_tier = 0;
    uint64_t sstables_on_cold_tier = 0;
    uint64_t bytes_on_hot_tier = 0;
    uint64_t bytes_on_cold_tier = 0;
    std::chrono::milliseconds total_migration_time{0};

    double avg_migration_time_ms() const {
        return migrations_completed > 0 ?
            static_cast<double>(total_migration_time.count()) / migrations_completed : 0.0;
    }

    double storage_cost_savings_estimate() const {
        // Rough estimate: SSD is ~20x more expensive than cloud storage
        constexpr double ssd_cost_per_gb = 0.10;
        constexpr double cloud_cost_per_gb = 0.005;

        auto cold_tier_gb = bytes_on_cold_tier / (1024.0 * 1024.0 * 1024.0);
        auto savings = cold_tier_gb * (ssd_cost_per_gb - cloud_cost_per_gb);

        return savings;  // USD per month
    }
};

/**
 * Tiering manager
 *
 * Orchestrates the migration of SSTables between hot and cold tiers
 * based on configured policies. Manages background migration tasks,
 * rate limiting, and integration with the cold tier cache.
 */
class tiering_manager {
private:
    tiering_manager_config _config;
    std::shared_ptr<storage_backend> _hot_backend;
    std::shared_ptr<storage_backend> _cold_backend;
    std::shared_ptr<tiering_policy> _policy;
    std::unique_ptr<cold_tier_cache> _cache;
    tiering_stats _stats;

    // Concurrency control
    seastar::semaphore _migration_limiter;
    seastar::gate _background_gate;

    // Bandwidth limiting
    struct bandwidth_limiter {
        size_t max_bytes_per_sec;
        size_t bytes_used_this_second = 0;
        std::chrono::steady_clock::time_point last_reset;

        explicit bandwidth_limiter(size_t max_bps)
            : max_bytes_per_sec(max_bps)
            , last_reset(std::chrono::steady_clock::now()) {
        }

        future<> wait_for_bandwidth(size_t bytes) {
            auto now = std::chrono::steady_clock::now();
            auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(
                now - last_reset);

            // Reset counter every second
            if (elapsed >= std::chrono::seconds(1)) {
                bytes_used_this_second = 0;
                last_reset = now;
            }

            // If we would exceed the limit, wait
            if (bytes_used_this_second + bytes > max_bytes_per_sec) {
                auto wait_time = std::chrono::seconds(1) - elapsed;
                co_await seastar::sleep(wait_time);

                // Reset after waiting
                bytes_used_this_second = 0;
                last_reset = std::chrono::steady_clock::now();
            }

            bytes_used_this_second += bytes;
        }
    };

    std::unique_ptr<bandwidth_limiter> _bw_limiter;

    // Periodic migration timer
    seastar::timer<> _migration_timer;

public:
    /**
     * Create a tiering manager
     *
     * @param config Configuration
     * @param hot_backend Backend for hot tier (local SSD)
     * @param cold_backend Backend for cold tier (cloud storage)
     * @param policy Policy for determining when to tier SSTables
     * @param cache Optional cache for cold tier data
     */
    tiering_manager(
        tiering_manager_config config,
        std::shared_ptr<storage_backend> hot_backend,
        std::shared_ptr<storage_backend> cold_backend,
        std::shared_ptr<tiering_policy> policy,
        std::unique_ptr<cold_tier_cache> cache = nullptr)
        : _config(std::move(config))
        , _hot_backend(std::move(hot_backend))
        , _cold_backend(std::move(cold_backend))
        , _policy(std::move(policy))
        , _cache(std::move(cache))
        , _migration_limiter(_config.max_concurrent_migrations)
        , _bw_limiter(std::make_unique<bandwidth_limiter>(
            _config.max_bandwidth_bytes_per_sec))
        , _migration_timer([this] { run_periodic_migration(); }) {

        if (_config.enabled && _config.auto_migration_enabled) {
            start_periodic_migration();
        }
    }

    ~tiering_manager() {
        stop_periodic_migration();
    }

    /**
     * Migrate an SSTable to cold tier
     *
     * @param sst The SSTable to migrate
     * @return Future that completes when migration is done
     */
    future<> migrate_to_cold_tier(shared_sstable sst) {
        auto start_time = std::chrono::steady_clock::now();

        try {
            auto permit = co_await seastar::get_units(_migration_limiter, 1);
            auto gate_holder = _background_gate.hold();

            // Get SSTable size
            auto size = sst->bytes_on_disk();

            // Wait for bandwidth if needed
            co_await _bw_limiter->wait_for_bandwidth(size);

            // TODO: Implement actual migration logic
            // 1. Read SSTable components from hot backend
            // 2. Write to cold backend
            // 3. Update SSTable metadata
            // 4. Remove from hot tier (optionally)

            // For now, this is a placeholder
            _stats.migrations_completed++;
            _stats.bytes_migrated += size;
            _stats.sstables_on_cold_tier++;
            _stats.bytes_on_cold_tier += size;

            if (_stats.sstables_on_hot_tier > 0) {
                _stats.sstables_on_hot_tier--;
                _stats.bytes_on_hot_tier -= size;
            }

            auto end_time = std::chrono::steady_clock::now();
            auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(
                end_time - start_time);
            _stats.total_migration_time += duration;

        } catch (...) {
            _stats.migrations_failed++;
            throw;
        }
    }

    /**
     * Evaluate SSTables and migrate eligible ones to cold tier
     *
     * @param sstables List of SSTables to evaluate
     * @return Number of SSTables migrated
     */
    future<size_t> evaluate_and_migrate(
        const std::vector<shared_sstable>& sstables) {

        if (!_config.enabled) {
            co_return 0;
        }

        size_t migrated = 0;

        for (const auto& sst : sstables) {
            // Check if already on cold tier
            // TODO: Add tier tracking to sstable
            // if (sst->is_on_cold_tier()) continue;

            // Evaluate against policy
            if (_policy->should_tier_to_cold(sst)) {
                co_await migrate_to_cold_tier(sst);
                migrated++;
            }
        }

        co_return migrated;
    }

    /**
     * Read data from appropriate tier (with caching)
     *
     * @param sstable_name SSTable identifier
     * @param component Component to read
     * @param offset Byte offset
     * @param length Number of bytes to read
     * @return Buffer containing the data
     */
    future<temporary_buffer<char>> read(
        const sstring& sstable_name,
        component_type component,
        uint64_t offset,
        uint64_t length,
        storage_tier tier = storage_tier::hot) {

        // Try cache first if reading from cold tier
        if (_cache && tier == storage_tier::cold) {
            auto cached = co_await _cache->get(sstable_name, component);
            if (cached.has_value()) {
                // Return the requested portion from cached data
                auto& full_data = cached.value();
                if (offset + length <= full_data.size()) {
                    temporary_buffer<char> result(length);
                    std::copy(full_data.get() + offset,
                             full_data.get() + offset + length,
                             result.get_write());
                    co_return std::move(result);
                }
            }
        }

        // Read from appropriate backend
        auto backend = tier == storage_tier::cold ? _cold_backend : _hot_backend;
        auto data = co_await backend->read(sstable_name, offset, length);

        // Cache if reading from cold tier
        if (_cache && tier == storage_tier::cold) {
            // Make a copy for caching
            temporary_buffer<char> cache_copy(data.size());
            std::copy(data.get(), data.get() + data.size(),
                     cache_copy.get_write());
            co_await _cache->put(sstable_name, component, std::move(cache_copy));
        }

        co_return std::move(data);
    }

    /**
     * Start periodic background migration
     */
    void start_periodic_migration() {
        if (!_migration_timer.armed()) {
            _migration_timer.arm_periodic(_config.migration_interval);
        }
    }

    /**
     * Stop periodic background migration
     */
    void stop_periodic_migration() {
        _migration_timer.cancel();
    }

    /**
     * Periodic migration task
     */
    void run_periodic_migration() {
        // This would be called periodically to evaluate and migrate SSTables
        // For now, it's a placeholder
        // In a real implementation, this would:
        // 1. Get list of all SSTables
        // 2. Call evaluate_and_migrate()
    }

    /**
     * Wait for all background operations to complete
     */
    future<> stop() {
        stop_periodic_migration();
        co_await _background_gate.close();
    }

    /**
     * Get tiering statistics
     */
    const tiering_stats& stats() const {
        return _stats;
    }

    /**
     * Get cache statistics (if cache is enabled)
     */
    std::optional<cold_tier_cache::stats> cache_stats() const {
        if (_cache) {
            return _cache->get_stats();
        }
        return std::nullopt;
    }

    /**
     * Get configuration
     */
    const tiering_manager_config& config() const {
        return _config;
    }

    /**
     * Update configuration
     */
    void update_config(tiering_manager_config new_config) {
        _config = std::move(new_config);

        // Update dependent components
        _bw_limiter = std::make_unique<bandwidth_limiter>(
            _config.max_bandwidth_bytes_per_sec);

        if (_config.enabled && _config.auto_migration_enabled) {
            start_periodic_migration();
        } else {
            stop_periodic_migration();
        }
    }

    /**
     * Get the tiering policy
     */
    const tiering_policy& policy() const {
        return *_policy;
    }

    /**
     * Update the tiering policy
     */
    void update_policy(std::shared_ptr<tiering_policy> new_policy) {
        _policy = std::move(new_policy);
    }
};

} // namespace sstables
