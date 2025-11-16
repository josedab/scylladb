/*
 * Copyright (C) 2025-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include "sstables/shared_sstable.hh"
#include <seastar/core/sstring.hh>
#include <chrono>
#include <memory>
#include <vector>

namespace sstables {

/**
 * Abstract tiering policy interface
 *
 * Defines the policy for determining when SSTables should be
 * migrated from hot tier (local SSD) to cold tier (cloud storage).
 */
class tiering_policy {
public:
    virtual ~tiering_policy() = default;

    /**
     * Determine if an SSTable should be migrated to cold tier
     *
     * @param sst The SSTable to evaluate
     * @return true if the SSTable should be on cold tier
     */
    virtual bool should_tier_to_cold(const shared_sstable& sst) const = 0;

    /**
     * Get a description of this policy
     */
    virtual sstring description() const = 0;
};

/**
 * Time-based tiering policy
 *
 * Migrates SSTables to cold tier based on their age.
 * Age is determined by the maximum timestamp in the SSTable.
 */
class time_based_tiering_policy : public tiering_policy {
private:
    std::chrono::hours _age_threshold;

    /**
     * Convert API timestamp (microseconds since epoch) to time_point
     */
    static std::chrono::system_clock::time_point timestamp_to_time_point(
        int64_t timestamp_micros) {

        auto duration = std::chrono::microseconds(timestamp_micros);
        return std::chrono::system_clock::time_point(
            std::chrono::duration_cast<std::chrono::system_clock::duration>(duration));
    }

public:
    /**
     * Create a time-based tiering policy
     *
     * @param threshold SSTables older than this threshold will be tiered to cold
     */
    explicit time_based_tiering_policy(std::chrono::hours threshold)
        : _age_threshold(threshold) {
    }

    bool should_tier_to_cold(const shared_sstable& sst) const override {
        // Get the maximum timestamp from SSTable stats
        auto stats = sst->get_stats_metadata();
        auto max_timestamp = stats.max_timestamp;

        // Calculate age
        auto sstable_time = timestamp_to_time_point(max_timestamp);
        auto now = std::chrono::system_clock::now();
        auto age = std::chrono::duration_cast<std::chrono::hours>(now - sstable_time);

        return age > _age_threshold;
    }

    sstring description() const override {
        return format("Time-based (age > {} hours)", _age_threshold.count());
    }

    std::chrono::hours threshold() const {
        return _age_threshold;
    }
};

/**
 * Access frequency-based tiering policy
 *
 * Migrates SSTables to cold tier based on read access frequency.
 * SSTables that are rarely accessed are candidates for cold tier.
 */
class access_frequency_tiering_policy : public tiering_policy {
private:
    double _cold_threshold_reads_per_day;

    /**
     * Access metrics for an SSTable
     * Note: This would need to be tracked by the SSTable class
     */
    struct access_metrics {
        uint64_t read_count = 0;
        std::chrono::system_clock::time_point created_at;

        double days_since_creation() const {
            auto now = std::chrono::system_clock::now();
            auto duration = now - created_at;
            return std::chrono::duration<double, std::ratio<86400>>(duration).count();
        }
    };

public:
    /**
     * Create an access frequency-based tiering policy
     *
     * @param threshold SSTables with fewer reads per day will be tiered to cold
     */
    explicit access_frequency_tiering_policy(double reads_per_day_threshold)
        : _cold_threshold_reads_per_day(reads_per_day_threshold) {
    }

    bool should_tier_to_cold(const shared_sstable& sst) const override {
        // Note: This requires access tracking to be implemented in sstable class
        // For now, return false as a placeholder

        // TODO: Implement access tracking in sstable class
        // auto metrics = sst->get_access_metrics();
        // auto reads_per_day = metrics.read_count / metrics.days_since_creation();
        // return reads_per_day < _cold_threshold_reads_per_day;

        return false;
    }

    sstring description() const override {
        return format("Access frequency (< {} reads/day)",
                     _cold_threshold_reads_per_day);
    }

    double threshold() const {
        return _cold_threshold_reads_per_day;
    }
};

/**
 * Size-based tiering policy
 *
 * Migrates large SSTables to cold tier.
 * Large, infrequently accessed SSTables are good candidates for cloud storage.
 */
class size_based_tiering_policy : public tiering_policy {
private:
    uint64_t _min_size_bytes;

public:
    /**
     * Create a size-based tiering policy
     *
     * @param min_size_mb Minimum SSTable size in MB for cold tier migration
     */
    explicit size_based_tiering_policy(uint64_t min_size_mb)
        : _min_size_bytes(min_size_mb * 1024 * 1024) {
    }

    bool should_tier_to_cold(const shared_sstable& sst) const override {
        auto size = sst->bytes_on_disk();
        return size >= _min_size_bytes;
    }

    sstring description() const override {
        return format("Size-based (>= {} MB)", _min_size_bytes / (1024 * 1024));
    }

    uint64_t threshold_bytes() const {
        return _min_size_bytes;
    }
};

/**
 * Composite tiering policy
 *
 * Combines multiple policies using AND or OR logic.
 */
class composite_tiering_policy : public tiering_policy {
public:
    enum class mode {
        all,  // All policies must agree (AND)
        any,  // Any policy can trigger (OR)
    };

private:
    std::vector<std::shared_ptr<tiering_policy>> _policies;
    mode _mode;

public:
    /**
     * Create a composite tiering policy
     *
     * @param policies List of policies to combine
     * @param m Combination mode (all or any)
     */
    composite_tiering_policy(
        std::vector<std::shared_ptr<tiering_policy>> policies,
        mode m = mode::all)
        : _policies(std::move(policies))
        , _mode(m) {
    }

    bool should_tier_to_cold(const shared_sstable& sst) const override {
        if (_policies.empty()) {
            return false;
        }

        if (_mode == mode::all) {
            // All policies must agree
            for (const auto& policy : _policies) {
                if (!policy->should_tier_to_cold(sst)) {
                    return false;
                }
            }
            return true;
        } else {
            // Any policy can trigger
            for (const auto& policy : _policies) {
                if (policy->should_tier_to_cold(sst)) {
                    return true;
                }
            }
            return false;
        }
    }

    sstring description() const override {
        sstring result = _mode == mode::all ? "All of: [" : "Any of: [";

        for (size_t i = 0; i < _policies.size(); ++i) {
            if (i > 0) {
                result += ", ";
            }
            result += _policies[i]->description();
        }

        result += "]";
        return result;
    }

    void add_policy(std::shared_ptr<tiering_policy> policy) {
        _policies.push_back(std::move(policy));
    }

    const std::vector<std::shared_ptr<tiering_policy>>& policies() const {
        return _policies;
    }

    mode combination_mode() const {
        return _mode;
    }
};

/**
 * Manual tiering policy
 *
 * Allows manual specification of SSTables to tier.
 * Useful for testing or explicit user control.
 */
class manual_tiering_policy : public tiering_policy {
private:
    std::unordered_set<generation_type> _cold_tier_generations;

public:
    manual_tiering_policy() = default;

    bool should_tier_to_cold(const shared_sstable& sst) const override {
        return _cold_tier_generations.count(sst->generation()) > 0;
    }

    sstring description() const override {
        return format("Manual ({} SSTables marked)", _cold_tier_generations.size());
    }

    void mark_for_cold_tier(generation_type gen) {
        _cold_tier_generations.insert(gen);
    }

    void unmark_for_cold_tier(generation_type gen) {
        _cold_tier_generations.erase(gen);
    }

    void clear() {
        _cold_tier_generations.clear();
    }
};

} // namespace sstables
