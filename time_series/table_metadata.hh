/*
 * Copyright (C) 2024-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include <seastar/core/sstring.hh>
#include <chrono>
#include <vector>
#include <optional>
#include "schema/schema_fwd.hh"

namespace time_series {

// Retention tier configuration
struct retention_tier {
    std::chrono::hours retention_period;
    sstring rollup_interval;  // "raw", "1min", "1hour", "1day"

    retention_tier(std::chrono::hours period, sstring interval)
        : retention_period(period)
        , rollup_interval(std::move(interval))
    {}
};

// Downsampling interval configuration
struct downsampling_interval {
    sstring name;              // e.g., "rollup_1min"
    std::chrono::seconds interval;  // e.g., 60s for 1 minute
    std::vector<sstring> aggregations;  // ["min", "max", "avg", "sum", "count"]

    downsampling_interval(sstring n, std::chrono::seconds i, std::vector<sstring> aggs)
        : name(std::move(n))
        , interval(i)
        , aggregations(std::move(aggs))
    {}
};

// Time-series table configuration
struct time_series_config {
    bool enabled{false};
    sstring timestamp_column;
    std::vector<retention_tier> retention_tiers;
    std::vector<downsampling_interval> downsampling_intervals;
    std::chrono::seconds late_arrival_window{3600};  // Default 1 hour

    // Convenience constructors
    time_series_config() = default;

    static time_series_config create_default(const sstring& ts_column) {
        time_series_config config;
        config.enabled = true;
        config.timestamp_column = ts_column;

        // Default retention tiers
        config.retention_tiers.emplace_back(std::chrono::hours(24 * 7), "raw");      // 7 days raw
        config.retention_tiers.emplace_back(std::chrono::hours(24 * 30), "1min");    // 30 days 1-min
        config.retention_tiers.emplace_back(std::chrono::hours(24 * 90), "1hour");   // 90 days 1-hour
        config.retention_tiers.emplace_back(std::chrono::hours(24 * 365), "1day");   // 1 year 1-day

        // Default downsampling intervals
        config.downsampling_intervals.emplace_back(
            "rollup_1min",
            std::chrono::seconds(60),
            std::vector<sstring>{"min", "max", "avg", "sum", "count"}
        );

        config.downsampling_intervals.emplace_back(
            "rollup_1hour",
            std::chrono::seconds(3600),
            std::vector<sstring>{"min", "max", "avg", "sum", "count"}
        );

        config.downsampling_intervals.emplace_back(
            "rollup_1day",
            std::chrono::seconds(86400),
            std::vector<sstring>{"min", "max", "avg", "sum", "count"}
        );

        return config;
    }

    // Check if time-series features are enabled
    bool is_enabled() const {
        return enabled;
    }

    // Get retention period for a specific tier
    std::optional<std::chrono::hours> get_retention_for_tier(const sstring& tier) const {
        for (const auto& rt : retention_tiers) {
            if (rt.rollup_interval == tier) {
                return rt.retention_period;
            }
        }
        return std::nullopt;
    }

    // Get downsampling interval by name
    std::optional<downsampling_interval> get_downsampling_interval(const sstring& name) const {
        for (const auto& ds : downsampling_intervals) {
            if (ds.name == name) {
                return ds;
            }
        }
        return std::nullopt;
    }
};

// Time-series table metadata
class table_metadata {
    time_series_config _config;
    std::vector<table_id> _rollup_tables;  // IDs of auto-generated rollup tables

public:
    table_metadata() = default;

    explicit table_metadata(time_series_config config)
        : _config(std::move(config))
    {}

    // Get time-series configuration
    const time_series_config& config() const {
        return _config;
    }

    // Update configuration
    void update_config(time_series_config new_config) {
        _config = std::move(new_config);
    }

    // Check if time-series is enabled
    bool is_time_series_enabled() const {
        return _config.is_enabled();
    }

    // Get timestamp column name
    const sstring& timestamp_column() const {
        return _config.timestamp_column;
    }

    // Rollup table management
    void add_rollup_table(table_id id) {
        _rollup_tables.push_back(id);
    }

    const std::vector<table_id>& rollup_tables() const {
        return _rollup_tables;
    }

    // Get rollup table ID by name
    std::optional<table_id> get_rollup_table(const sstring& name) const {
        // This would need to be implemented with proper table lookup
        // For now, return nullopt
        return std::nullopt;
    }
};

} // namespace time_series
