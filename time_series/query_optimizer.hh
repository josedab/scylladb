/*
 * Copyright (C) 2024-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include <seastar/core/sstring.hh>
#include <chrono>
#include <optional>
#include "schema/schema_fwd.hh"

namespace replica {
    class table;
}

namespace time_series {

struct time_range {
    std::chrono::system_clock::time_point start;
    std::chrono::system_clock::time_point end;
};

enum class rollup_interval {
    raw,          // No rollup
    one_minute,   // 1-minute aggregates
    one_hour,     // 1-hour aggregates
    one_day       // 1-day aggregates
};

class query_optimizer {
public:
    // Select appropriate rollup table based on query time span
    static std::optional<rollup_interval> select_rollup_interval(
        std::chrono::seconds query_span);

    // Get rollup table name for a given base table and interval
    static sstring get_rollup_table_name(
        const sstring& base_table_name,
        rollup_interval interval);

    // Determine if a table should use time-series optimizations
    static bool should_use_time_series_optimization(
        const replica::table* tbl,
        const std::optional<time_range>& range);

    // Calculate optimal rollup based on query characteristics
    static rollup_interval calculate_optimal_rollup(
        std::chrono::seconds query_span,
        size_t estimated_row_count);

private:
    // Threshold values for rollup selection
    static constexpr std::chrono::seconds RAW_DATA_THRESHOLD{3600};      // 1 hour
    static constexpr std::chrono::seconds ONE_MIN_THRESHOLD{86400};      // 1 day
    static constexpr std::chrono::seconds ONE_HOUR_THRESHOLD{604800};    // 7 days
};

// Rollup selection rules:
// - Span < 1 hour → use raw data
// - Span 1 hour - 1 day → use 1-min rollup
// - Span 1 day - 7 days → use 1-hour rollup
// - Span > 7 days → use 1-day rollup

inline std::optional<rollup_interval>
query_optimizer::select_rollup_interval(std::chrono::seconds query_span) {
    using namespace std::chrono_literals;

    if (query_span < RAW_DATA_THRESHOLD) {
        return rollup_interval::raw;
    } else if (query_span < ONE_MIN_THRESHOLD) {
        return rollup_interval::one_minute;
    } else if (query_span < ONE_HOUR_THRESHOLD) {
        return rollup_interval::one_hour;
    } else {
        return rollup_interval::one_day;
    }
}

inline sstring query_optimizer::get_rollup_table_name(
    const sstring& base_table_name,
    rollup_interval interval) {

    switch (interval) {
    case rollup_interval::raw:
        return base_table_name;
    case rollup_interval::one_minute:
        return base_table_name + "_rollup_1min";
    case rollup_interval::one_hour:
        return base_table_name + "_rollup_1hour";
    case rollup_interval::one_day:
        return base_table_name + "_rollup_1day";
    }
    return base_table_name;
}

inline bool query_optimizer::should_use_time_series_optimization(
    const replica::table* tbl,
    const std::optional<time_range>& range) {

    // Only optimize if:
    // 1. Table has time-series features enabled
    // 2. Query has a time range restriction
    // 3. Time range is sufficiently large to benefit from rollups

    if (!tbl || !range) {
        return false;
    }

    auto span = std::chrono::duration_cast<std::chrono::seconds>(
        range->end - range->start);

    return span >= RAW_DATA_THRESHOLD;
}

inline rollup_interval query_optimizer::calculate_optimal_rollup(
    std::chrono::seconds query_span,
    size_t estimated_row_count) {

    // Consider both time span and estimated row count
    // If row count is very large, prefer higher aggregation level

    constexpr size_t HIGH_ROW_COUNT_THRESHOLD = 1000000;  // 1M rows

    auto interval_by_span = select_rollup_interval(query_span);

    if (estimated_row_count > HIGH_ROW_COUNT_THRESHOLD) {
        // Prefer higher aggregation for large datasets
        if (interval_by_span == rollup_interval::one_minute) {
            return rollup_interval::one_hour;
        }
    }

    return interval_by_span.value_or(rollup_interval::raw);
}

} // namespace time_series
