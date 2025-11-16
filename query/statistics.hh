/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include <chrono>
#include <unordered_map>
#include <vector>
#include "bytes/bytes.hh"
#include "schema/schema_fwd.hh"
#include "utils/UUID.hh"

namespace query {

/// Histogram bucket for storing value distribution statistics
struct histogram_bucket {
    bytes lower_bound;
    bytes upper_bound;
    uint64_t row_count;
    double cumulative_frequency;

    histogram_bucket() = default;
    histogram_bucket(bytes lower, bytes upper, uint64_t count, double freq)
        : lower_bound(std::move(lower))
        , upper_bound(std::move(upper))
        , row_count(count)
        , cumulative_frequency(freq)
    {}
};

/// Statistics for a single column
struct column_statistics {
    sstring column_name;

    // Cardinality estimates
    uint64_t distinct_count = 0;      // Number of unique values
    double distinct_ratio = 0.0;       // distinct / total rows

    // Distribution (histogram with configurable bucket count)
    std::vector<histogram_bucket> histogram;

    // Null statistics
    uint64_t null_count = 0;
    double null_ratio = 0.0;

    // Min/max values (for range estimates)
    bytes min_value;
    bytes max_value;

    column_statistics() = default;
    explicit column_statistics(sstring name)
        : column_name(std::move(name))
    {}
};

/// Statistics for an entire table
struct table_statistics {
    table_id table;
    uint64_t row_count = 0;
    uint64_t total_size_bytes = 0;
    std::chrono::system_clock::time_point last_updated;

    // Per-column statistics indexed by column name
    std::unordered_map<sstring, column_statistics> columns;

    table_statistics() = default;
    explicit table_statistics(table_id tid)
        : table(tid)
        , last_updated(std::chrono::system_clock::now())
    {}

    /// Check if statistics are stale and need refresh
    bool is_stale(std::chrono::hours max_age) const {
        auto now = std::chrono::system_clock::now();
        auto age = std::chrono::duration_cast<std::chrono::hours>(now - last_updated);
        return age > max_age;
    }
};

/// Statistics store for all tables in the database
class statistics_store {
    std::unordered_map<table_id, table_statistics> _table_stats;

public:
    statistics_store() = default;

    /// Store statistics for a table
    void update_table_stats(table_id tid, table_statistics stats) {
        _table_stats[tid] = std::move(stats);
    }

    /// Retrieve statistics for a table (if available)
    const table_statistics* get_table_stats(table_id tid) const {
        auto it = _table_stats.find(tid);
        return it != _table_stats.end() ? &it->second : nullptr;
    }

    /// Check if statistics exist for a table
    bool has_stats(table_id tid) const {
        return _table_stats.contains(tid);
    }

    /// Remove statistics for a table
    void remove_table_stats(table_id tid) {
        _table_stats.erase(tid);
    }

    /// Get all table IDs with statistics
    std::vector<table_id> get_all_table_ids() const {
        std::vector<table_id> result;
        result.reserve(_table_stats.size());
        for (const auto& [tid, _] : _table_stats) {
            result.push_back(tid);
        }
        return result;
    }

    /// Clear all statistics
    void clear() {
        _table_stats.clear();
    }
};

} // namespace query
