/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include "query/statistics.hh"
#include "data_dictionary/data_dictionary.hh"
#include "replica/database_fwd.hh"
#include <seastar/core/future.hh>
#include <seastar/core/sharded.hh>

namespace query {

/// Configuration for statistics collection
struct statistics_collection_config {
    bool enabled = true;
    bool auto_update = true;
    std::chrono::hours update_interval{24};
    size_t sample_size = 100000;
    size_t histogram_buckets = 100;
};

/// Statistics collector for table and column statistics
///
/// Collects statistics by sampling rows from tables to estimate:
/// - Row counts
/// - Column cardinality (distinct values)
/// - Value distributions (histograms)
/// - Null ratios
///
/// Statistics are used by the cost-based query optimizer to estimate
/// query execution costs and choose optimal query plans.
class statistics_collector {
    data_dictionary::database _db;
    statistics_collection_config _config;
    statistics_store _stats_store;

public:
    statistics_collector(data_dictionary::database db, statistics_collection_config config = {})
        : _db(std::move(db))
        , _config(std::move(config))
    {}

    /// Collect statistics for a specific table
    ///
    /// This method samples rows from the table and computes:
    /// - Total row count estimate
    /// - Per-column statistics (cardinality, histograms, null ratios)
    ///
    /// @param tid The table ID to collect statistics for
    /// @return Future that resolves to the collected statistics
    future<table_statistics> collect_table_stats(table_id tid);

    /// Update statistics for a table in the store
    ///
    /// Collects fresh statistics and updates the statistics store.
    ///
    /// @param tid The table ID to update statistics for
    /// @return Future that completes when statistics are updated
    future<> update_table_stats(table_id tid);

    /// Collect statistics for all tables
    ///
    /// Iterates through all tables in the database and collects statistics.
    ///
    /// @return Future that completes when all tables have been processed
    future<> collect_all_stats();

    /// Get the statistics store
    const statistics_store& get_stats_store() const {
        return _stats_store;
    }

    /// Get mutable statistics store
    statistics_store& get_stats_store() {
        return _stats_store;
    }

    /// Check if statistics need updating for a table
    ///
    /// Statistics are considered stale if:
    /// - No statistics exist for the table
    /// - Statistics are older than the configured update interval
    ///
    /// @param tid The table ID to check
    /// @return true if statistics need updating
    bool needs_update(table_id tid) const;

    /// Set configuration
    void set_config(statistics_collection_config config) {
        _config = std::move(config);
    }

    /// Get current configuration
    const statistics_collection_config& get_config() const {
        return _config;
    }

private:
    /// Collect statistics for a specific column
    ///
    /// Analyzes sampled values to compute:
    /// - Distinct count using HyperLogLog or similar cardinality estimation
    /// - Histogram for value distribution
    /// - Null ratio
    /// - Min/max values
    ///
    /// @param col_def The column definition
    /// @param samples Sampled rows to analyze
    /// @return Future that resolves to column statistics
    future<column_statistics> collect_column_stats(
        const column_definition& col_def,
        const std::vector<bytes>& samples);

    /// Sample rows from a table
    ///
    /// Uses reservoir sampling or similar technique to obtain a
    /// representative sample of rows from the table.
    ///
    /// @param table The table to sample from
    /// @param sample_size Number of rows to sample
    /// @return Future that resolves to sampled row data
    future<std::vector<bytes>> sample_rows(
        data_dictionary::table table,
        size_t sample_size);

    /// Estimate total row count from samples
    ///
    /// Uses sampling statistics to estimate the total number of rows
    /// in the table.
    ///
    /// @param table The table being sampled
    /// @param samples The sampled rows
    /// @return Estimated total row count
    uint64_t estimate_total_rows(
        data_dictionary::table table,
        const std::vector<bytes>& samples);

    /// Build histogram from sampled values
    ///
    /// Creates histogram buckets with approximately equal frequencies
    /// (equi-depth histogram) from the sampled values.
    ///
    /// @param values Sampled values (sorted)
    /// @param num_buckets Number of histogram buckets to create
    /// @return Vector of histogram buckets
    std::vector<histogram_bucket> build_histogram(
        std::vector<bytes> values,
        size_t num_buckets);
};

} // namespace query
