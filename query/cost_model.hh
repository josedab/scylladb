/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include "query/statistics.hh"
#include <vector>
#include <cmath>
#include <algorithm>

namespace query {

/// Filter operation types for selectivity estimation
enum class filter_op {
    eq,        // Equality (=)
    ne,        // Not equal (!=)
    lt,        // Less than (<)
    le,        // Less than or equal (<=)
    gt,        // Greater than (>)
    ge,        // Greater than or equal (>=)
    range,     // Range (BETWEEN)
    in,        // IN clause
    like,      // LIKE pattern matching
    is_null,   // IS NULL
    is_not_null // IS NOT NULL
};

/// Filter expression for cost estimation
struct filter_expression {
    sstring column_name;
    filter_op op;

    // For range operations
    bytes lower_bound;
    bytes upper_bound;

    // For IN operations
    std::vector<bytes> values;

    filter_expression() = default;
    filter_expression(sstring col, filter_op operation)
        : column_name(std::move(col))
        , op(operation)
    {}
};

/// Join algorithm types
enum class join_algorithm {
    nested_loop,   // Nested loop join
    hash_join,     // Hash join
    merge_join,    // Sort-merge join
    index_join     // Index nested loop join
};

/// Query execution cost components
struct cost {
    double io_cost = 0.0;       // I/O operations (page reads/writes)
    double cpu_cost = 0.0;      // CPU cycles for processing rows
    double memory_cost = 0.0;   // Memory bytes needed
    double network_cost = 0.0;  // Network bytes transferred (for distributed queries)

    /// Total weighted cost
    double total() const {
        return io_cost + cpu_cost + memory_cost + network_cost;
    }

    /// Add costs
    cost& operator+=(const cost& other) {
        io_cost += other.io_cost;
        cpu_cost += other.cpu_cost;
        memory_cost += other.memory_cost;
        network_cost += other.network_cost;
        return *this;
    }

    /// Multiply cost by a factor
    cost& operator*=(double factor) {
        io_cost *= factor;
        cpu_cost *= factor;
        memory_cost *= factor;
        network_cost *= factor;
        return *this;
    }
};

inline cost operator+(cost lhs, const cost& rhs) {
    lhs += rhs;
    return lhs;
}

inline cost operator*(cost c, double factor) {
    c *= factor;
    return c;
}

/// Cost model for query optimization
///
/// Estimates the cost of different query execution strategies based on:
/// - Table and column statistics
/// - Filter selectivity
/// - Join algorithms
/// - Data distribution
class cost_model {
public:
    // Cost constants (tunable based on hardware characteristics)
    static constexpr double PAGE_SIZE = 4096.0;
    static constexpr double CPU_COST_PER_ROW = 0.01;
    static constexpr double CPU_COST_PER_COMPARISON = 0.001;
    static constexpr double HASH_BUILD_COST_PER_ROW = 0.02;
    static constexpr double HASH_PROBE_COST_PER_ROW = 0.015;
    static constexpr double SORT_COST_FACTOR = 1.5;
    static constexpr double NETWORK_COST_PER_BYTE = 0.0001;
    static constexpr size_t MAX_BUFFER_SIZE = 256 * 1024 * 1024; // 256 MB

    // Selectivity bounds
    static constexpr double MIN_SELECTIVITY = 0.01;  // Minimum 1%
    static constexpr double MAX_SELECTIVITY = 1.0;   // Maximum 100%

    cost_model() = default;

    /// Estimate cost of a table scan with optional filters
    ///
    /// Computes the cost of scanning a table and applying filters.
    /// Includes I/O cost for reading pages, CPU cost for processing rows,
    /// and memory cost for buffering.
    ///
    /// @param table_stats Statistics for the table being scanned
    /// @param filters Filters to apply during the scan
    /// @return Estimated cost of the scan operation
    cost estimate_scan_cost(
        const table_statistics& table_stats,
        const std::vector<filter_expression>& filters = {}) const;

    /// Estimate cost of an index scan
    ///
    /// Computes the cost of using an index to access rows.
    /// Typically more efficient than full table scan when highly selective.
    ///
    /// @param table_stats Statistics for the table
    /// @param index_selectivity Selectivity of the index lookup (0.0 to 1.0)
    /// @return Estimated cost of the index scan
    cost estimate_index_scan_cost(
        const table_statistics& table_stats,
        double index_selectivity) const;

    /// Estimate cost of a join operation
    ///
    /// Computes the cost of joining two tables using a specific algorithm.
    ///
    /// @param left_stats Statistics for the left table
    /// @param right_stats Statistics for the right table
    /// @param algorithm Join algorithm to use
    /// @param left_cardinality Expected cardinality after filtering left table
    /// @param right_cardinality Expected cardinality after filtering right table
    /// @return Estimated cost of the join operation
    cost estimate_join_cost(
        const table_statistics& left_stats,
        const table_statistics& right_stats,
        join_algorithm algorithm,
        uint64_t left_cardinality,
        uint64_t right_cardinality) const;

    /// Estimate selectivity of a set of filters
    ///
    /// Computes the fraction of rows that will pass the filters.
    /// Assumes independence between filters (may overestimate selectivity).
    ///
    /// @param filters Filters to evaluate
    /// @param stats Table statistics for selectivity estimation
    /// @return Selectivity as a fraction (0.0 to 1.0)
    double estimate_selectivity(
        const std::vector<filter_expression>& filters,
        const table_statistics& stats) const;

    /// Estimate selectivity of a single filter
    ///
    /// @param filter The filter expression
    /// @param stats Table statistics
    /// @return Selectivity as a fraction (0.0 to 1.0)
    double estimate_filter_selectivity(
        const filter_expression& filter,
        const table_statistics& stats) const;

    /// Estimate result cardinality after applying filters
    ///
    /// @param table_stats Table statistics
    /// @param filters Filters to apply
    /// @return Estimated number of rows after filtering
    uint64_t estimate_result_cardinality(
        const table_statistics& table_stats,
        const std::vector<filter_expression>& filters) const {
        auto selectivity = estimate_selectivity(filters, table_stats);
        return static_cast<uint64_t>(table_stats.row_count * selectivity);
    }

private:
    /// Estimate range selectivity using histogram
    ///
    /// Uses histogram buckets to estimate the fraction of rows
    /// within a given range.
    ///
    /// @param histogram Column histogram
    /// @param lower Lower bound of range
    /// @param upper Upper bound of range
    /// @return Selectivity as a fraction (0.0 to 1.0)
    double estimate_range_selectivity(
        const std::vector<histogram_bucket>& histogram,
        const bytes& lower,
        const bytes& upper) const;

    /// Estimate cost of nested loop join
    cost estimate_nested_loop_join_cost(
        uint64_t left_rows,
        uint64_t right_rows) const;

    /// Estimate cost of hash join
    cost estimate_hash_join_cost(
        const table_statistics& left_stats,
        const table_statistics& right_stats,
        uint64_t left_rows,
        uint64_t right_rows) const;

    /// Estimate cost of merge join
    cost estimate_merge_join_cost(
        uint64_t left_rows,
        uint64_t right_rows) const;
};

} // namespace query
