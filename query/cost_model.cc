/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#include "query/cost_model.hh"
#include <algorithm>
#include <cmath>

namespace query {

cost cost_model::estimate_scan_cost(
    const table_statistics& table_stats,
    const std::vector<filter_expression>& filters) const {

    cost c;

    // Calculate selectivity of filters
    auto selectivity = estimate_selectivity(filters, table_stats);
    auto rows_to_scan = static_cast<uint64_t>(table_stats.row_count * selectivity);

    // I/O cost: pages to read
    // Assume we need to read the entire table and filter in memory
    // (More sophisticated models could account for index usage)
    auto bytes_to_read = table_stats.total_size_bytes;
    c.io_cost = static_cast<double>(bytes_to_read) / PAGE_SIZE;

    // CPU cost: rows to process
    // Cost for reading rows + cost for evaluating filters
    c.cpu_cost = table_stats.row_count * CPU_COST_PER_ROW;
    c.cpu_cost += table_stats.row_count * filters.size() * CPU_COST_PER_COMPARISON;

    // Memory cost: buffering for the result set
    auto result_size_bytes = (table_stats.total_size_bytes /
                             std::max(table_stats.row_count, 1UL)) * rows_to_scan;
    c.memory_cost = std::min(result_size_bytes, MAX_BUFFER_SIZE);

    return c;
}

cost cost_model::estimate_index_scan_cost(
    const table_statistics& table_stats,
    double index_selectivity) const {

    cost c;

    // Clamp selectivity
    index_selectivity = std::clamp(index_selectivity, MIN_SELECTIVITY, MAX_SELECTIVITY);

    auto rows_to_fetch = static_cast<uint64_t>(table_stats.row_count * index_selectivity);

    // I/O cost: index lookup + fetch matching rows
    // Assume index lookup is logarithmic in table size
    auto index_lookup_cost = std::log2(std::max(table_stats.row_count, 1UL));
    auto row_fetch_cost = rows_to_fetch; // One I/O per row (worst case for random access)
    c.io_cost = index_lookup_cost + row_fetch_cost;

    // CPU cost: index traversal + row processing
    c.cpu_cost = index_lookup_cost * CPU_COST_PER_COMPARISON;
    c.cpu_cost += rows_to_fetch * CPU_COST_PER_ROW;

    // Memory cost: buffer for result
    auto avg_row_size = table_stats.total_size_bytes / std::max(table_stats.row_count, 1UL);
    c.memory_cost = std::min(rows_to_fetch * avg_row_size, MAX_BUFFER_SIZE);

    return c;
}

cost cost_model::estimate_join_cost(
    const table_statistics& left_stats,
    const table_statistics& right_stats,
    join_algorithm algorithm,
    uint64_t left_cardinality,
    uint64_t right_cardinality) const {

    switch (algorithm) {
    case join_algorithm::nested_loop:
        return estimate_nested_loop_join_cost(left_cardinality, right_cardinality);
    case join_algorithm::hash_join:
        return estimate_hash_join_cost(left_stats, right_stats,
                                      left_cardinality, right_cardinality);
    case join_algorithm::merge_join:
        return estimate_merge_join_cost(left_cardinality, right_cardinality);
    case join_algorithm::index_join:
        // Similar to nested loop but with index lookup for inner table
        return estimate_nested_loop_join_cost(left_cardinality, right_cardinality) * 0.5;
    default:
        return estimate_nested_loop_join_cost(left_cardinality, right_cardinality);
    }
}

double cost_model::estimate_selectivity(
    const std::vector<filter_expression>& filters,
    const table_statistics& stats) const {

    if (filters.empty()) {
        return MAX_SELECTIVITY;
    }

    double selectivity = MAX_SELECTIVITY;

    // Multiply selectivities (assumes independence)
    for (const auto& filter : filters) {
        selectivity *= estimate_filter_selectivity(filter, stats);
    }

    // Ensure selectivity is within bounds
    return std::clamp(selectivity, MIN_SELECTIVITY, MAX_SELECTIVITY);
}

double cost_model::estimate_filter_selectivity(
    const filter_expression& filter,
    const table_statistics& stats) const {

    auto it = stats.columns.find(filter.column_name);
    if (it == stats.columns.end()) {
        // No statistics available, use conservative estimate
        return 0.5;
    }

    const auto& col_stats = it->second;

    switch (filter.op) {
    case filter_op::eq:
        // Equality: 1 / distinct_count
        if (col_stats.distinct_count > 0) {
            return 1.0 / col_stats.distinct_count;
        }
        return 0.1; // Default if no cardinality info

    case filter_op::ne:
        // Not equal: 1 - (1 / distinct_count)
        if (col_stats.distinct_count > 0) {
            return 1.0 - (1.0 / col_stats.distinct_count);
        }
        return 0.9;

    case filter_op::lt:
    case filter_op::le:
    case filter_op::gt:
    case filter_op::ge:
        // Range query: use histogram if available, else assume 30%
        if (!col_stats.histogram.empty()) {
            return estimate_range_selectivity(col_stats.histogram,
                                             filter.lower_bound,
                                             filter.upper_bound);
        }
        return 0.3;

    case filter_op::range:
        // Range query: use histogram if available
        if (!col_stats.histogram.empty()) {
            return estimate_range_selectivity(col_stats.histogram,
                                             filter.lower_bound,
                                             filter.upper_bound);
        }
        return 0.25; // Conservative estimate for range

    case filter_op::in:
        // IN clause: (number of values) / distinct_count
        if (col_stats.distinct_count > 0 && !filter.values.empty()) {
            return std::min(static_cast<double>(filter.values.size()) /
                          col_stats.distinct_count, 1.0);
        }
        return 0.3;

    case filter_op::like:
        // LIKE is hard to estimate without pattern analysis
        // Conservative estimate
        return 0.3;

    case filter_op::is_null:
        // Use null ratio if available
        return col_stats.null_ratio;

    case filter_op::is_not_null:
        // Inverse of null ratio
        return 1.0 - col_stats.null_ratio;

    default:
        // Unknown operator, conservative estimate
        return 0.5;
    }
}

double cost_model::estimate_range_selectivity(
    const std::vector<histogram_bucket>& histogram,
    const bytes& lower,
    const bytes& upper) const {

    if (histogram.empty()) {
        return 0.3; // Default estimate
    }

    // For simplicity, use the cumulative frequency of buckets
    // In a real implementation, we would interpolate within buckets
    double lower_freq = 0.0;
    double upper_freq = 1.0;

    for (const auto& bucket : histogram) {
        if (lower >= bucket.lower_bound && lower <= bucket.upper_bound) {
            lower_freq = bucket.cumulative_frequency;
        }
        if (upper >= bucket.lower_bound && upper <= bucket.upper_bound) {
            upper_freq = bucket.cumulative_frequency;
            break;
        }
    }

    return std::clamp(upper_freq - lower_freq, MIN_SELECTIVITY, MAX_SELECTIVITY);
}

cost cost_model::estimate_nested_loop_join_cost(
    uint64_t left_rows,
    uint64_t right_rows) const {

    cost c;

    // Nested loop: for each left row, scan all right rows
    // I/O cost: read left once, read right once per left row
    c.io_cost = left_rows + (left_rows * right_rows) / PAGE_SIZE;

    // CPU cost: comparison for each pair
    c.cpu_cost = left_rows * right_rows * CPU_COST_PER_COMPARISON;

    // Memory cost: minimal (streaming)
    c.memory_cost = 1024 * 1024; // 1 MB buffer

    return c;
}

cost cost_model::estimate_hash_join_cost(
    const table_statistics& left_stats,
    const table_statistics& right_stats,
    uint64_t left_rows,
    uint64_t right_rows) const {

    cost c;

    // Hash join: build hash table on smaller relation, probe with larger
    auto build_rows = std::min(left_rows, right_rows);
    auto probe_rows = std::max(left_rows, right_rows);

    // I/O cost: read both tables once
    c.io_cost = (left_stats.total_size_bytes + right_stats.total_size_bytes) / PAGE_SIZE;

    // CPU cost: build hash table + probe
    c.cpu_cost = build_rows * HASH_BUILD_COST_PER_ROW;
    c.cpu_cost += probe_rows * HASH_PROBE_COST_PER_ROW;

    // Memory cost: hash table for build relation
    auto avg_row_size = left_rows > 0 ? left_stats.total_size_bytes / left_rows : 0;
    c.memory_cost = build_rows * avg_row_size;

    return c;
}

cost cost_model::estimate_merge_join_cost(
    uint64_t left_rows,
    uint64_t right_rows) const {

    cost c;

    // Merge join: sort both relations, then merge
    // I/O cost: read both tables
    c.io_cost = (left_rows + right_rows) / PAGE_SIZE;

    // CPU cost: sort both + merge
    auto sort_cost_left = left_rows * std::log2(std::max(left_rows, 1UL)) *
                         CPU_COST_PER_COMPARISON * SORT_COST_FACTOR;
    auto sort_cost_right = right_rows * std::log2(std::max(right_rows, 1UL)) *
                          CPU_COST_PER_COMPARISON * SORT_COST_FACTOR;
    auto merge_cost = (left_rows + right_rows) * CPU_COST_PER_COMPARISON;

    c.cpu_cost = sort_cost_left + sort_cost_right + merge_cost;

    // Memory cost: buffers for both relations during sort
    c.memory_cost = (left_rows + right_rows) * 100; // Rough estimate

    return c;
}

} // namespace query
