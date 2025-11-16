/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include "columnar_storage.hh"
#include "columnar_reader.hh"
#include "vectorized_executor.hh"
#include "sstables.hh"
#include <memory>
#include <optional>
#include <seastar/core/future.hh>

namespace sstables {

/**
 * Query pattern classification
 */
enum class query_pattern {
    OLTP,      // Point queries, small range scans, updates
    OLAP,      // Large scans, aggregations, analytics
    MIXED,     // Hybrid workload
    UNKNOWN,   // Cannot determine
};

/**
 * Query characteristics for routing decision
 */
struct query_characteristics {
    // Selection
    bool is_full_table_scan{false};
    size_t num_rows_estimate{0};
    size_t num_partitions_estimate{0};

    // Projection
    bool select_all_columns{true};
    size_t num_columns_selected{0};
    size_t total_columns{0};

    // Predicates
    bool has_aggregation{false};
    bool has_group_by{false};
    bool has_order_by{false};
    size_t num_filters{0};

    // Access pattern
    bool is_point_query{false};       // Single partition, single clustering key
    bool is_partition_scan{false};    // Single partition, range scan
    bool is_range_scan{false};        // Multiple partitions, range
    bool is_sequential_scan{false};   // Full table scan

    /**
     * Calculate selectivity (fraction of table accessed)
     * 0.0 = point query, 1.0 = full table scan
     */
    double calculate_selectivity() const {
        if (is_point_query) return 0.0;
        if (is_full_table_scan) return 1.0;

        // Estimate based on characteristics
        // This is a heuristic - can be improved with statistics
        if (num_rows_estimate > 0 && total_columns > 0) {
            return std::min(1.0, static_cast<double>(num_rows_estimate) / 1000000.0);
        }

        return 0.5;  // Default: medium selectivity
    }

    /**
     * Calculate column selectivity (fraction of columns accessed)
     */
    double calculate_column_selectivity() const {
        if (select_all_columns || total_columns == 0) {
            return 1.0;
        }
        return static_cast<double>(num_columns_selected) / total_columns;
    }
};

/**
 * Routing decision
 */
struct routing_decision {
    query_pattern pattern{query_pattern::UNKNOWN};
    bool use_columnar{false};
    bool use_vectorized{false};
    seastar::sstring reason;

    // Performance estimates
    double estimated_oltp_time_ms{0.0};
    double estimated_olap_time_ms{0.0};
};

/**
 * HTAP Query Router
 *
 * Decides whether to route a query to:
 * 1. Row-oriented OLTP engine (traditional ScyllaDB)
 * 2. Columnar OLAP engine (new columnar storage + vectorized execution)
 *
 * Decision based on:
 * - Query pattern (scan size, selectivity)
 * - Projection (column count)
 * - Predicates (filters, aggregations)
 * - SSTable format availability
 * - Performance hints
 */
class htap_query_router {
private:
    // Configuration thresholds
    struct routing_config {
        // Selectivity thresholds
        double olap_selectivity_threshold = 0.1;  // Use OLAP if scanning >10% of rows
        double olap_column_threshold = 0.3;       // Use OLAP if selecting <30% of columns

        // Row count thresholds
        size_t olap_min_rows = 10000;             // Min rows for OLAP to be beneficial

        // Feature flags
        bool enable_auto_routing = true;
        bool prefer_columnar_for_aggregations = true;
        bool prefer_columnar_for_analytics = true;

        // Performance hints
        double oltp_row_scan_time_us = 10.0;      // Microseconds per row (OLTP)
        double olap_row_scan_time_us = 0.1;       // Microseconds per row (OLAP, vectorized)
    };

    routing_config _config;
    schema_ptr _schema;

    /**
     * Classify query pattern
     */
    query_pattern classify_pattern(const query_characteristics& qc) const;

    /**
     * Estimate execution time for OLTP engine
     */
    double estimate_oltp_time(const query_characteristics& qc) const;

    /**
     * Estimate execution time for OLAP engine
     */
    double estimate_olap_time(const query_characteristics& qc) const;

    /**
     * Check if columnar format is available
     */
    bool has_columnar_format(const sstable& sst) const;

public:
    explicit htap_query_router(schema_ptr schema)
        : _schema(std::move(schema)) {}

    htap_query_router(schema_ptr schema, const routing_config& config)
        : _config(config)
        , _schema(std::move(schema)) {}

    /**
     * Make routing decision for a query
     */
    routing_decision route(
        const query_characteristics& qc,
        const std::vector<shared_sstable>& sstables) const;

    /**
     * Get routing configuration
     */
    const routing_config& config() const { return _config; }

    /**
     * Update routing configuration
     */
    void set_config(const routing_config& config) { _config = config; }
};

/**
 * Implementation
 */

inline query_pattern htap_query_router::classify_pattern(
    const query_characteristics& qc) const {

    // Point query: OLTP
    if (qc.is_point_query) {
        return query_pattern::OLTP;
    }

    // Aggregations: OLAP
    if (qc.has_aggregation) {
        return query_pattern::OLAP;
    }

    // Large scans with few columns: OLAP
    double selectivity = qc.calculate_selectivity();
    double col_selectivity = qc.calculate_column_selectivity();

    if (selectivity > _config.olap_selectivity_threshold &&
        col_selectivity < _config.olap_column_threshold) {
        return query_pattern::OLAP;
    }

    // Full table scan: OLAP
    if (qc.is_full_table_scan || qc.is_sequential_scan) {
        return query_pattern::OLAP;
    }

    // Small range scan: OLTP
    if (qc.is_partition_scan || qc.is_range_scan) {
        if (qc.num_rows_estimate < _config.olap_min_rows) {
            return query_pattern::OLTP;
        }
        return query_pattern::MIXED;
    }

    return query_pattern::UNKNOWN;
}

inline double htap_query_router::estimate_oltp_time(
    const query_characteristics& qc) const {

    // Simple cost model: time = rows * time_per_row
    double rows = static_cast<double>(qc.num_rows_estimate);
    if (rows == 0) {
        rows = 1000;  // Default estimate
    }

    // OLTP reads entire row, even if few columns needed
    double time_ms = (rows * _config.oltp_row_scan_time_us) / 1000.0;

    return time_ms;
}

inline double htap_query_router::estimate_olap_time(
    const query_characteristics& qc) const {

    // Simple cost model: time = rows * time_per_row * column_selectivity
    double rows = static_cast<double>(qc.num_rows_estimate);
    if (rows == 0) {
        rows = 1000;  // Default estimate
    }

    // OLAP only reads needed columns (vectorized)
    double col_factor = qc.calculate_column_selectivity();
    double time_ms = (rows * _config.olap_row_scan_time_us * col_factor) / 1000.0;

    return time_ms;
}

inline bool htap_query_router::has_columnar_format(const sstable& sst) const {
    return sst.get_version() == sstable_version_types::cn;
}

inline routing_decision htap_query_router::route(
    const query_characteristics& qc,
    const std::vector<shared_sstable>& sstables) const {

    routing_decision decision;

    // Check if columnar format is available
    bool has_columnar = false;
    for (const auto& sst : sstables) {
        if (has_columnar_format(*sst)) {
            has_columnar = true;
            break;
        }
    }

    // Classify query pattern
    decision.pattern = classify_pattern(qc);

    // Estimate execution times
    decision.estimated_oltp_time_ms = estimate_oltp_time(qc);
    decision.estimated_olap_time_ms = estimate_olap_time(qc);

    // Make routing decision
    if (!_config.enable_auto_routing) {
        decision.use_columnar = false;
        decision.use_vectorized = false;
        decision.reason = "Auto-routing disabled";
        return decision;
    }

    if (!has_columnar) {
        decision.use_columnar = false;
        decision.use_vectorized = false;
        decision.reason = "Columnar format not available";
        return decision;
    }

    // Route based on pattern
    switch (decision.pattern) {
    case query_pattern::OLTP:
        decision.use_columnar = false;
        decision.use_vectorized = false;
        decision.reason = "OLTP pattern detected (point query or small scan)";
        break;

    case query_pattern::OLAP:
        decision.use_columnar = true;
        decision.use_vectorized = true;
        decision.reason = "OLAP pattern detected (large scan, aggregation, or analytics)";
        break;

    case query_pattern::MIXED:
        // Use cost-based decision
        if (decision.estimated_olap_time_ms < decision.estimated_oltp_time_ms * 0.8) {
            decision.use_columnar = true;
            decision.use_vectorized = true;
            decision.reason = seastar::format(
                "Cost-based routing: OLAP ({:.2f}ms) < OLTP ({:.2f}ms)",
                decision.estimated_olap_time_ms,
                decision.estimated_oltp_time_ms);
        } else {
            decision.use_columnar = false;
            decision.use_vectorized = false;
            decision.reason = seastar::format(
                "Cost-based routing: OLTP ({:.2f}ms) <= OLAP ({:.2f}ms)",
                decision.estimated_oltp_time_ms,
                decision.estimated_olap_time_ms);
        }
        break;

    case query_pattern::UNKNOWN:
    default:
        // Default to OLTP for safety
        decision.use_columnar = false;
        decision.use_vectorized = false;
        decision.reason = "Unknown pattern, defaulting to OLTP";
        break;
    }

    return decision;
}

} // namespace sstables
