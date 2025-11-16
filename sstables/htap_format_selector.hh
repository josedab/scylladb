/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include "sstables.hh"
#include "version.hh"
#include <seastar/core/sstring.hh>
#include <chrono>

namespace sstables {

/**
 * Access pattern statistics for a table
 */
struct access_pattern_stats {
    // Read patterns
    uint64_t point_queries{0};
    uint64_t range_queries{0};
    uint64_t full_scans{0};
    uint64_t aggregation_queries{0};

    // Write patterns
    uint64_t inserts{0};
    uint64_t updates{0};
    uint64_t deletes{0};

    // Column access
    std::map<uint32_t, uint64_t> column_access_counts;  // column_id -> access count
    uint64_t total_column_accesses{0};

    // Time-based
    std::chrono::system_clock::time_point last_write;
    std::chrono::system_clock::time_point last_read;

    // Data characteristics
    uint64_t estimated_rows{0};
    uint64_t estimated_size_bytes{0};

    /**
     * Calculate OLTP vs OLAP ratio
     * Returns value in range [0.0, 1.0]:
     * - 0.0 = Pure OLTP
     * - 1.0 = Pure OLAP
     * - 0.5 = Mixed workload
     */
    double calculate_olap_ratio() const {
        uint64_t oltp_ops = point_queries + inserts + updates + deletes;
        uint64_t olap_ops = range_queries + full_scans + aggregation_queries;

        if (oltp_ops == 0 && olap_ops == 0) {
            return 0.0;  // No data, assume OLTP
        }

        return static_cast<double>(olap_ops) / (oltp_ops + olap_ops);
    }

    /**
     * Calculate average column selectivity
     * Returns fraction of columns typically accessed
     */
    double calculate_avg_column_selectivity(size_t total_columns) const {
        if (total_columns == 0 || total_column_accesses == 0) {
            return 1.0;  // Assume full columns
        }

        // Calculate average columns accessed per query
        size_t total_queries = point_queries + range_queries + full_scans + aggregation_queries;
        if (total_queries == 0) {
            return 1.0;
        }

        double avg_cols_accessed = static_cast<double>(total_column_accesses) / total_queries;
        return avg_cols_accessed / total_columns;
    }

    /**
     * Check if data is "cold" (not recently written)
     */
    bool is_cold_data(std::chrono::hours threshold = std::chrono::hours(24)) const {
        auto now = std::chrono::system_clock::now();
        auto time_since_write = now - last_write;
        return time_since_write > threshold;
    }

    /**
     * Check if table is write-heavy
     */
    bool is_write_heavy() const {
        uint64_t writes = inserts + updates + deletes;
        uint64_t reads = point_queries + range_queries + full_scans + aggregation_queries;

        if (reads == 0 && writes == 0) {
            return false;
        }

        return writes > reads;
    }
};

/**
 * Format selection strategy
 */
enum class format_strategy {
    ALWAYS_ROW,        // Always use row-oriented format
    ALWAYS_COLUMNAR,   // Always use columnar format
    HYBRID,            // Maintain both formats
    AUTO,              // Automatically select based on access patterns
};

/**
 * Format selection decision
 */
struct format_decision {
    sstable_version_types format{sstable_version_types::ms};  // Default: latest row format
    bool create_secondary_format{false};  // Create secondary format (for hybrid)
    seastar::sstring reason;

    // Confidence in decision (0.0 - 1.0)
    double confidence{0.0};
};

/**
 * HTAP Format Selector
 *
 * Automatically selects optimal SSTable format (row-oriented vs columnar)
 * based on observed access patterns.
 *
 * Decision factors:
 * 1. Query patterns (OLTP vs OLAP ratio)
 * 2. Column selectivity (which columns are accessed)
 * 3. Data characteristics (size, age, update frequency)
 * 4. Storage budget (space vs performance tradeoff)
 */
class htap_format_selector {
private:
    struct selector_config {
        format_strategy strategy = format_strategy::AUTO;

        // Thresholds for AUTO strategy
        double olap_ratio_threshold = 0.6;        // Use columnar if >60% OLAP
        double column_selectivity_threshold = 0.4; // Use columnar if <40% columns accessed
        uint64_t min_rows_for_columnar = 10000;   // Min rows to justify columnar
        uint64_t min_size_for_columnar_mb = 10;   // Min size (MB) to justify columnar

        // Hybrid mode settings
        bool enable_hybrid_mode = true;           // Maintain both formats
        double hybrid_storage_overhead_limit = 0.3; // Max 30% storage overhead

        // Cold data settings
        bool prefer_columnar_for_cold_data = true;
        std::chrono::hours cold_data_threshold = std::chrono::hours(24);

        // Compression benefit threshold
        double min_compression_benefit = 2.0;     // Min 2x compression for columnar
    };

    selector_config _config;
    schema_ptr _schema;

    /**
     * Analyze access patterns and decide format
     */
    format_decision analyze_and_decide(const access_pattern_stats& stats) const;

    /**
     * Check if columnar format is beneficial for this table
     */
    bool is_columnar_beneficial(const access_pattern_stats& stats) const;

    /**
     * Estimate storage overhead for hybrid mode
     */
    double estimate_hybrid_overhead(const access_pattern_stats& stats) const;

public:
    explicit htap_format_selector(schema_ptr schema)
        : _schema(std::move(schema)) {}

    htap_format_selector(schema_ptr schema, const selector_config& config)
        : _config(config)
        , _schema(std::move(schema)) {}

    /**
     * Select format for a new SSTable
     */
    format_decision select_format(const access_pattern_stats& stats) const;

    /**
     * Decide format for compaction output
     */
    format_decision select_compaction_format(
        const std::vector<shared_sstable>& input_sstables,
        const access_pattern_stats& stats) const;

    /**
     * Check if format conversion is recommended
     */
    bool should_convert_format(
        const sstable& sst,
        const access_pattern_stats& stats) const;

    /**
     * Get configuration
     */
    const selector_config& config() const { return _config; }

    /**
     * Update configuration
     */
    void set_config(const selector_config& config) { _config = config; }
};

/**
 * Implementation
 */

inline bool htap_format_selector::is_columnar_beneficial(
    const access_pattern_stats& stats) const {

    // Check minimum size threshold
    uint64_t size_mb = stats.estimated_size_bytes / (1024 * 1024);
    if (size_mb < _config.min_size_for_columnar_mb) {
        return false;
    }

    // Check minimum rows threshold
    if (stats.estimated_rows < _config.min_rows_for_columnar) {
        return false;
    }

    // Check OLAP ratio
    double olap_ratio = stats.calculate_olap_ratio();
    if (olap_ratio < _config.olap_ratio_threshold) {
        // Not enough OLAP queries
        // But check if it's cold data
        if (_config.prefer_columnar_for_cold_data &&
            stats.is_cold_data(_config.cold_data_threshold)) {
            return true;  // Cold data benefits from compression
        }
        return false;
    }

    // Check column selectivity
    size_t total_cols = _schema->all_columns_count();
    double col_selectivity = stats.calculate_avg_column_selectivity(total_cols);
    if (col_selectivity > _config.column_selectivity_threshold) {
        // Accessing too many columns, row format might be better
        return false;
    }

    return true;
}

inline double htap_format_selector::estimate_hybrid_overhead(
    const access_pattern_stats& stats) const {

    // Hybrid mode stores both formats
    // Overhead depends on compression ratios

    // Rough estimate:
    // - Row format: 1.0x (baseline)
    // - Columnar format: 0.25x (4x compression typical)
    // - Total: 1.25x
    // - Overhead: 0.25 (25%)

    // For now, use simple estimate
    return 0.25;  // 25% storage overhead for hybrid
}

inline format_decision htap_format_selector::analyze_and_decide(
    const access_pattern_stats& stats) const {

    format_decision decision;

    // Strategy-based decision
    switch (_config.strategy) {
    case format_strategy::ALWAYS_ROW:
        decision.format = sstable_version_types::ms;
        decision.create_secondary_format = false;
        decision.reason = "Strategy: ALWAYS_ROW";
        decision.confidence = 1.0;
        return decision;

    case format_strategy::ALWAYS_COLUMNAR:
        decision.format = sstable_version_types::cn;
        decision.create_secondary_format = false;
        decision.reason = "Strategy: ALWAYS_COLUMNAR";
        decision.confidence = 1.0;
        return decision;

    case format_strategy::HYBRID: {
        // Check if hybrid is within storage budget
        double overhead = estimate_hybrid_overhead(stats);
        if (overhead > _config.hybrid_storage_overhead_limit) {
            // Hybrid too expensive, fall back to AUTO
            return analyze_and_decide(stats);  // Recursive call with AUTO logic
        }

        decision.format = sstable_version_types::ms;  // Primary: row
        decision.create_secondary_format = true;      // Secondary: columnar
        decision.reason = "Strategy: HYBRID (both formats)";
        decision.confidence = 0.8;
        return decision;
    }

    case format_strategy::AUTO:
    default:
        // Analyze access patterns
        break;
    }

    // AUTO strategy: analyze patterns
    double olap_ratio = stats.calculate_olap_ratio();
    size_t total_cols = _schema->all_columns_count();
    double col_selectivity = stats.calculate_avg_column_selectivity(total_cols);

    // Collect evidence for format decision
    int columnar_score = 0;
    int row_score = 0;
    std::vector<seastar::sstring> reasons;

    // Factor 1: OLAP ratio
    if (olap_ratio >= _config.olap_ratio_threshold) {
        columnar_score += 3;
        reasons.push_back(seastar::format("High OLAP ratio ({:.1f}%)", olap_ratio * 100));
    } else if (olap_ratio < 0.3) {
        row_score += 3;
        reasons.push_back(seastar::format("High OLTP ratio ({:.1f}%)", (1.0 - olap_ratio) * 100));
    }

    // Factor 2: Column selectivity
    if (col_selectivity < _config.column_selectivity_threshold) {
        columnar_score += 2;
        reasons.push_back(seastar::format("Low column selectivity ({:.1f}%)", col_selectivity * 100));
    } else if (col_selectivity > 0.7) {
        row_score += 2;
        reasons.push_back(seastar::format("High column selectivity ({:.1f}%)", col_selectivity * 100));
    }

    // Factor 3: Data size
    if (is_columnar_beneficial(stats)) {
        columnar_score += 1;
        reasons.push_back("Size/rows meet columnar threshold");
    } else {
        row_score += 1;
        reasons.push_back("Too small for columnar");
    }

    // Factor 4: Cold data
    if (stats.is_cold_data(_config.cold_data_threshold)) {
        columnar_score += 1;
        reasons.push_back("Cold data (benefits from compression)");
    }

    // Factor 5: Write-heavy workload
    if (stats.is_write_heavy()) {
        row_score += 2;
        reasons.push_back("Write-heavy workload");
    }

    // Make decision based on scores
    if (columnar_score > row_score) {
        decision.format = sstable_version_types::cn;
        decision.create_secondary_format = false;
        decision.confidence = static_cast<double>(columnar_score) / (columnar_score + row_score);
        decision.reason = seastar::format("AUTO: Columnar selected (score {}/{}): {}",
            columnar_score, row_score, fmt::join(reasons, ", "));
    } else {
        decision.format = sstable_version_types::ms;
        decision.create_secondary_format = false;
        decision.confidence = static_cast<double>(row_score) / (columnar_score + row_score);
        decision.reason = seastar::format("AUTO: Row-oriented selected (score {}/{}): {}",
            row_score, columnar_score, fmt::join(reasons, ", "));
    }

    return decision;
}

inline format_decision htap_format_selector::select_format(
    const access_pattern_stats& stats) const {

    return analyze_and_decide(stats);
}

inline format_decision htap_format_selector::select_compaction_format(
    const std::vector<shared_sstable>& input_sstables,
    const access_pattern_stats& stats) const {

    // Check input formats
    bool has_row = false;
    bool has_columnar = false;

    for (const auto& sst : input_sstables) {
        if (sst->get_version() == sstable_version_types::cn) {
            has_columnar = true;
        } else {
            has_row = true;
        }
    }

    // If compacting mixed formats, use access patterns to decide output
    if (has_row && has_columnar) {
        format_decision decision = analyze_and_decide(stats);
        decision.reason = "Compaction of mixed formats: " + decision.reason;
        return decision;
    }

    // If all same format, consider conversion based on access patterns
    auto decision = analyze_and_decide(stats);

    // Check if conversion is beneficial
    if (has_columnar && decision.format != sstable_version_types::cn) {
        decision.reason = "Compaction: Converting columnar to row: " + decision.reason;
    } else if (has_row && decision.format == sstable_version_types::cn) {
        decision.reason = "Compaction: Converting row to columnar: " + decision.reason;
    } else {
        decision.reason = "Compaction: Maintaining format: " + decision.reason;
    }

    return decision;
}

inline bool htap_format_selector::should_convert_format(
    const sstable& sst,
    const access_pattern_stats& stats) const {

    auto current_format = sst.get_version();
    auto recommended = select_format(stats);

    // Only convert if confidence is high and different format recommended
    return (recommended.format != current_format) &&
           (recommended.confidence > 0.7);
}

} // namespace sstables
