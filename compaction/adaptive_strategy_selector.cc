/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#include "adaptive_strategy_selector.hh"
#include "compaction_strategy.hh"
#include <cmath>
#include <algorithm>

namespace compaction {

compaction_strategy_type adaptive_strategy_selector::select_strategy(
    const compaction_group_view& table_s) const {

    auto workload_type = _workload.classify_current_workload();
    auto pattern = _workload.detect_pattern();

    // Calculate cost for each strategy
    auto stcs_cost = calculate_strategy_cost(
        table_s, compaction_strategy_type::size_tiered, workload_type);

    auto lcs_cost = calculate_strategy_cost(
        table_s, compaction_strategy_type::leveled, workload_type);

    auto twcs_cost = calculate_strategy_cost(
        table_s, compaction_strategy_type::time_window, workload_type);

    // Find minimum cost strategy
    double min_cost = std::min({stcs_cost.total_cost(), lcs_cost.total_cost(), twcs_cost.total_cost()});

    if (min_cost == lcs_cost.total_cost()) {
        return compaction_strategy_type::leveled;
    } else if (min_cost == twcs_cost.total_cost()) {
        return compaction_strategy_type::time_window;
    } else {
        return compaction_strategy_type::size_tiered;
    }
}

adaptive_strategy_selector::strategy_cost adaptive_strategy_selector::calculate_strategy_cost(
    const compaction_group_view& table_s,
    compaction_strategy_type type,
    workload_type workload) const {

    strategy_cost cost;

    switch (type) {
    case compaction_strategy_type::size_tiered:
        cost.io_cost = estimate_stcs_io(table_s, workload);
        cost.space_cost = 2.0;  // 2x space amplification
        cost.latency_cost = workload == workload_type::read_heavy
            ? 10.0  // High read latency with many SSTables
            : 1.0;   // Low write latency
        break;

    case compaction_strategy_type::leveled:
        cost.io_cost = estimate_lcs_io(table_s, workload);
        cost.space_cost = 0.1;  // 1.1x space amplification
        cost.latency_cost = workload == workload_type::write_heavy
            ? 10.0  // High write latency due to write amplification
            : 1.0;   // Low read latency
        break;

    case compaction_strategy_type::time_window:
        cost.io_cost = estimate_twcs_io(table_s, workload);
        cost.space_cost = 1.5;  // 1.5x space amplification
        cost.latency_cost = has_ttl(table_s) ? 1.0 : 10.0;
        break;

    default:
        cost.io_cost = 1.0;
        cost.space_cost = 1.0;
        cost.latency_cost = 1.0;
        break;
    }

    // Cost to switch from current strategy - simplified for now
    cost.transition_cost = 0.0;

    return cost;
}

adaptive_strategy_selector::strategy_cost adaptive_strategy_selector::calculate_adaptive_strategy_cost(
    const compaction_group_view& table_s,
    workload_type workload,
    workload_pattern pattern) const {

    // Adaptive strategy aims to get best of all worlds
    // But has overhead from switching
    strategy_cost cost;
    cost.io_cost = 5.0;      // Average of strategies
    cost.space_cost = 1.2;   // Average space usage
    cost.latency_cost = 3.0; // Average latency
    cost.transition_cost = 2.0;  // Cost of being adaptive

    return cost;
}

double adaptive_strategy_selector::estimate_stcs_io(
    const compaction_group_view& table_s,
    workload_type workload) const {

    // STCS I/O model: Write amp = log₂(N) where N = SSTable count
    auto sstable_count = table_s.sstables_count();
    double write_amp = std::log2(std::max(sstable_count, size_t(1)));

    // Read amp = SSTable count × bloom filter FP rate
    double read_amp = sstable_count * 0.01;  // 1% FP rate

    auto& history = _workload.get_history();
    if (history.empty()) {
        return write_amp + read_amp;
    }

    auto& snapshot = history.back();
    double read_weight = snapshot.read_ratio();
    double write_weight = 1.0 - read_weight;

    return (read_amp * read_weight) + (write_amp * write_weight);
}

double adaptive_strategy_selector::estimate_lcs_io(
    const compaction_group_view& table_s,
    workload_type workload) const {

    // LCS I/O model: High write amp (10-50x), low read amp
    double write_amp = 30.0;  // Average write amplification for LCS
    double read_amp = 1.0;    // Typically only need to read one SSTable per level

    auto& history = _workload.get_history();
    if (history.empty()) {
        return write_amp + read_amp;
    }

    auto& snapshot = history.back();
    double read_weight = snapshot.read_ratio();
    double write_weight = 1.0 - read_weight;

    return (read_amp * read_weight) + (write_amp * write_weight);
}

double adaptive_strategy_selector::estimate_twcs_io(
    const compaction_group_view& table_s,
    workload_type workload) const {

    // TWCS I/O model: Similar to STCS but optimized for time-series
    auto sstable_count = table_s.sstables_count();
    double write_amp = std::log2(std::max(sstable_count, size_t(1))) * 0.8;  // Slightly better than STCS
    double read_amp = sstable_count * 0.01;

    auto& history = _workload.get_history();
    if (history.empty()) {
        return write_amp + read_amp;
    }

    auto& snapshot = history.back();
    double read_weight = snapshot.read_ratio();
    double write_weight = 1.0 - read_weight;

    return (read_amp * read_weight) + (write_amp * write_weight);
}

bool adaptive_strategy_selector::has_ttl(const compaction_group_view& table_s) const {
    // Check if table has TTL configured
    // Simplified: always return false for now
    // In real implementation, would check table schema
    return false;
}

} // namespace compaction
