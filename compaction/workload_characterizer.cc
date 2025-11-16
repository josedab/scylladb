/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#include "workload_characterizer.hh"
#include <cmath>
#include <algorithm>
#include <seastar/core/coroutine.hh>

namespace compaction {

future<workload_characterizer::workload_snapshot> workload_characterizer::collect_snapshot(
    const compaction_group_view& table_s) {

    workload_snapshot snapshot;
    snapshot.timestamp = std::chrono::system_clock::now();

    // Collect SSTable metrics
    snapshot.sstable_count = table_s.sstables_count();
    snapshot.total_size = table_s.total_size();

    // Estimate read amplification based on SSTable count
    snapshot.read_amplification = estimate_read_amplification(table_s);

    // For now, we use simplified metrics
    // In a real implementation, these would come from table statistics
    snapshot.reads = 0;
    snapshot.writes = 0;
    snapshot.updates = 0;
    snapshot.deletes = 0;
    snapshot.bytes_read = 0;
    snapshot.bytes_written = 0;
    snapshot.read_latency_p99 = 0.0;
    snapshot.write_latency_p99 = 0.0;

    // Update history
    _history.push_back(snapshot);

    // Trim old snapshots
    auto cutoff = snapshot.timestamp - _window_size;
    while (!_history.empty() && _history.front().timestamp < cutoff) {
        _history.pop_front();
    }

    co_return snapshot;
}

double workload_characterizer::estimate_read_amplification(const compaction_group_view& table_s) const {
    // Simple estimation: read amplification ≈ number of SSTables that need to be checked
    // With bloom filters, this is reduced by the false positive rate
    auto sstable_count = table_s.sstables_count();
    double bloom_filter_fp_rate = 0.01;  // 1% false positive rate

    if (sstable_count == 0) {
        return 1.0;
    }

    // Expected number of SSTables to read = 1 (correct one) + (N-1) * FP_rate
    return 1.0 + (sstable_count - 1) * bloom_filter_fp_rate;
}

workload_pattern workload_characterizer::detect_pattern() const {
    if (_history.size() < 10) {
        return workload_pattern::insufficient_data;
    }

    // Analyze hourly pattern
    auto hourly_variance = calculate_hourly_variance();
    if (hourly_variance > 0.5) {
        return workload_pattern::hourly_cyclic;
    }

    // Analyze daily pattern
    auto daily_variance = calculate_daily_variance();
    if (daily_variance > 0.5) {
        return workload_pattern::daily_cyclic;
    }

    // Check for monotonic trends
    auto trend = calculate_trend();
    if (std::abs(trend) > 0.1) {
        return trend > 0
            ? workload_pattern::increasing_load
            : workload_pattern::decreasing_load;
    }

    return workload_pattern::stable;
}

workload_type workload_characterizer::classify_current_workload() const {
    if (_history.empty()) {
        return workload_type::unknown;
    }

    auto& latest = _history.back();
    auto read_ratio = latest.read_ratio();
    auto update_ratio = latest.update_ratio();

    if (read_ratio > 0.8) {
        return workload_type::read_heavy;
    } else if (read_ratio < 0.2) {
        if (update_ratio > 0.5) {
            return workload_type::update_heavy;
        } else {
            return workload_type::write_heavy;
        }
    } else {
        return workload_type::mixed;
    }
}

double workload_characterizer::calculate_hourly_variance() const {
    if (_history.size() < 2) {
        return 0.0;
    }

    // Calculate variance in read ratios across hours
    std::vector<double> read_ratios;
    for (const auto& snapshot : _history) {
        read_ratios.push_back(snapshot.read_ratio());
    }

    double mean = std::accumulate(read_ratios.begin(), read_ratios.end(), 0.0) / read_ratios.size();
    double variance = 0.0;

    for (auto ratio : read_ratios) {
        variance += (ratio - mean) * (ratio - mean);
    }

    return variance / read_ratios.size();
}

double workload_characterizer::calculate_daily_variance() const {
    // Simplified: same as hourly variance for now
    // In a real implementation, this would group by day
    return calculate_hourly_variance();
}

double workload_characterizer::calculate_trend() const {
    if (_history.size() < 2) {
        return 0.0;
    }

    // Simple linear regression to detect trend
    double sum_x = 0.0, sum_y = 0.0, sum_xy = 0.0, sum_x2 = 0.0;
    size_t n = _history.size();

    for (size_t i = 0; i < n; i++) {
        double x = static_cast<double>(i);
        double y = _history[i].read_ratio();

        sum_x += x;
        sum_y += y;
        sum_xy += x * y;
        sum_x2 += x * x;
    }

    // Slope of linear regression
    double slope = (n * sum_xy - sum_x * sum_y) / (n * sum_x2 - sum_x * sum_x);
    return slope;
}

} // namespace compaction
