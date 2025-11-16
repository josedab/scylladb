/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include <chrono>
#include <deque>
#include <cstdint>
#include "compaction_group_view.hh"
#include <seastar/core/future.hh>

namespace compaction {

using namespace seastar;

enum class workload_pattern {
    insufficient_data,
    stable,
    hourly_cyclic,
    daily_cyclic,
    weekly_cyclic,
    increasing_load,
    decreasing_load,
};

enum class workload_type {
    unknown,
    read_heavy,      // >80% reads
    write_heavy,     // >80% writes (mostly inserts)
    update_heavy,    // >80% writes (mostly updates)
    mixed,           // Balanced read/write
};

class workload_characterizer {
public:
    struct workload_snapshot {
        std::chrono::system_clock::time_point timestamp;

        // Operation counts
        uint64_t reads = 0;
        uint64_t writes = 0;
        uint64_t updates = 0;
        uint64_t deletes = 0;

        // I/O metrics
        uint64_t bytes_read = 0;
        uint64_t bytes_written = 0;

        // Latency metrics
        double read_latency_p99 = 0.0;
        double write_latency_p99 = 0.0;

        // Storage metrics
        uint64_t sstable_count = 0;
        uint64_t total_size = 0;
        double read_amplification = 0.0;

        // Derived metrics
        double read_ratio() const {
            if (reads + writes == 0) {
                return 0.0;
            }
            return static_cast<double>(reads) / (reads + writes);
        }

        double update_ratio() const {
            if (writes == 0) {
                return 0.0;
            }
            return static_cast<double>(updates) / writes;
        }
    };

private:
    // Rolling window of snapshots
    std::deque<workload_snapshot> _history;
    std::chrono::minutes _window_size{60};  // 1 hour

    // Helper methods for pattern detection
    double calculate_hourly_variance() const;
    double calculate_daily_variance() const;
    double calculate_trend() const;
    double estimate_read_amplification(const compaction_group_view& table_s) const;

public:
    workload_characterizer() = default;

    // Collect current workload snapshot
    future<workload_snapshot> collect_snapshot(const compaction_group_view& table_s);

    // Detect temporal patterns
    workload_pattern detect_pattern() const;

    // Classify current workload type
    workload_type classify_current_workload() const;

    // Get history for analysis
    const std::deque<workload_snapshot>& get_history() const {
        return _history;
    }
};

} // namespace compaction
