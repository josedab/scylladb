/*
 * Copyright (C) 2024-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include "compaction/time_window_compaction_strategy.hh"
#include <chrono>
#include <unordered_map>

namespace time_series {

// Enhanced Time-Window Compaction Strategy with time-series optimizations
class enhanced_time_window_compaction_strategy
    : public compaction::time_window_compaction_strategy {

    // Grace period for late arrivals
    std::chrono::seconds _late_arrival_grace_period{3600};  // 1 hour default

    // Active window tracking
    struct active_window {
        int64_t window_id;
        std::chrono::system_clock::time_point window_start;
        std::chrono::system_clock::time_point window_end;
        bool accepting_writes;  // False after grace period

        active_window(int64_t id,
                     std::chrono::system_clock::time_point start,
                     std::chrono::system_clock::time_point end)
            : window_id(id)
            , window_start(start)
            , window_end(end)
            , accepting_writes(true)
        {}
    };

    std::unordered_map<int64_t, active_window> _active_windows;

public:
    enhanced_time_window_compaction_strategy(
        const std::map<sstring, sstring>& options,
        std::chrono::seconds grace_period = std::chrono::seconds(3600))
        : time_window_compaction_strategy(options)
        , _late_arrival_grace_period(grace_period)
    {}

    // Override to add grace period handling
    virtual future<compaction::compaction_descriptor> get_sstables_for_compaction(
        compaction::compaction_group_view& table_s,
        compaction::strategy_control& control) override;

    // Parallel window compaction support
    future<std::vector<compaction::compaction_descriptor>> get_parallel_compactions(
        compaction::compaction_group_view& table_s);

    // Set late arrival grace period
    void set_late_arrival_grace_period(std::chrono::seconds period) {
        _late_arrival_grace_period = period;
    }

    std::chrono::seconds get_late_arrival_grace_period() const {
        return _late_arrival_grace_period;
    }

private:
    // Calculate window age
    std::chrono::seconds get_window_age(int64_t window_id) const;

    // Calculate window ID from timestamp
    int64_t calculate_window_id(const sstables::shared_sstable& sst) const;

    // Check if window is past grace period
    bool is_window_closed(int64_t window_id) const;

    // Update active window tracking
    void update_active_windows();
};

} // namespace time_series
