/*
 * Copyright (C) 2024-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#include "time_series/enhanced_twcs.hh"
#include "compaction/compaction.hh"
#include <seastar/core/coroutine.hh>

namespace time_series {

future<compaction::compaction_descriptor>
enhanced_time_window_compaction_strategy::get_sstables_for_compaction(
    compaction::compaction_group_view& table_s,
    compaction::strategy_control& control) {

    // This is a simplified implementation that demonstrates the concept
    // In a full implementation, this would:
    // 1. Get candidates from base class
    // 2. Group by time window
    // 3. Prioritize windows past grace period
    // 4. Handle active windows with many SSTables

    // For now, delegate to base implementation
    co_return co_await time_window_compaction_strategy::get_sstables_for_compaction(table_s, control);
}

future<std::vector<compaction::compaction_descriptor>>
enhanced_time_window_compaction_strategy::get_parallel_compactions(
    compaction::compaction_group_view& table_s) {

    std::vector<compaction::compaction_descriptor> jobs;

    // This is a simplified implementation
    // In a full implementation, this would:
    // 1. Group SSTables by time window
    // 2. Create independent compaction jobs per window
    // 3. Return jobs that can run in parallel

    co_return jobs;
}

std::chrono::seconds
enhanced_time_window_compaction_strategy::get_window_age(int64_t window_id) const {
    auto now = std::chrono::system_clock::now();
    auto window_duration = _options.get_sstable_window_size();

    auto window_start_ts = window_id * window_duration.count();
    auto window_start = std::chrono::system_clock::time_point(
        std::chrono::seconds(window_start_ts));

    return std::chrono::duration_cast<std::chrono::seconds>(now - window_start);
}

int64_t enhanced_time_window_compaction_strategy::calculate_window_id(
    const sstables::shared_sstable& sst) const {

    auto window_duration = _options.get_sstable_window_size();
    auto max_ts = sst->get_stats_metadata().max_timestamp;

    // Convert timestamp to window ID
    return max_ts / window_duration.count();
}

bool enhanced_time_window_compaction_strategy::is_window_closed(int64_t window_id) const {
    auto age = get_window_age(window_id);
    return age > _late_arrival_grace_period;
}

void enhanced_time_window_compaction_strategy::update_active_windows() {
    auto now = std::chrono::system_clock::now();

    // Update accepting_writes status for all active windows
    for (auto& [window_id, window] : _active_windows) {
        if (window.accepting_writes) {
            auto age = std::chrono::duration_cast<std::chrono::seconds>(
                now - window.window_end);

            if (age > _late_arrival_grace_period) {
                window.accepting_writes = false;
            }
        }
    }
}

} // namespace time_series
