/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include "compaction_strategy_impl.hh"
#include "workload_characterizer.hh"
#include "adaptive_strategy_selector.hh"
#include "workload_predictor.hh"
#include <unordered_map>
#include <vector>
#include <chrono>
#include <memory>

namespace sstables {
class shared_sstable;
}

namespace compaction {

class adaptive_compaction_strategy_options {
public:
    // Learning parameters
    bool learning_enabled = true;
    std::chrono::hours training_interval_hours{24};
    std::chrono::hours history_window_hours{168};  // 7 days

    // Strategy switching constraints
    std::chrono::hours min_stability_hours{6};
    double cost_improvement_threshold = 0.2;  // 20% improvement needed

    // Allowed strategies (can restrict subset)
    std::vector<compaction_strategy_type> allowed_strategies = {
        compaction_strategy_type::size_tiered,
        compaction_strategy_type::leveled,
        compaction_strategy_type::time_window
    };

    // Fallback if ML fails
    compaction_strategy_type fallback_strategy = compaction_strategy_type::size_tiered;

public:
    adaptive_compaction_strategy_options() = default;
    explicit adaptive_compaction_strategy_options(const std::map<sstring, sstring>& options);

    static void validate(const std::map<sstring, sstring>& options, std::map<sstring, sstring>& unchecked_options);
};

class adaptive_backlog_tracker;

class adaptive_compaction_strategy : public compaction_strategy_impl {
public:
    // Historical performance tracking
    struct strategy_performance {
        compaction_strategy_type type;
        std::chrono::system_clock::time_point applied_at;
        double observed_io_cost = 0.0;
        double observed_latency_impact = 0.0;
    };

private:
    adaptive_compaction_strategy_options _options;
    workload_characterizer _workload;
    adaptive_strategy_selector _selector;
    ml::workload_predictor _predictor;

    // Current active sub-strategy per compaction group
    std::unordered_map<size_t, std::unique_ptr<compaction_strategy_impl>> _active_strategies;
    std::unordered_map<size_t, compaction_strategy_type> _current_strategy_types;

    // Historical performance tracking
    std::vector<strategy_performance> _performance_history;

    // Last strategy switch time per group
    std::unordered_map<size_t, std::chrono::system_clock::time_point> _last_switch_time;

    // Helper methods
    compaction_strategy_impl& get_or_create_strategy(
        size_t group_id,
        compaction_strategy_type type);

    bool should_switch_strategy(
        const compaction_group_view& table_s,
        compaction_strategy_type new_type);

    future<> perform_strategy_migration(
        const compaction_group_view& table_s,
        size_t group_id,
        compaction_strategy_type new_type);

    double estimate_current_cost(const compaction_group_view& table_s) const;
    double estimate_new_strategy_cost(
        const compaction_group_view& table_s,
        compaction_strategy_type new_type) const;
    double estimate_migration_cost(const compaction_group_view& table_s) const;

    void record_compaction_performance(
        const compaction_group_view& table_s,
        const compaction_descriptor& descriptor);

    sstring current_strategy_name(size_t group_id) const;

public:
    adaptive_compaction_strategy() = default;
    explicit adaptive_compaction_strategy(const std::map<sstring, sstring>& options);

    static void validate_options(const std::map<sstring, sstring>& options, std::map<sstring, sstring>& unchecked_options);

    virtual future<compaction_descriptor> get_sstables_for_compaction(
        compaction_group_view& table_s,
        strategy_control& control) override;

    virtual compaction_descriptor get_major_compaction_job(
        compaction_group_view& table_s,
        std::vector<sstables::shared_sstable> candidates) override;

    virtual std::vector<compaction_descriptor> get_cleanup_compaction_jobs(
        compaction_group_view& table_s,
        std::vector<sstables::shared_sstable> candidates) const override;

    virtual void notify_completion(
        compaction_group_view& table_s,
        const std::vector<sstables::shared_sstable>& removed,
        const std::vector<sstables::shared_sstable>& added) override;

    virtual compaction_strategy_type type() const override {
        return compaction_strategy_type::adaptive;
    }

    virtual future<int64_t> estimated_pending_compactions(compaction_group_view& table_s) const override;

    virtual std::unique_ptr<compaction_backlog_tracker::impl> make_backlog_tracker() const override;

    // Get current active strategy type for a group
    compaction_strategy_type get_current_strategy_type(size_t group_id) const;

    friend class ::compaction::adaptive_backlog_tracker;
};

} // namespace compaction
