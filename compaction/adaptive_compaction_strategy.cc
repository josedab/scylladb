/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#include "adaptive_compaction_strategy.hh"
#include "size_tiered_compaction_strategy.hh"
#include "leveled_compaction_strategy.hh"
#include "time_window_compaction_strategy.hh"
#include "compaction_backlog_manager.hh"
#include "cql3/statements/property_definitions.hh"
#include <seastar/core/coroutine.hh>
#include <algorithm>
#include <cmath>

namespace compaction {

extern logging::logger compaction_strategy_logger;

// Adaptive backlog tracker implementation
class adaptive_backlog_tracker : public compaction_backlog_tracker::impl {
    const adaptive_compaction_strategy& _strategy;
    size_t _group_id;

public:
    adaptive_backlog_tracker(const adaptive_compaction_strategy& strategy, size_t group_id)
        : _strategy(strategy), _group_id(group_id) {}

    virtual double backlog(const compaction_backlog_tracker::ongoing_writes& ow,
                          const compaction_backlog_tracker::ongoing_compactions& oc) const override {
        // Delegate to the active strategy's backlog tracker
        auto current_type = _strategy.get_current_strategy_type(_group_id);

        // Simple estimation based on strategy type
        switch (current_type) {
        case compaction_strategy_type::size_tiered:
            return ow.written_bytes * 2.0;  // STCS has 2x space amplification
        case compaction_strategy_type::leveled:
            return ow.written_bytes * 0.1;  // LCS has 1.1x space amplification
        case compaction_strategy_type::time_window:
            return ow.written_bytes * 1.5;  // TWCS has 1.5x space amplification
        default:
            return ow.written_bytes;
        }
    }

    virtual void replace_sstables(const std::vector<sstables::shared_sstable>& old_ssts,
                                  const std::vector<sstables::shared_sstable>& new_ssts) override {
        // Nothing to do for adaptive strategy
    }
};

// Options implementation
adaptive_compaction_strategy_options::adaptive_compaction_strategy_options(
    const std::map<sstring, sstring>& options) {

    // Parse learning parameters
    auto learning_opt = compaction_strategy_impl::get_value(options, "learning_enabled");
    if (learning_opt) {
        learning_enabled = (*learning_opt == "true");
    }

    auto training_interval_opt = compaction_strategy_impl::get_value(options, "training_interval_hours");
    if (training_interval_opt) {
        auto hours = cql3::statements::property_definitions::to_long("training_interval_hours", training_interval_opt, 24);
        training_interval_hours = std::chrono::hours(hours);
    }

    auto history_window_opt = compaction_strategy_impl::get_value(options, "history_window_hours");
    if (history_window_opt) {
        auto hours = cql3::statements::property_definitions::to_long("history_window_hours", history_window_opt, 168);
        history_window_hours = std::chrono::hours(hours);
    }

    // Parse switching parameters
    auto min_stability_opt = compaction_strategy_impl::get_value(options, "min_stability_hours");
    if (min_stability_opt) {
        auto hours = cql3::statements::property_definitions::to_long("min_stability_hours", min_stability_opt, 6);
        min_stability_hours = std::chrono::hours(hours);
    }

    auto threshold_opt = compaction_strategy_impl::get_value(options, "cost_improvement_threshold");
    if (threshold_opt) {
        cost_improvement_threshold = cql3::statements::property_definitions::to_double(
            "cost_improvement_threshold", threshold_opt, 0.2);
    }

    // Parse fallback strategy
    auto fallback_opt = compaction_strategy_impl::get_value(options, "fallback_strategy");
    if (fallback_opt) {
        if (*fallback_opt == "STCS" || *fallback_opt == "SizeTieredCompactionStrategy") {
            fallback_strategy = compaction_strategy_type::size_tiered;
        } else if (*fallback_opt == "LCS" || *fallback_opt == "LeveledCompactionStrategy") {
            fallback_strategy = compaction_strategy_type::leveled;
        } else if (*fallback_opt == "TWCS" || *fallback_opt == "TimeWindowCompactionStrategy") {
            fallback_strategy = compaction_strategy_type::time_window;
        }
    }
}

void adaptive_compaction_strategy_options::validate(
    const std::map<sstring, sstring>& options,
    std::map<sstring, sstring>& unchecked_options) {

    unchecked_options.erase("learning_enabled");
    unchecked_options.erase("training_interval_hours");
    unchecked_options.erase("history_window_hours");
    unchecked_options.erase("min_stability_hours");
    unchecked_options.erase("cost_improvement_threshold");
    unchecked_options.erase("fallback_strategy");
}

// Main strategy implementation
adaptive_compaction_strategy::adaptive_compaction_strategy(const std::map<sstring, sstring>& options)
    : compaction_strategy_impl(options)
    , _options(options)
    , _workload()
    , _selector(_workload)
    , _predictor() {

    _predictor.initialize_default_weights();
}

void adaptive_compaction_strategy::validate_options(
    const std::map<sstring, sstring>& options,
    std::map<sstring, sstring>& unchecked_options) {

    compaction_strategy_impl::validate_options(options, unchecked_options);
    adaptive_compaction_strategy_options::validate(options, unchecked_options);
}

compaction_strategy_impl& adaptive_compaction_strategy::get_or_create_strategy(
    size_t group_id,
    compaction_strategy_type type) {

    auto it = _active_strategies.find(group_id);
    if (it != _active_strategies.end() && _current_strategy_types[group_id] == type) {
        return *it->second;
    }

    // Create new strategy instance
    std::unique_ptr<compaction_strategy_impl> new_strategy;

    switch (type) {
    case compaction_strategy_type::size_tiered:
        new_strategy = std::make_unique<size_tiered_compaction_strategy>();
        break;
    case compaction_strategy_type::leveled:
        new_strategy = std::make_unique<leveled_compaction_strategy>(std::map<sstring, sstring>{});
        break;
    case compaction_strategy_type::time_window:
        new_strategy = std::make_unique<time_window_compaction_strategy>(std::map<sstring, sstring>{});
        break;
    default:
        // Fallback to STCS
        new_strategy = std::make_unique<size_tiered_compaction_strategy>();
        type = compaction_strategy_type::size_tiered;
        break;
    }

    _current_strategy_types[group_id] = type;
    _active_strategies[group_id] = std::move(new_strategy);

    return *_active_strategies[group_id];
}

bool adaptive_compaction_strategy::should_switch_strategy(
    const compaction_group_view& table_s,
    compaction_strategy_type new_type) {

    size_t group_id = 0;  // Simplified: use 0 for single group

    auto it = _current_strategy_types.find(group_id);
    if (it == _current_strategy_types.end()) {
        return true;  // No current strategy, should switch
    }

    auto current = it->second;
    if (current == new_type) {
        return false;  // Already using this strategy
    }

    // Check minimum stability period
    auto last_switch_it = _last_switch_time.find(group_id);
    if (last_switch_it != _last_switch_time.end()) {
        auto now = std::chrono::system_clock::now();
        auto elapsed = std::chrono::duration_cast<std::chrono::hours>(now - last_switch_it->second);
        if (elapsed < _options.min_stability_hours) {
            return false;  // Too soon to switch again
        }
    }

    // Calculate benefit of switching
    auto current_cost = estimate_current_cost(table_s);
    auto new_cost = estimate_new_strategy_cost(table_s, new_type);
    auto switch_cost = estimate_migration_cost(table_s);

    // Switch if long-term benefit > transition cost with margin
    auto benefit = current_cost - new_cost;
    return benefit > switch_cost * (1.0 + _options.cost_improvement_threshold);
}

future<> adaptive_compaction_strategy::perform_strategy_migration(
    const compaction_group_view& table_s,
    size_t group_id,
    compaction_strategy_type new_type) {

    compaction_strategy_logger.info(
        "Migrating compaction strategy for table {} from {} to {}",
        table_s.schema()->cf_name(),
        current_strategy_name(group_id),
        compaction_strategy::name(new_type));

    // Create new strategy instance (will be created lazily in get_or_create_strategy)
    _last_switch_time[group_id] = std::chrono::system_clock::now();

    co_return;
}

double adaptive_compaction_strategy::estimate_current_cost(const compaction_group_view& table_s) const {
    // Simple cost estimation based on SSTable count and size
    auto sstable_count = table_s.sstables_count();
    auto total_size = table_s.total_size();

    // Normalize costs
    double sstable_cost = std::log2(std::max(sstable_count, size_t(1))) * 10.0;
    double size_cost = static_cast<double>(total_size) / (1024.0 * 1024.0 * 1024.0);  // GB

    return sstable_cost + size_cost;
}

double adaptive_compaction_strategy::estimate_new_strategy_cost(
    const compaction_group_view& table_s,
    compaction_strategy_type new_type) const {

    // Simplified cost model
    auto base_cost = estimate_current_cost(table_s);

    switch (new_type) {
    case compaction_strategy_type::size_tiered:
        return base_cost * 0.8;  // STCS typically reduces cost for write-heavy
    case compaction_strategy_type::leveled:
        return base_cost * 1.2;  // LCS increases cost for write-heavy
    case compaction_strategy_type::time_window:
        return base_cost * 0.9;  // TWCS moderate cost
    default:
        return base_cost;
    }
}

double adaptive_compaction_strategy::estimate_migration_cost(const compaction_group_view& table_s) const {
    // Migration cost is proportional to total size
    auto total_size = table_s.total_size();
    return static_cast<double>(total_size) / (1024.0 * 1024.0 * 1024.0) * 5.0;  // 5 cost units per GB
}

void adaptive_compaction_strategy::record_compaction_performance(
    const compaction_group_view& table_s,
    const compaction_descriptor& descriptor) {

    size_t group_id = 0;
    auto it = _current_strategy_types.find(group_id);
    if (it == _current_strategy_types.end()) {
        return;
    }

    strategy_performance perf;
    perf.type = it->second;
    perf.applied_at = std::chrono::system_clock::now();
    perf.observed_io_cost = static_cast<double>(descriptor.sstables.size());

    _performance_history.push_back(perf);

    // Limit history size
    if (_performance_history.size() > 1000) {
        _performance_history.erase(_performance_history.begin());
    }
}

sstring adaptive_compaction_strategy::current_strategy_name(size_t group_id) const {
    auto it = _current_strategy_types.find(group_id);
    if (it == _current_strategy_types.end()) {
        return "None";
    }
    return compaction_strategy::name(it->second);
}

future<compaction_descriptor> adaptive_compaction_strategy::get_sstables_for_compaction(
    compaction_group_view& table_s,
    strategy_control& control) {

    size_t group_id = 0;  // Simplified: single group

    // 1. Collect current workload snapshot
    auto snapshot = co_await _workload.collect_snapshot(table_s);

    // 2. Determine optimal strategy for current workload
    auto optimal_strategy = _selector.select_strategy(table_s);

    // 3. Check if strategy switch is beneficial
    if (should_switch_strategy(table_s, optimal_strategy)) {
        co_await perform_strategy_migration(table_s, group_id, optimal_strategy);
    }

    // 4. Get or create strategy instance
    auto& active_strategy = get_or_create_strategy(group_id, optimal_strategy);

    // 5. Delegate to active strategy
    auto descriptor = co_await active_strategy.get_sstables_for_compaction(table_s, control);

    // 6. Record performance for learning
    if (!descriptor.sstables.empty()) {
        record_compaction_performance(table_s, descriptor);
    }

    co_return descriptor;
}

compaction_descriptor adaptive_compaction_strategy::get_major_compaction_job(
    compaction_group_view& table_s,
    std::vector<sstables::shared_sstable> candidates) {

    size_t group_id = 0;
    auto it = _current_strategy_types.find(group_id);

    if (it != _current_strategy_types.end()) {
        auto& active_strategy = *_active_strategies[group_id];
        return active_strategy.get_major_compaction_job(table_s, std::move(candidates));
    }

    return make_major_compaction_job(std::move(candidates));
}

std::vector<compaction_descriptor> adaptive_compaction_strategy::get_cleanup_compaction_jobs(
    compaction_group_view& table_s,
    std::vector<sstables::shared_sstable> candidates) const {

    size_t group_id = 0;
    auto it = _current_strategy_types.find(group_id);

    if (it != _current_strategy_types.end()) {
        auto& active_strategy = *_active_strategies.at(group_id);
        return active_strategy.get_cleanup_compaction_jobs(table_s, std::move(candidates));
    }

    return compaction_strategy_impl::get_cleanup_compaction_jobs(table_s, std::move(candidates));
}

void adaptive_compaction_strategy::notify_completion(
    compaction_group_view& table_s,
    const std::vector<sstables::shared_sstable>& removed,
    const std::vector<sstables::shared_sstable>& added) {

    size_t group_id = 0;
    auto it = _current_strategy_types.find(group_id);

    if (it != _current_strategy_types.end()) {
        auto& active_strategy = *_active_strategies[group_id];
        active_strategy.notify_completion(table_s, removed, added);
    }
}

future<int64_t> adaptive_compaction_strategy::estimated_pending_compactions(
    compaction_group_view& table_s) const {

    size_t group_id = 0;
    auto it = _current_strategy_types.find(group_id);

    if (it != _current_strategy_types.end()) {
        auto& active_strategy = *_active_strategies.at(group_id);
        co_return co_await active_strategy.estimated_pending_compactions(table_s);
    }

    co_return 0;
}

std::unique_ptr<compaction_backlog_tracker::impl> adaptive_compaction_strategy::make_backlog_tracker() const {
    return std::make_unique<adaptive_backlog_tracker>(*this, 0);
}

compaction_strategy_type adaptive_compaction_strategy::get_current_strategy_type(size_t group_id) const {
    auto it = _current_strategy_types.find(group_id);
    if (it != _current_strategy_types.end()) {
        return it->second;
    }
    return _options.fallback_strategy;
}

} // namespace compaction
